package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/pkg/backend"
	"hanzo.ai/vfs/pkg/mount"
)

// ServeConfig is the JSON configuration file accepted by `vfs serve --config`.
// It declares one or more VFS volumes supervised by a single static `vfs`
// process, with Quasar round/epoch pass-through and workload cache profiles.
type ServeConfig struct {
	Round      uint64         `json:"round,omitempty"`
	Epoch      uint64         `json:"epoch,omitempty"`
	JournalDir string         `json:"journal_dir,omitempty"`
	CacheBytes int64          `json:"cache_bytes,omitempty"`
	ReadyFile  string         `json:"ready_file,omitempty"`
	HealthAddr string         `json:"health_addr,omitempty"`
	Volumes    []VolumeConfig `json:"volumes"`
}

// VolumeConfig describes one managed volume inside ServeConfig.
type VolumeConfig struct {
	Name            string `json:"name"`
	Path            string `json:"path"`                    // Unix socket (.sock) or FUSE mountpoint
	Mode            string `json:"mode,omitempty"`          // "socket" or "fuse" (auto-detected if empty)
	Backend         string `json:"backend"`                 // zap+pq://..., s3+zap://..., s3://..., file://...
	Profile         string `json:"profile,omitempty"`       // "default", "direct", "writeback"
	Round           uint64 `json:"round,omitempty"`         // Quasar fencing round (0 = inherit / read-only)
	Epoch           uint64 `json:"epoch,omitempty"`         // Quasar epoch alias for Round
	ReadOnly        bool   `json:"read_only,omitempty"`     // pin to read-only even when top-level round > 0
	CacheBytes      int64  `json:"cache_bytes,omitempty"`   // overrides profile default cache slab
	DirtyBytes      int64  `json:"dirty_bytes,omitempty"`   // overrides profile default dirty budget
	Journal         string `json:"journal,omitempty"`       // per-volume journal directory
	JournalCapacity int64  `json:"journal_bytes,omitempty"` // per-volume journal capacity
	AutoCreate      bool   `json:"auto_create,omitempty"`   // initialize an empty Volume if not yet created
}

type resolvedVolume struct {
	name            string
	path            string
	mode            string
	backendURL      string
	profile         mount.Profile
	round           uint64
	cacheBytes      int64
	dirtyBytes      int64
	journal         string
	journalCapacity int64
	autoCreate      bool
}

type readySnapshot struct {
	Ready     bool           `json:"ready"`
	StartedAt string         `json:"started_at"`
	Round     uint64         `json:"round,omitempty"`
	Volumes   []volumeStatus `json:"volumes"`
}

type volumeStatus struct {
	Name    string `json:"name"`
	Path    string `json:"path"`
	Mode    string `json:"mode"`
	Profile string `json:"profile"`
	Round   uint64 `json:"round"`
	Backend string `json:"backend"`
	Commits uint64 `json:"commits"`
	Inodes  uint64 `json:"inodes"`
	Ready   bool   `json:"ready"`
}

// resolveRound reconciles Quasar --round and --epoch pass-through values.
func resolveRound(round, epoch uint64) (uint64, error) {
	if round != 0 && epoch != 0 && round != epoch {
		return 0, fmt.Errorf("conflicting --round (%d) and --epoch (%d)", round, epoch)
	}
	if round != 0 {
		return round, nil
	}
	return epoch, nil
}

// parseVolumeFlag parses `--volume name=path:backend[:profile]`, handling colons
// inside backend URLs (e.g. `sql=/run/sql.sock:zap+pq://s3-ha.zt:18901/hanzo-vfs/sql?ca=/etc/pki/ca.crt:direct`).
func parseVolumeFlag(spec string) (VolumeConfig, error) {
	name, rest, ok := strings.Cut(spec, "=")
	name = strings.TrimSpace(name)
	if !ok || name == "" {
		return VolumeConfig{}, fmt.Errorf("invalid --volume %q: want name=path:backend[:profile]", spec)
	}
	schemeSep := strings.Index(rest, "://")
	if schemeSep <= 0 {
		return VolumeConfig{}, fmt.Errorf("invalid --volume %q: backend must include scheme://", spec)
	}
	pathColon := strings.LastIndexByte(rest[:schemeSep], ':')
	if pathColon <= 0 {
		return VolumeConfig{}, fmt.Errorf("invalid --volume %q: missing path before backend", spec)
	}
	volPath := strings.TrimSpace(rest[:pathColon])
	tail := strings.TrimSpace(rest[pathColon+1:])
	if volPath == "" || tail == "" {
		return VolumeConfig{}, fmt.Errorf("invalid --volume %q: path and backend are required", spec)
	}

	backendURL := tail
	profile := ""
	tailSchemeEnd := strings.Index(tail, "://") + 3
	if lastColon := strings.LastIndexByte(tail, ':'); lastColon > tailSchemeEnd {
		suffix := tail[lastColon+1:]
		if suffix != "" && !strings.ContainsAny(suffix, "/?&=]") && !isAllDigits(suffix) {
			backendURL = tail[:lastColon]
			profile = suffix
		}
	}
	if profile != "" {
		if _, err := mount.ParseProfile(profile); err != nil {
			return VolumeConfig{}, fmt.Errorf("invalid --volume %q: %w", spec, err)
		}
	}
	return VolumeConfig{
		Name:    name,
		Path:    volPath,
		Backend: backendURL,
		Profile: profile,
	}, nil
}

func isAllDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

func loadServeConfig(path string) (ServeConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ServeConfig{}, fmt.Errorf("read serve config %q: %w", path, err)
	}
	var cfg ServeConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return ServeConfig{}, fmt.Errorf("parse serve config %q: %w", path, err)
	}
	return cfg, nil
}

type serveSupervisorFlags struct {
	configPath     string
	volumes        []string
	profile        string
	round          uint64
	epoch          uint64
	readyFile      string
	healthAddr     string
	cacheBytes     int64
	cacheChanged   bool
	journalDir     string
	journalCap     int64
	defaultBackend string
}

func resolveServePlan(flags serveSupervisorFlags) (ServeConfig, []resolvedVolume, uint64, error) {
	var cfg ServeConfig
	if flags.configPath != "" {
		loaded, err := loadServeConfig(flags.configPath)
		if err != nil {
			return ServeConfig{}, nil, 0, err
		}
		cfg = loaded
	}
	for _, spec := range flags.volumes {
		vc, err := parseVolumeFlag(spec)
		if err != nil {
			return ServeConfig{}, nil, 0, err
		}
		cfg.Volumes = append(cfg.Volumes, vc)
	}
	if len(cfg.Volumes) == 0 {
		return ServeConfig{}, nil, 0, errors.New("serve: at least one volume is required (--config or --volume)")
	}
	if flags.readyFile != "" {
		cfg.ReadyFile = flags.readyFile
	}
	if flags.healthAddr != "" {
		cfg.HealthAddr = flags.healthAddr
	}
	if flags.journalDir != "" && cfg.JournalDir == "" {
		cfg.JournalDir = flags.journalDir
	}

	cfgRound, err := resolveRound(cfg.Round, cfg.Epoch)
	if err != nil {
		return ServeConfig{}, nil, 0, fmt.Errorf("serve config: %w", err)
	}
	cliRound, err := resolveRound(flags.round, flags.epoch)
	if err != nil {
		return ServeConfig{}, nil, 0, err
	}
	defaultRound := cfgRound
	if cliRound != 0 {
		defaultRound = cliRound
	}

	seenNames := make(map[string]bool, len(cfg.Volumes))
	seenPaths := make(map[string]bool, len(cfg.Volumes))
	out := make([]resolvedVolume, 0, len(cfg.Volumes))

	for i, vc := range cfg.Volumes {
		if vc.Name == "" {
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: volume[%d] missing name", i)
		}
		if seenNames[vc.Name] {
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: duplicate volume name %q", vc.Name)
		}
		seenNames[vc.Name] = true

		if vc.Path == "" {
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: volume %q missing path", vc.Name)
		}
		cleanPath := filepath.Clean(vc.Path)
		if seenPaths[cleanPath] {
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: duplicate volume path %q", cleanPath)
		}
		seenPaths[cleanPath] = true

		if vc.Backend == "" {
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: volume %q missing backend", vc.Name)
		}

		profName := vc.Profile
		if profName == "" {
			profName = flags.profile
		}
		prof, err := mount.ParseProfile(profName)
		if err != nil {
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: volume %q: %w", vc.Name, err)
		}
		ps := prof.Settings()

		mode := strings.ToLower(strings.TrimSpace(vc.Mode))
		switch mode {
		case "":
			if strings.HasSuffix(cleanPath, ".sock") {
				mode = "socket"
			} else {
				mode = "fuse"
			}
		case "socket", "fuse":
		default:
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: volume %q unknown mode %q (want socket or fuse)", vc.Name, vc.Mode)
		}

		volRound, err := resolveRound(vc.Round, vc.Epoch)
		if err != nil {
			return ServeConfig{}, nil, 0, fmt.Errorf("serve: volume %q: %w", vc.Name, err)
		}
		if vc.ReadOnly {
			volRound = 0
		} else if volRound == 0 {
			volRound = defaultRound
		}

		cacheBytes := vc.CacheBytes
		if cacheBytes <= 0 {
			switch {
			case cfg.CacheBytes > 0:
				cacheBytes = cfg.CacheBytes
			case flags.cacheChanged && flags.cacheBytes > 0:
				cacheBytes = flags.cacheBytes
			default:
				cacheBytes = ps.CacheBytes
			}
		}
		dirtyBytes := vc.DirtyBytes
		if dirtyBytes <= 0 {
			dirtyBytes = ps.DirtyBytes
		}

		jdir := vc.Journal
		if volRound > 0 && jdir == "" {
			base := cfg.JournalDir
			if base == "" {
				ucd, err := os.UserCacheDir()
				if err != nil {
					return ServeConfig{}, nil, 0, fmt.Errorf("serve: volume %q requires journal directory: %w", vc.Name, err)
				}
				base = filepath.Join(ucd, "vfs", "journal")
			}
			jdir = filepath.Join(base, vc.Name)
		}
		jcap := vc.JournalCapacity
		if jcap <= 0 {
			jcap = flags.journalCap
		}

		out = append(out, resolvedVolume{
			name:            vc.Name,
			path:            cleanPath,
			mode:            mode,
			backendURL:      vc.Backend,
			profile:         prof,
			round:           volRound,
			cacheBytes:      cacheBytes,
			dirtyBytes:      dirtyBytes,
			journal:         jdir,
			journalCapacity: jcap,
			autoCreate:      vc.AutoCreate,
		})
	}
	return cfg, out, defaultRound, nil
}

type managedVolume struct {
	spec resolvedVolume
	vol  *vfs.Volume
	rdy  atomic.Bool
}

func runServeSupervisor(ctx context.Context, stdin io.Reader, stdout io.Writer, flags serveSupervisorFlags) error {
	cfg, specs, topRound, err := resolveServePlan(flags)
	if err != nil {
		return err
	}
	cipher, err := stdinKeys{stdin}.Cipher(ctx)
	if err != nil {
		return err
	}

	managed := make([]*managedVolume, 0, len(specs))
	closeAll := func() {
		for i := len(managed) - 1; i >= 0; i-- {
			_ = managed[i].vol.Close()
		}
	}

	for _, spec := range specs {
		be, err := backend.Open(ctx, spec.backendURL)
		if err != nil {
			closeAll()
			return fmt.Errorf("serve: volume %q backend: %w", spec.name, err)
		}
		vcfg := vfs.Config{
			Backend:         be,
			Cipher:          cipher,
			Round:           spec.round,
			Cache:           spec.cacheBytes,
			Dirty:           spec.dirtyBytes,
			Journal:         spec.journal,
			JournalCapacity: spec.journalCapacity,
		}
		if spec.autoCreate {
			createCfg := vcfg
			createCfg.Round = 0
			if cerr := vfs.Create(ctx, createCfg); cerr != nil && !errors.Is(cerr, fs.ErrExist) {
				_ = be.Close()
				closeAll()
				return fmt.Errorf("serve: auto-create volume %q: %w", spec.name, cerr)
			}
		}
		var vol *vfs.Volume
		if spec.round > 0 {
			vol, err = vfs.Attach(ctx, vcfg)
		} else {
			vol, err = vfs.Open(ctx, vcfg)
		}
		if err != nil {
			_ = be.Close()
			closeAll()
			return fmt.Errorf("serve: open volume %q: %w", spec.name, err)
		}
		managed = append(managed, &managedVolume{spec: spec, vol: vol})
	}
	defer closeAll()

	startedAt := time.Now().UTC().Format(time.RFC3339)
	var allReady atomic.Bool

	snapshot := func() readySnapshot {
		vols := make([]volumeStatus, 0, len(managed))
		for _, m := range managed {
			st := m.vol.Stats()
			vols = append(vols, volumeStatus{
				Name:    m.spec.name,
				Path:    m.spec.path,
				Mode:    m.spec.mode,
				Profile: string(m.spec.profile),
				Round:   m.spec.round,
				Backend: st.Backend,
				Commits: st.Seq,
				Inodes:  st.Inodes,
				Ready:   m.rdy.Load(),
			})
		}
		return readySnapshot{
			Ready:     allReady.Load(),
			StartedAt: startedAt,
			Round:     topRound,
			Volumes:   vols,
		}
	}

	var healthSrv *http.Server
	if cfg.HealthAddr != "" {
		ln, err := net.Listen("tcp", cfg.HealthAddr)
		if err != nil {
			return fmt.Errorf("serve: health listen %q: %w", cfg.HealthAddr, err)
		}
		mux := http.NewServeMux()
		handler := func(w http.ResponseWriter, _ *http.Request) {
			snap := snapshot()
			w.Header().Set("Content-Type", "application/json")
			if !snap.Ready {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			_ = json.NewEncoder(w).Encode(snap)
		}
		mux.HandleFunc("/healthz", handler)
		mux.HandleFunc("/readyz", handler)
		healthSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = healthSrv.Serve(ln) }()
		fmt.Fprintf(stdout, "vfs serve: health listening on http://%s\n", ln.Addr().String())
	}

	supCtx, supCancel := context.WithCancel(ctx)
	defer supCancel()

	type volResult struct {
		name string
		err  error
	}
	resCh := make(chan volResult, len(managed))
	readyCh := make(chan struct{}, len(managed))
	var wg sync.WaitGroup

	for _, m := range managed {
		wg.Add(1)
		go func(m *managedVolume) {
			defer wg.Done()
			opts := mount.Options{
				Profile: m.spec.profile,
				OnReady: func() {
					if m.rdy.CompareAndSwap(false, true) {
						readyCh <- struct{}{}
					}
				},
			}
			var serr error
			if m.spec.mode == "socket" {
				serr = mount.ServeWithOptions(supCtx, m.vol, m.spec.path, opts)
			} else {
				serr = mount.MountWithOptions(supCtx, m.vol, m.spec.path, opts)
			}
			resCh <- volResult{name: m.spec.name, err: serr}
		}(m)
	}

	// Wait for all volumes to become ready, unless one fails early or ctx cancels.
	readyCount := 0
	var earlyErrs []error
	for readyCount < len(managed) {
		select {
		case <-readyCh:
			readyCount++
		case r := <-resCh:
			if r.err != nil {
				earlyErrs = append(earlyErrs, fmt.Errorf("volume %q: %w", r.name, r.err))
			} else {
				earlyErrs = append(earlyErrs, fmt.Errorf("volume %q exited before ready", r.name))
			}
			supCancel()
			goto shutdown
		case <-supCtx.Done():
			goto shutdown
		}
	}

	allReady.Store(true)
	if cfg.ReadyFile != "" {
		if err := writeReadyFile(cfg.ReadyFile, snapshot()); err != nil {
			earlyErrs = append(earlyErrs, fmt.Errorf("write ready file %q: %w", cfg.ReadyFile, err))
			supCancel()
			goto shutdown
		}
	}
	fmt.Fprintf(stdout, "vfs serve: %d volume(s) ready\n", len(managed))

	// Steady state: run until SIGTERM/SIGINT (ctx done) or any volume exits.
	select {
	case <-ctx.Done():
	case r := <-resCh:
		if r.err != nil {
			earlyErrs = append(earlyErrs, fmt.Errorf("volume %q: %w", r.name, r.err))
		}
	}

shutdown:
	allReady.Store(false)
	if cfg.ReadyFile != "" {
		_ = os.Remove(cfg.ReadyFile)
	}
	supCancel()
	wg.Wait()
	close(resCh)

	var errs []error
	errs = append(errs, earlyErrs...)
	for r := range resCh {
		if r.err != nil {
			errs = append(errs, fmt.Errorf("volume %q: %w", r.name, r.err))
		}
	}
	if healthSrv != nil {
		shCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = healthSrv.Shutdown(shCtx)
		cancel()
	}
	return errors.Join(errs...)
}

func writeReadyFile(path string, snap readySnapshot) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func registerServeCommand(
	root *cobra.Command,
	ctx context.Context,
	stdin io.Reader,
	stdout io.Writer,
	backendURL *string,
	round *uint64,
	cache *int64,
	journal *string,
	capacity *int64,
	configWithProfile func(rnd uint64, prof mount.Profile, cacheChanged bool) (vfs.Config, error),
) *cobra.Command {
	var (
		configPath string
		volumes    []string
		profile    string
		epoch      uint64
		readyFile  string
		healthAddr string
	)
	serveCmd := &cobra.Command{
		Use:   "serve [socket]",
		Short: "Serve one Volume on a Unix socket, or supervise multiple unified Volumes",
		Long: `Serve operates in two modes:

  1. Single-volume Unix FUSE socket (for a VM's virtio-fs device):
       vfs serve <socket> --backend zap+pq://... [--round N|--epoch N] [--profile direct|writeback]

  2. Multi-volume supervisor (one static binary for sql/kv/datastore/git/base):
       vfs serve --config /etc/hanzo/vfs/volumes.json [--ready-file /run/hanzo/vfs.ready]
       vfs serve --volume sql=/run/hanzo/sql.sock:zap+pq://s3-ha.zt:18901/hanzo-vfs/sql?ca=...:direct

On SIGTERM or SIGINT, every volume flushes/syncs cleanly to S3 and unmounts before exit.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			multi := configPath != "" || len(volumes) > 0
			if multi && len(args) > 0 {
				return errors.New("serve: cannot combine positional <socket> with --config or --volume")
			}
			if !multi && len(args) == 0 {
				return errors.New("serve: provide a <socket> path, --config, or --volume")
			}
			cacheChanged := root.PersistentFlags().Changed("cache-bytes")
			if multi {
				return runServeSupervisor(ctx, stdin, stdout, serveSupervisorFlags{
					configPath:     configPath,
					volumes:        volumes,
					profile:        profile,
					round:          *round,
					epoch:          epoch,
					readyFile:      readyFile,
					healthAddr:     healthAddr,
					cacheBytes:     *cache,
					cacheChanged:   cacheChanged,
					journalDir:     *journal,
					journalCap:     *capacity,
					defaultBackend: *backendURL,
				})
			}

			// Single-volume Unix socket mode (backwards-compatible with `vfs serve <socket>`).
			effRound, err := resolveRound(*round, epoch)
			if err != nil {
				return err
			}
			prof, err := mount.ParseProfile(profile)
			if err != nil {
				return err
			}
			cfg, err := configWithProfile(effRound, prof, cacheChanged)
			if err != nil {
				return err
			}
			var v *vfs.Volume
			if effRound != 0 {
				v, err = vfs.Attach(ctx, cfg)
			} else {
				v, err = vfs.Open(ctx, cfg)
			}
			if err != nil {
				_ = cfg.Backend.Close()
				return err
			}
			defer v.Close()

			var ready atomic.Bool
			var healthSrv *http.Server
			if healthAddr != "" {
				ln, err := net.Listen("tcp", healthAddr)
				if err != nil {
					return fmt.Errorf("serve: health listen %q: %w", healthAddr, err)
				}
				mux := http.NewServeMux()
				h := func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					if !ready.Load() {
						w.WriteHeader(http.StatusServiceUnavailable)
					}
					st := v.Stats()
					_ = json.NewEncoder(w).Encode(readySnapshot{
						Ready:     ready.Load(),
						StartedAt: time.Now().UTC().Format(time.RFC3339),
						Round:     effRound,
						Volumes: []volumeStatus{{
							Name:    "default",
							Path:    args[0],
							Mode:    "socket",
							Profile: string(prof),
							Round:   effRound,
							Backend: st.Backend,
							Commits: st.Seq,
							Inodes:  st.Inodes,
							Ready:   ready.Load(),
						}},
					})
				}
				mux.HandleFunc("/healthz", h)
				mux.HandleFunc("/readyz", h)
				healthSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
				go func() { _ = healthSrv.Serve(ln) }()
				defer func() {
					shCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					_ = healthSrv.Shutdown(shCtx)
					cancel()
				}()
			}

			defer func() {
				ready.Store(false)
				if readyFile != "" {
					_ = os.Remove(readyFile)
				}
			}()

			return mount.ServeWithOptions(ctx, v, args[0], mount.Options{
				Profile: prof,
				OnReady: func() {
					ready.Store(true)
					if readyFile != "" {
						st := v.Stats()
						_ = writeReadyFile(readyFile, readySnapshot{
							Ready:     true,
							StartedAt: time.Now().UTC().Format(time.RFC3339),
							Round:     effRound,
							Volumes: []volumeStatus{{
								Name:    "default",
								Path:    args[0],
								Mode:    "socket",
								Profile: string(prof),
								Round:   effRound,
								Backend: st.Backend,
								Commits: st.Seq,
								Inodes:  st.Inodes,
								Ready:   true,
							}},
						})
					}
				},
			})
		},
	}

	serveCmd.Flags().StringVar(&configPath, "config", "", "JSON config file declaring multiple unified VFS volumes")
	serveCmd.Flags().StringArrayVar(&volumes, "volume", nil, "managed volume spec: name=path:backend[:profile] (repeatable)")
	serveCmd.Flags().StringVar(&profile, "profile", string(mount.ProfileDefault), "workload cache profile: default, direct (DBs), or writeback (git/builds)")
	serveCmd.Flags().Uint64Var(&epoch, "epoch", 0, "Quasar epoch alias for --round")
	serveCmd.Flags().StringVar(&readyFile, "ready-file", "", "path atomically written when all volumes are ready (removed on shutdown)")
	serveCmd.Flags().StringVar(&healthAddr, "health-addr", "", "HTTP address serving /healthz and /readyz (e.g. 127.0.0.1:18910)")
	return serveCmd
}
