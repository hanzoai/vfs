package modeldist

import (
	"context"
	"crypto/mldsa"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"github.com/zeebo/blake3"
)

// ArtifactSource supplies bytes for one artifact during Publish.
type ArtifactSource struct {
	Path   string
	Kind   AssetKind
	Reader io.Reader
}

// PublishOptions configures model chunking and signing.
type PublishOptions struct {
	ModelID   string
	Version   string
	Epoch     uint64
	License   string
	ParentCID string
	ChunkSize int
	KeyID     string
	Signer    *mldsa.PrivateKey
}

// Publish chunks every artifact into content-addressed BLAKE3 chunks, signs
// the manifest with FIPS 204 ML-DSA, and distributes chunks+manifest to every target.
func Publish(ctx context.Context, targets []WritableProvider, sources []ArtifactSource, opts PublishOptions) (*SignedManifest, error) {
	if len(targets) == 0 {
		return nil, errors.New("modeldist: at least one target provider required")
	}
	chunkSize := opts.ChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	m := Manifest{
		Schema:    "hanzo.modeldist/v1",
		ModelID:   opts.ModelID,
		Version:   opts.Version,
		Epoch:     opts.Epoch,
		License:   opts.License,
		ParentCID: opts.ParentCID,
	}
	buf := make([]byte, chunkSize)
	for _, src := range sources {
		if err := ValidateRelPath(src.Path); err != nil {
			return nil, err
		}
		artHash := blake3.New()
		art := Artifact{Path: src.Path, Kind: src.Kind}
		for {
			n, err := io.ReadFull(src.Reader, buf)
			if n > 0 {
				chunk := buf[:n]
				cid := ChunkCID(chunk)
				_, _ = artHash.Write(chunk)
				for _, t := range targets {
					if err := t.PutChunk(ctx, cid, chunk); err != nil {
						return nil, fmt.Errorf("put chunk %s on %s: %w", cid[:12], t.ID(), err)
					}
				}
				art.Chunks = append(art.Chunks, ChunkRef{CID: cid, Size: int64(n)})
				art.Size += int64(n)
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			if err != nil {
				return nil, err
			}
		}
		art.Digest = hex.EncodeToString(artHash.Sum(nil))
		m.Artifacts = append(m.Artifacts, art)
	}
	sm, err := Sign(m, opts.KeyID, opts.Signer)
	if err != nil {
		return nil, err
	}
	for _, t := range targets {
		if err := t.PutManifest(ctx, sm); err != nil {
			return nil, fmt.Errorf("put manifest on %s: %w", t.ID(), err)
		}
	}
	return sm, nil
}

// FetchOptions controls resumable, verified multi-mirror reconstruction.
type FetchOptions struct {
	// StopAfterChunks intentionally halts after N newly fetched chunks to
	// simulate an interrupted transfer for deterministic resume testing.
	StopAfterChunks int
}

// FetchReport records measured performance, resume, and quarantine telemetry.
type FetchReport struct {
	ManifestCID        string        `json:"manifest_cid"`
	TTFT               time.Duration `json:"ttft_ns"`
	Elapsed            time.Duration `json:"elapsed_ns"`
	TotalBytes         int64         `json:"total_bytes"`
	NetworkBytes       int64         `json:"network_bytes"`
	ResumedBytes       int64         `json:"resumed_bytes"`
	ChunksFetched      int           `json:"chunks_fetched"`
	ChunksResumed      int           `json:"chunks_resumed"`
	QuarantinedMirrors []string      `json:"quarantined_mirrors"`
	ChunkLatenciesNs   []int64       `json:"-"`
}

// Client verifies manifests and reconstructs models from independent mirrors.
type Client struct {
	Trust   *TrustStore
	Mirrors []Provider

	mu          sync.Mutex
	quarantined map[string]string
}

func NewClient(trust *TrustStore, mirrors ...Provider) *Client {
	return &Client{
		Trust:       trust,
		Mirrors:     mirrors,
		quarantined: make(map[string]string),
	}
}

func (c *Client) quarantine(id, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.quarantined[id]; !ok {
		c.quarantined[id] = reason
	}
}
func (c *Client) isQuarantined(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.quarantined[id]
	return ok
}
func (c *Client) quarantinedList() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.quarantined))
	for id := range c.quarantined {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// fetchManifest tries mirrors in order, failing over and quarantining any
// mirror serving a tampered or structurally invalid manifest.
func (c *Client) fetchManifest(ctx context.Context, cid string) (*SignedManifest, error) {
	var lastErr error
	for _, m := range c.Mirrors {
		if c.isQuarantined(m.ID()) {
			continue
		}
		sm, err := m.GetManifest(ctx, cid)
		if err != nil {
			lastErr = err
			continue
		}
		if err := c.Trust.Verify(sm, cid); err != nil {
			// Policy/revocation/downgrade errors are authoritative, not mirror faults.
			if errors.Is(err, ErrKeyRevoked) || errors.Is(err, ErrKeyUntrusted) ||
				errors.Is(err, ErrManifestRevoked) || errors.Is(err, ErrVersionDowngrade) ||
				errors.Is(err, ErrEpochRollback) || errors.Is(err, ErrLicenseDisallowed) ||
				errors.Is(err, ErrPathUnsafe) {
				return nil, err
			}
			c.quarantine(m.ID(), err.Error())
			lastErr = err
			continue
		}
		return sm, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, ErrAllMirrorsFailed
}

// fetchVerifiedChunk fetches one chunk using round-robin mirror selection,
// rejecting any modified/truncated/oversized chunk and quarantining its mirror.
func (c *Client) fetchVerifiedChunk(ctx context.Context, ref ChunkRef, startIdx int) ([]byte, error) {
	n := len(c.Mirrors)
	if n == 0 {
		return nil, ErrAllMirrorsFailed
	}
	var lastErr error
	for i := 0; i < n; i++ {
		m := c.Mirrors[(startIdx+i)%n]
		if c.isQuarantined(m.ID()) {
			continue
		}
		data, err := m.GetChunk(ctx, ref.CID, ref.Size)
		if err != nil {
			c.quarantine(m.ID(), err.Error())
			lastErr = err
			continue
		}
		if int64(len(data)) != ref.Size || ChunkCID(data) != ref.CID {
			c.quarantine(m.ID(), "chunk hash/size mismatch")
			lastErr = fmt.Errorf("%w: chunk %s from %s", ErrChunkCorrupt, ref.CID[:12], m.ID())
			continue
		}
		return data, nil
	}
	if lastErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrAllMirrorsFailed, lastErr)
	}
	return nil, ErrAllMirrorsFailed
}

type checkpointState struct {
	ManifestCID string          `json:"manifest_cid"`
	Verified    map[string]bool `json:"verified"`
}

// Fetch verifies the manifest, enforces symlink/path/hardlink confinement via
// os.Root, reconstructs every artifact with resumable chunk checkpointing, and
// verifies full-artifact BLAKE3 digests.
func (c *Client) Fetch(ctx context.Context, manifestCID, outDir string, opts FetchOptions) (*FetchReport, error) {
	start := time.Now()
	sm, err := c.fetchManifest(ctx, manifestCID)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(outDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	ckptName := ".modeldist-ckpt-" + manifestCID[:16] + ".json"
	ckpt := checkpointState{ManifestCID: manifestCID, Verified: make(map[string]bool)}
	if raw, err := root.ReadFile(ckptName); err == nil {
		_ = json.Unmarshal(raw, &ckpt)
		if ckpt.ManifestCID != manifestCID || ckpt.Verified == nil {
			ckpt = checkpointState{ManifestCID: manifestCID, Verified: make(map[string]bool)}
		}
	}
	saveCkpt := func() error {
		b, _ := json.Marshal(ckpt)
		return root.WriteFile(ckptName, b, 0o600)
	}

	rep := &FetchReport{ManifestCID: manifestCID}
	chunkSeq := 0
	newlyFetched := 0

	for _, art := range sm.Manifest.Artifacts {
		if err := ensureParentDirs(root, art.Path); err != nil {
			return rep, err
		}
		f, err := openConfinedFile(root, art.Path)
		if err != nil {
			return rep, err
		}

		var off int64
		for idx, ref := range art.Chunks {
			key := fmt.Sprintf("%s#%d", art.Path, idx)
			resumed := false
			if ckpt.Verified[key] {
				localBuf := make([]byte, ref.Size)
				if n, rerr := f.ReadAt(localBuf, off); rerr == nil && int64(n) == ref.Size && ChunkCID(localBuf) == ref.CID {
					rep.ResumedBytes += ref.Size
					rep.TotalBytes += ref.Size
					rep.ChunksResumed++
					resumed = true
				}
			}
			if !resumed {
				if opts.StopAfterChunks > 0 && newlyFetched >= opts.StopAfterChunks {
					_ = f.Close()
					_ = saveCkpt()
					rep.Elapsed = time.Since(start)
					rep.QuarantinedMirrors = c.quarantinedList()
					return rep, context.Canceled
				}
				t0 := time.Now()
				data, ferr := c.fetchVerifiedChunk(ctx, ref, chunkSeq)
				lat := time.Since(t0)
				if ferr != nil {
					_ = f.Close()
					_ = saveCkpt()
					return rep, ferr
				}
				if rep.TTFT == 0 {
					rep.TTFT = time.Since(start)
				}
				if _, werr := f.WriteAt(data, off); werr != nil {
					_ = f.Close()
					return rep, werr
				}
				ckpt.Verified[key] = true
				rep.NetworkBytes += ref.Size
				rep.TotalBytes += ref.Size
				rep.ChunksFetched++
				rep.ChunkLatenciesNs = append(rep.ChunkLatenciesNs, lat.Nanoseconds())
				newlyFetched++
			}
			off += ref.Size
			chunkSeq++
		}
		if err := f.Truncate(art.Size); err != nil {
			_ = f.Close()
			return rep, err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			_ = f.Close()
			return rep, err
		}
		h := blake3.New()
		if _, err := io.Copy(h, f); err != nil {
			_ = f.Close()
			return rep, err
		}
		_ = f.Close()
		if got := hex.EncodeToString(h.Sum(nil)); got != art.Digest {
			return rep, fmt.Errorf("%w: artifact %q digest %s != %s", ErrChunkCorrupt, art.Path, got, art.Digest)
		}
	}

	_ = root.Remove(ckptName)
	rep.Elapsed = time.Since(start)
	rep.QuarantinedMirrors = c.quarantinedList()
	return rep, nil
}

// ExportBundle copies a verified model bundle into any independent
// WritableProvider (such as a local file:// or s3:// pkg/backend.Backend)
// for sovereign offline verification and migration without Hanzo services.
func (c *Client) ExportBundle(ctx context.Context, manifestCID string, dst WritableProvider) (*SignedManifest, error) {
	sm, err := c.fetchManifest(ctx, manifestCID)
	if err != nil {
		return nil, err
	}
	seq := 0
	for _, art := range sm.Manifest.Artifacts {
		for _, ref := range art.Chunks {
			data, err := c.fetchVerifiedChunk(ctx, ref, seq)
			if err != nil {
				return nil, err
			}
			if err := dst.PutChunk(ctx, ref.CID, data); err != nil {
				return nil, err
			}
			seq++
		}
	}
	if err := dst.PutManifest(ctx, sm); err != nil {
		return nil, err
	}
	return sm, nil
}

func ensureParentDirs(root *os.Root, relPath string) error {
	dir := filepath.Dir(relPath)
	if dir == "." || dir == "" {
		return nil
	}
	cur := ""
	for _, seg := range strings.Split(filepath.ToSlash(dir), "/") {
		if seg == "" || seg == "." {
			continue
		}
		if cur == "" {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		if fi, err := root.Lstat(cur); err == nil {
			if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
				return fmt.Errorf("%w: non-directory or symlink component %q", ErrPathUnsafe, cur)
			}
			continue
		}
		if err := root.Mkdir(cur, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: mkdir %q: %v", ErrPathUnsafe, cur, err)
		}
	}
	return nil
}

// openConfinedFile opens relPath inside os.Root while rejecting symlinks and
// hardlink aliases (nlink > 1).
func openConfinedFile(root *os.Root, relPath string) (*os.File, error) {
	if fi, err := root.Lstat(relPath); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: existing symlink or non-regular file %q", ErrPathUnsafe, relPath)
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
			return nil, fmt.Errorf("%w: hardlink alias detected (nlink=%d) on %q", ErrPathUnsafe, st.Nlink, relPath)
		}
	}
	f, err := root.OpenFile(relPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPathUnsafe, err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
		_ = f.Close()
		return nil, fmt.Errorf("%w: hardlink alias detected (nlink=%d) on %q", ErrPathUnsafe, st.Nlink, relPath)
	}
	return f, nil
}
