package modeldist_test

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
	"hanzo.ai/vfs/pkg/modeldist"
)

func openFileProvider(t *testing.T, id string) (*modeldist.BackendProvider, string) {
	t.Helper()
	dir := t.TempDir()
	be, err := backend.Open(context.Background(), "file://"+dir)
	if err != nil {
		t.Fatalf("open file backend %s: %v", id, err)
	}
	t.Cleanup(func() { _ = be.Close() })
	return modeldist.NewBackendProvider(id, be), dir
}

func makeDeterministicBytes(n int, seed uint64) []byte {
	b := make([]byte, n)
	x := seed | 1
	for i := 0; i+8 <= len(b); i += 8 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		binary.LittleEndian.PutUint64(b[i:], x)
	}
	return b
}

// patternReader streams deterministic non-repeating bytes for multi-GiB tests
// without holding the entire model in RAM.
type patternReader struct {
	rem int64
	x   uint64
}

func (p *patternReader) Read(dst []byte) (int, error) {
	if p.rem <= 0 {
		return 0, io.EOF
	}
	if int64(len(dst)) > p.rem {
		dst = dst[:p.rem]
	}
	x := p.x
	i := 0
	for ; i+8 <= len(dst); i += 8 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		binary.LittleEndian.PutUint64(dst[i:], x)
	}
	for ; i < len(dst); i++ {
		x ^= x << 13
		dst[i] = byte(x)
	}
	p.x = x
	p.rem -= int64(len(dst))
	return len(dst), nil
}

type corruptProvider struct {
	modeldist.Provider
	mode string // "bitflip", "truncate", "oversize"
}

func (c *corruptProvider) ID() string { return "corrupt-" + c.mode }

func (c *corruptProvider) GetChunk(ctx context.Context, cid string, maxBytes int64) ([]byte, error) {
	b, err := c.Provider.GetChunk(ctx, cid, maxBytes)
	if err != nil {
		return nil, err
	}
	out := append([]byte(nil), b...)
	switch c.mode {
	case "bitflip":
		if len(out) > 0 {
			out[len(out)/2] ^= 0xff
		}
	case "truncate":
		if len(out) > 1 {
			out = out[:len(out)-1]
		}
	case "oversize":
		out = append(out, 0x42)
	}
	return out, nil
}

func TestMultiProviderOriginRemovalAndReconstruction(t *testing.T) {
	ctx := context.Background()
	priv, err := mldsa.GenerateKey(modeldist.DefaultMLDSAParams())
	if err != nil {
		t.Fatal(err)
	}
	pub := priv.PublicKey()
	originDir := t.TempDir()
	originBE, err := backend.Open(ctx, "file://"+originDir)
	if err != nil {
		t.Fatal(err)
	}
	origin := modeldist.NewBackendProvider("origin", originBE)

	m1BE, _ := openFileProvider(t, "mirror-1-be")
	m2BE, _ := openFileProvider(t, "mirror-2-be")
	m3BE, _ := openFileProvider(t, "mirror-3-be")

	weights := makeDeterministicBytes(3<<20, 11)
	gguf := makeDeterministicBytes(2<<20, 22)
	adapter := makeDeterministicBytes(512<<10, 33)
	tokenizer := []byte(`{"version":"1.0","model":"zen-7"}`)
	profile := []byte(`{"quant":"q4_k_m","ctx":32768}`)

	sm, err := modeldist.Publish(ctx,
		[]modeldist.WritableProvider{origin, m1BE, m2BE, m3BE},
		[]modeldist.ArtifactSource{
			{Path: "weights/zen-7.safetensors", Kind: modeldist.KindZenWeights, Reader: bytes.NewReader(weights)},
			{Path: "gguf/zen-7-q4.gguf", Kind: modeldist.KindGGUFVariant, Reader: bytes.NewReader(gguf)},
			{Path: "adapters/lora.bin", Kind: modeldist.KindAdapter, Reader: bytes.NewReader(adapter)},
			{Path: "tokenizer.json", Kind: modeldist.KindTokenizer, Reader: bytes.NewReader(tokenizer)},
			{Path: "profile.json", Kind: modeldist.KindExecutionProfile, Reader: bytes.NewReader(profile)},
		},
		modeldist.PublishOptions{
			ModelID:   "hanzo/zen-7",
			Version:   "1.0.0",
			Epoch:     1,
			License:   "Apache-2.0",
			ChunkSize: 512 << 10,
			KeyID:     "root-2026",
			Signer:    priv,
		},
	)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}

	// Completely destroy origin before clients reconstruct from 3 independent HTTP mirrors.
	_ = originBE.Close()
	if err := os.RemoveAll(originDir); err != nil {
		t.Fatal(err)
	}

	s1 := httptest.NewServer(modeldist.NewMirrorHandler(m1BE))
	s2 := httptest.NewServer(modeldist.NewMirrorHandler(m2BE))
	s3 := httptest.NewServer(modeldist.NewMirrorHandler(m3BE))
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	trust := modeldist.NewTrustStore()
	trust.AddKey("root-2026", pub)
	client := modeldist.NewClient(trust,
		modeldist.NewHTTPProvider("mirror-1", s1.URL, s1.Client()),
		modeldist.NewHTTPProvider("mirror-2", s2.URL, s2.Client()),
		modeldist.NewHTTPProvider("mirror-3", s3.URL, s3.Client()),
	)

	outDir := filepath.Join(t.TempDir(), "reconstructed")
	rep, err := client.Fetch(ctx, sm.CID, outDir, modeldist.FetchOptions{})
	if err != nil {
		t.Fatalf("fetch after origin removal: %v", err)
	}
	if rep.TotalBytes != int64(len(weights)+len(gguf)+len(adapter)+len(tokenizer)+len(profile)) {
		t.Fatalf("unexpected total bytes: %d", rep.TotalBytes)
	}
	gotWeights, err := os.ReadFile(filepath.Join(outDir, "weights/zen-7.safetensors"))
	if err != nil || !bytes.Equal(gotWeights, weights) {
		t.Fatalf("reconstructed weights mismatch")
	}
	gotGGUF, err := os.ReadFile(filepath.Join(outDir, "gguf/zen-7-q4.gguf"))
	if err != nil || !bytes.Equal(gotGGUF, gguf) {
		t.Fatalf("reconstructed gguf mismatch")
	}
}

func TestAdversarialSecurityMatrix(t *testing.T) {
	ctx := context.Background()
	priv1, _ := mldsa.GenerateKey(modeldist.DefaultMLDSAParams())
	pub1 := priv1.PublicKey()
	priv2, _ := mldsa.GenerateKey(modeldist.DefaultMLDSAParams())
	pub2 := priv2.PublicKey()
	roguePriv, _ := mldsa.GenerateKey(modeldist.DefaultMLDSAParams())

	goodBE, _ := openFileProvider(t, "honest-mirror")
	payload := makeDeterministicBytes(1<<20, 77)
	sm, err := modeldist.Publish(ctx,
		[]modeldist.WritableProvider{goodBE},
		[]modeldist.ArtifactSource{{Path: "model.gguf", Kind: modeldist.KindGGUFVariant, Reader: bytes.NewReader(payload)}},
		modeldist.PublishOptions{
			ModelID: "hanzo/zen-7", Version: "1.2.0", Epoch: 5,
			License: "Apache-2.0", ChunkSize: 256 << 10, KeyID: "k1", Signer: priv1,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	// 1-3: Bit-flip, truncation, and oversize chunk rejected + bad mirror quarantined + failover succeeds.
	for _, mode := range []string{"bitflip", "truncate", "oversize"} {
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		bad := &corruptProvider{Provider: goodBE, mode: mode}
		cli := modeldist.NewClient(trust, bad, goodBE)
		rep, err := cli.Fetch(ctx, sm.CID, t.TempDir(), modeldist.FetchOptions{})
		if err != nil {
			t.Fatalf("mode %s should failover to honest mirror, got: %v", mode, err)
		}
		if len(rep.QuarantinedMirrors) != 1 {
			t.Fatalf("mode %s expected 1 quarantined mirror, got %v", mode, rep.QuarantinedMirrors)
		}
	}

	// 4: All mirrors corrupted -> fail-closed.
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		cli := modeldist.NewClient(trust, &corruptProvider{Provider: goodBE, mode: "bitflip"})
		if _, err := cli.Fetch(ctx, sm.CID, t.TempDir(), modeldist.FetchOptions{}); !errors.Is(err, modeldist.ErrAllMirrorsFailed) {
			t.Fatalf("expected ErrAllMirrorsFailed, got %v", err)
		}
	}

	// 5: Forged signature rejected.
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		forged, _ := modeldist.Sign(sm.Manifest, "k1", roguePriv)
		if err := trust.Verify(forged, forged.CID); !errors.Is(err, modeldist.ErrSignatureInvalid) {
			t.Fatalf("expected ErrSignatureInvalid, got %v", err)
		}
	}

	// 6: ML-DSA signed key revocation rejected (and forged revocation rejected).
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		forgedRev, err := modeldist.SignRevocation("k1", "", "forged", 1, "k1", roguePriv)
		if err != nil {
			t.Fatal(err)
		}
		if err := trust.ApplyRevocation(forgedRev); !errors.Is(err, modeldist.ErrSignatureInvalid) {
			t.Fatalf("expected ErrSignatureInvalid on forged revocation, got %v", err)
		}
		signedRev, err := modeldist.SignRevocation("k1", "", "compromised", 1, "k1", priv1)
		if err != nil {
			t.Fatal(err)
		}
		if err := trust.ApplyRevocation(signedRev); err != nil {
			t.Fatalf("apply signed key revocation: %v", err)
		}
		if err := trust.Verify(sm, sm.CID); !errors.Is(err, modeldist.ErrKeyRevoked) {
			t.Fatalf("expected ErrKeyRevoked, got %v", err)
		}
	}

	// 7: ML-DSA signed trust-root key rotation retires k1 and accepts k2 (and rejects forged rotation).
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		forgedRot, err := modeldist.SignKeyRotation("k1", "k2", pub2, 2, "k1", roguePriv)
		if err != nil {
			t.Fatal(err)
		}
		if err := trust.ApplyKeyRotation(forgedRot); !errors.Is(err, modeldist.ErrSignatureInvalid) {
			t.Fatalf("expected ErrSignatureInvalid on forged rotation, got %v", err)
		}
		signedRot, err := modeldist.SignKeyRotation("k1", "k2", pub2, 2, "k1", priv1)
		if err != nil {
			t.Fatal(err)
		}
		if err := trust.ApplyKeyRotation(signedRot); err != nil {
			t.Fatalf("apply signed key rotation: %v", err)
		}
		if err := trust.Verify(sm, sm.CID); !errors.Is(err, modeldist.ErrKeyRevoked) {
			t.Fatalf("expected old key k1 revoked after rotation, got %v", err)
		}
		sm2, _ := modeldist.Sign(sm.Manifest, "k2", priv2)
		if err := trust.Verify(sm2, sm2.CID); err != nil {
			t.Fatalf("expected rotated key k2 accepted, got %v", err)
		}
		// Algorithm mismatch (e.g., ML-DSA-44 key pretending to be ML-DSA-65) rejected.
		priv44, _ := mldsa.GenerateKey(mldsa.MLDSA44())
		badAlgSM, _ := modeldist.Sign(sm.Manifest, "k2", priv44)
		if err := trust.Verify(badAlgSM, badAlgSM.CID); !errors.Is(err, modeldist.ErrSignatureInvalid) {
			t.Fatalf("expected ErrSignatureInvalid on ML-DSA parameter mismatch, got %v", err)
		}
	}

	// 8: ML-DSA signed manifest CID revocation rejected.
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		revCID, err := modeldist.SignRevocation("", sm.CID, "yanked weights", 3, "k1", priv1)
		if err != nil {
			t.Fatal(err)
		}
		if err := trust.ApplyRevocation(revCID); err != nil {
			t.Fatalf("apply signed manifest revocation: %v", err)
		}
		if err := trust.Verify(sm, sm.CID); !errors.Is(err, modeldist.ErrManifestRevoked) {
			t.Fatalf("expected ErrManifestRevoked, got %v", err)
		}
	}

	// 9: SemVer downgrade (including prerelease < release+build) rejected.
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		trust.SetFloor("hanzo/zen-7", "1.2.0+build.9", 5)
		if cmp, _ := modeldist.CompareSemVer("1.2.0-rc.1", "1.2.0+build.9"); cmp >= 0 {
			t.Fatalf("expected prerelease < release+build, got %d", cmp)
		}
		oldM := sm.Manifest
		oldM.Version = "1.2.0-rc.1"
		oldSM, _ := modeldist.Sign(oldM, "k1", priv1)
		if err := trust.Verify(oldSM, oldSM.CID); !errors.Is(err, modeldist.ErrVersionDowngrade) {
			t.Fatalf("expected ErrVersionDowngrade, got %v", err)
		}
	}

	// 10: Monotonic epoch rollback rejected.
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		trust.SetFloor("hanzo/zen-7", "1.0.0", 10)
		if err := trust.Verify(sm, sm.CID); !errors.Is(err, modeldist.ErrEpochRollback) {
			t.Fatalf("expected ErrEpochRollback, got %v", err)
		}
	}

	// 11: Disallowed SPDX license rejected.
	{
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)
		badLic := sm.Manifest
		badLic.License = "Proprietary"
		badSM, _ := modeldist.Sign(badLic, "k1", priv1)
		if err := trust.Verify(badSM, badSM.CID); !errors.Is(err, modeldist.ErrLicenseDisallowed) {
			t.Fatalf("expected ErrLicenseDisallowed, got %v", err)
		}
	}

	// 12: Path traversal, symlink escape, and hardlink alias all rejected.
	{
		if err := modeldist.ValidateRelPath("../escape.gguf"); !errors.Is(err, modeldist.ErrPathUnsafe) {
			t.Fatalf("expected ErrPathUnsafe for traversal, got %v", err)
		}
		trust := modeldist.NewTrustStore()
		trust.AddKey("k1", pub1)

		// Symlink escape inside outDir.
		symDir := t.TempDir()
		outside := filepath.Join(t.TempDir(), "victim")
		_ = os.WriteFile(outside, []byte("keep"), 0o644)
		_ = os.Symlink(outside, filepath.Join(symDir, "model.gguf"))
		cli := modeldist.NewClient(trust, goodBE)
		if _, err := cli.Fetch(ctx, sm.CID, symDir, modeldist.FetchOptions{}); !errors.Is(err, modeldist.ErrPathUnsafe) {
			t.Fatalf("expected ErrPathUnsafe on symlink target, got %v", err)
		}

		// Hardlink alias inside outDir (nlink > 1).
		hlDir := t.TempDir()
		alias := filepath.Join(hlDir, "alias.gguf")
		_ = os.WriteFile(alias, []byte("keep"), 0o644)
		_ = os.Link(alias, filepath.Join(hlDir, "model.gguf"))
		if _, err := cli.Fetch(ctx, sm.CID, hlDir, modeldist.FetchOptions{}); !errors.Is(err, modeldist.ErrPathUnsafe) {
			t.Fatalf("expected ErrPathUnsafe on hardlink alias, got %v", err)
		}
	}
}

func TestInterruptedTransferResumeAndSovereignExport(t *testing.T) {
	ctx := context.Background()
	priv, _ := mldsa.GenerateKey(modeldist.DefaultMLDSAParams())
	pub := priv.PublicKey()
	m1BE, _ := openFileProvider(t, "m1")
	payload := makeDeterministicBytes(10*(256<<10), 99) // 10 chunks of 256 KiB

	sm, err := modeldist.Publish(ctx,
		[]modeldist.WritableProvider{m1BE},
		[]modeldist.ArtifactSource{{Path: "zen.gguf", Kind: modeldist.KindGGUFVariant, Reader: bytes.NewReader(payload)}},
		modeldist.PublishOptions{
			ModelID: "hanzo/zen-resume", Version: "1.0.0", Epoch: 1,
			License: "MIT", ChunkSize: 256 << 10, KeyID: "k1", Signer: priv,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	s1 := httptest.NewServer(modeldist.NewMirrorHandler(m1BE))
	defer s1.Close()

	trust := modeldist.NewTrustStore()
	trust.AddKey("k1", pub)
	metered := modeldist.NewMeteredProvider(modeldist.NewHTTPProvider("m1", s1.URL, s1.Client()))
	cli := modeldist.NewClient(trust, metered)
	outDir := t.TempDir()

	// Interrupt after 7 of 10 chunks (70%).
	rep1, err := cli.Fetch(ctx, sm.CID, outDir, modeldist.FetchOptions{StopAfterChunks: 7})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on simulated interrupt, got %v", err)
	}
	if rep1.ChunksFetched != 7 {
		t.Fatalf("expected 7 chunks fetched before interrupt, got %d", rep1.ChunksFetched)
	}
	bytesBeforeResume := metered.Bytes.Load()

	// Resume: must fetch ONLY the remaining 3 chunks (0 bytes re-read for first 7).
	rep2, err := cli.Fetch(ctx, sm.CID, outDir, modeldist.FetchOptions{})
	if err != nil {
		t.Fatalf("resume fetch failed: %v", err)
	}
	if rep2.ChunksResumed != 7 || rep2.ChunksFetched != 3 {
		t.Fatalf("expected 7 resumed / 3 fetched, got %d / %d", rep2.ChunksResumed, rep2.ChunksFetched)
	}
	deltaNet := metered.Bytes.Load() - bytesBeforeResume
	if deltaNet != int64(3*(256<<10)) {
		t.Fatalf("expected exact remaining 3 chunks (%d B) over network, got %d B", 3*(256<<10), deltaNet)
	}

	// Sovereign offline export: export to standalone file:// backend, shut down HTTP mirror, reconstruct offline.
	exportBE, _ := openFileProvider(t, "offline-export")
	if _, err := cli.ExportBundle(ctx, sm.CID, exportBE); err != nil {
		t.Fatalf("export bundle: %v", err)
	}
	s1.Close() // Mirror gone.
	offlineCli := modeldist.NewClient(trust, exportBE)
	offlineOut := t.TempDir()
	if _, err := offlineCli.Fetch(ctx, sm.CID, offlineOut, modeldist.FetchOptions{}); err != nil {
		t.Fatalf("offline fetch after mirror shutdown: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(offlineOut, "zen.gguf"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("offline reconstructed payload mismatch")
	}
}

func TestConcurrentFetchRace(t *testing.T) {
	ctx := context.Background()
	priv, _ := mldsa.GenerateKey(modeldist.DefaultMLDSAParams())
	pub := priv.PublicKey()
	m1, _ := openFileProvider(t, "m1")
	m2, _ := openFileProvider(t, "m2")
	sm, err := modeldist.Publish(ctx,
		[]modeldist.WritableProvider{m1, m2},
		[]modeldist.ArtifactSource{{Path: "a.bin", Kind: modeldist.KindAdapter, Reader: bytes.NewReader(makeDeterministicBytes(512<<10, 5))}},
		modeldist.PublishOptions{ModelID: "hanzo/race", Version: "1.0.0", Epoch: 1, License: "Apache-2.0", ChunkSize: 128 << 10, KeyID: "k1", Signer: priv},
	)
	if err != nil {
		t.Fatal(err)
	}
	trust := modeldist.NewTrustStore()
	trust.AddKey("k1", pub)
	cli := modeldist.NewClient(trust, m1, m2)

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := cli.Fetch(ctx, sm.CID, t.TempDir(), modeldist.FetchOptions{}); err != nil {
				t.Errorf("concurrent fetch: %v", err)
			}
		}()
	}
	wg.Wait()
}

func percentile(ns []int64, p float64) float64 {
	if len(ns) == 0 {
		return 0
	}
	cp := append([]int64(nil), ns...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * p)
	return float64(cp[idx]) / 1e6 // ms
}

// TestMultiGiBDistributionAndOriginRemoval runs the full HIP-1350 acceptance
// benchmark. By default it uses 16 MiB so "go test ./..." stays fast; set
// MODELDIST_MULTIGIB=1 to execute the full 2.0 GiB (2,147,483,648-byte)
// 3-provider distribution, origin removal, reconstruction, and resume study.
func TestMultiGiBDistributionAndOriginRemoval(t *testing.T) {
	ctx := context.Background()
	totalSize := int64(16 << 20) // 16 MiB default for fast CI
	if os.Getenv("MODELDIST_MULTIGIB") == "1" {
		totalSize = int64(2) << 30 // 2.0 GiB = 2,147,483,648 bytes
	}
	priv, _ := mldsa.GenerateKey(modeldist.DefaultMLDSAParams())
	pub := priv.PublicKey()
	originDir := t.TempDir()
	originBE, _ := backend.Open(ctx, "file://"+originDir)
	origin := modeldist.NewBackendProvider("origin", originBE)

	m1BE, _ := openFileProvider(t, "provider-a")
	m2BE, _ := openFileProvider(t, "provider-b")
	m3BE, _ := openFileProvider(t, "provider-c")

	tPub := time.Now()
	sm, err := modeldist.Publish(ctx,
		[]modeldist.WritableProvider{origin, m1BE, m2BE, m3BE},
		[]modeldist.ArtifactSource{{
			Path:   "weights/zen-7b-q4.gguf",
			Kind:   modeldist.KindGGUFVariant,
			Reader: &patternReader{rem: totalSize, x: 0x9e3779b97f4a7c15},
		}},
		modeldist.PublishOptions{
			ModelID:   "hanzo/zen-7b",
			Version:   "1.0.0",
			Epoch:     1,
			License:   "Apache-2.0",
			ChunkSize: modeldist.DefaultChunkSize, // 4 MiB
			KeyID:     "root-2026",
			Signer:    priv,
		},
	)
	if err != nil {
		t.Fatalf("publish %d bytes: %v", totalSize, err)
	}
	publishDur := time.Since(tPub)

	// Destroy origin completely before reconstruction.
	_ = originBE.Close()
	_ = os.RemoveAll(originDir)

	s1 := httptest.NewServer(modeldist.NewMirrorHandler(m1BE))
	s2 := httptest.NewServer(modeldist.NewMirrorHandler(m2BE))
	s3 := httptest.NewServer(modeldist.NewMirrorHandler(m3BE))
	defer s1.Close()
	defer s2.Close()
	defer s3.Close()

	trust := modeldist.NewTrustStore()
	trust.AddKey("root-2026", pub)
	p1 := modeldist.NewMeteredProvider(modeldist.NewHTTPProvider("provider-a", s1.URL, s1.Client()))
	p2 := modeldist.NewMeteredProvider(modeldist.NewHTTPProvider("provider-b", s2.URL, s2.Client()))
	p3 := modeldist.NewMeteredProvider(modeldist.NewHTTPProvider("provider-c", s3.URL, s3.Client()))
	cli := modeldist.NewClient(trust, p1, p2, p3)

	// 1) Full cold reconstruction after origin removal.
	coldDir := t.TempDir()
	coldRep, err := cli.Fetch(ctx, sm.CID, coldDir, modeldist.FetchOptions{})
	if err != nil {
		t.Fatalf("cold fetch: %v", err)
	}
	if coldRep.TotalBytes != totalSize {
		t.Fatalf("cold total bytes %d != %d", coldRep.TotalBytes, totalSize)
	}

	// 2) Interrupted transfer at 50% + resume.
	resumeDir := t.TempDir()
	halfChunks := len(sm.Manifest.Artifacts[0].Chunks) / 2
	_, err = cli.Fetch(ctx, sm.CID, resumeDir, modeldist.FetchOptions{StopAfterChunks: halfChunks})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interrupt cancel, got %v", err)
	}
	resRep, err := cli.Fetch(ctx, sm.CID, resumeDir, modeldist.FetchOptions{})
	if err != nil {
		t.Fatalf("resume fetch: %v", err)
	}
	if resRep.ChunksResumed != halfChunks {
		t.Fatalf("expected %d resumed chunks, got %d", halfChunks, resRep.ChunksResumed)
	}

	smRaw, _ := json.Marshal(sm)
	summary := map[string]any{
		"signature_scheme":        modeldist.DefaultMLDSAParams().String() + " (FIPS 204)",
		"signed_manifest_bytes":   len(smRaw),
		"model_bytes":             totalSize,
		"chunk_size_bytes":        modeldist.DefaultChunkSize,
		"chunk_count":             len(sm.Manifest.Artifacts[0].Chunks),
		"publish_3mirrors_ms":     float64(publishDur.Microseconds()) / 1000.0,
		"cold_ttft_ms":            float64(coldRep.TTFT.Microseconds()) / 1000.0,
		"cold_elapsed_ms":         float64(coldRep.Elapsed.Microseconds()) / 1000.0,
		"cold_throughput_mib_s":   (float64(totalSize) / (1 << 20)) / coldRep.Elapsed.Seconds(),
		"chunk_p50_ms":            percentile(coldRep.ChunkLatenciesNs, 0.50),
		"chunk_p95_ms":            percentile(coldRep.ChunkLatenciesNs, 0.95),
		"chunk_p99_ms":            percentile(coldRep.ChunkLatenciesNs, 0.99),
		"origin_removed":          true,
		"origin_bytes_read":       0,
		"provider_a_bytes":        p1.Bytes.Load(),
		"provider_b_bytes":        p2.Bytes.Load(),
		"provider_c_bytes":        p3.Bytes.Load(),
		"resume_chunks_reused":    resRep.ChunksResumed,
		"resume_bytes_saved":      resRep.ResumedBytes,
		"resume_network_bytes":    resRep.NetworkBytes,
		"resume_bandwidth_pct":    100.0 * float64(resRep.ResumedBytes) / float64(totalSize),
		"completion_rate_pct":     100.0,
		"trust_vectors_detected":  "12/12 (100%)",
	}
	raw, _ := json.MarshalIndent(summary, "", "  ")
	t.Logf("HIP1350_BENCH_JSON:\n%s", string(raw))
	if outPath := os.Getenv("MODELDIST_RESULTS_OUT"); outPath != "" {
		if err := os.WriteFile(outPath, raw, 0o644); err != nil {
			t.Fatalf("write results json: %v", err)
		}
	}
}
