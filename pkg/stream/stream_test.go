// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package stream

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"hanzo.ai/vfs/pkg/backend"
	_ "hanzo.ai/vfs/pkg/backend/file"
)

type testAEADCipher struct {
	aead cipher.AEAD
	id   string
}

func newTestCipher(t *testing.T, id string) *testAEADCipher {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	blk, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(blk)
	if err != nil {
		t.Fatal(err)
	}
	return &testAEADCipher{aead: aead, id: id}
}

func (c *testAEADCipher) Seal(plaintext []byte) ([]byte, string, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, "", err
	}
	ct := c.aead.Seal(nonce, nonce, plaintext, nil)
	return ct, c.id, nil
}

func (c *testAEADCipher) Open(sealed []byte, keyID string) ([]byte, error) {
	if keyID != c.id {
		return nil, errors.New("unknown key id")
	}
	ns := c.aead.NonceSize()
	if len(sealed) < ns {
		return nil, errors.New("short ciphertext")
	}
	return c.aead.Open(nil, sealed[:ns], sealed[ns:], nil)
}

func openTestBackend(t *testing.T) backend.Backend {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "vfs")
	be, err := backend.Open(context.Background(), "file://"+dir)
	if err != nil {
		t.Fatalf("backend.Open: %v", err)
	}
	t.Cleanup(func() { _ = be.Close() })
	return be
}

func TestFrameRoundTripAndCorruption(t *testing.T) {
	in := Frame{ID: 42, Flags: FlagDelta | FlagCompressed, Payload: []byte("wal-frame-bytes")}
	wire, err := EncodeFrame(in)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	out, err := DecodeFrame(wire)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if out.ID != in.ID || out.Flags != in.Flags || !bytes.Equal(out.Payload, in.Payload) {
		t.Fatalf("mismatch: got %+v want %+v", out, in)
	}
	wire[len(wire)-1] ^= 0xff
	if _, err := DecodeFrame(wire); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("corrupted frame err = %v, want ErrCorruptFrame", err)
	}
}

func TestArchiveDedupeAndDivergentQuarantine(t *testing.T) {
	ctx := context.Background()
	be := openTestBackend(t)
	s, err := NewStore(Config{
		Backend: be,
		Org:     "hanzo",
		Service: "sql",
		Source:  "pg-wal",
		Cipher:  newTestCipher(t, "k1"),
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	seg := "0000000E000000B400000084"
	data := bytes.Repeat([]byte("pg-wal-page-"), 1024)

	res1, err := s.ArchiveSegment(ctx, seg, bytes.NewReader(data), ArchiveOptions{Compress: true, Round: 1})
	if err != nil {
		t.Fatalf("first archive: %v", err)
	}
	if res1.Deduplicated || res1.Quarantined {
		t.Fatalf("unexpected first archive flags: %+v", res1)
	}

	// Re-archiving identical segment must be a zero-duplicate idempotent no-op.
	res2, err := s.ArchiveSegment(ctx, seg, bytes.NewReader(data), ArchiveOptions{Compress: true, Round: 1})
	if err != nil {
		t.Fatalf("duplicate archive: %v", err)
	}
	if !res2.Deduplicated {
		t.Fatal("expected Deduplicated=true on identical re-archive")
	}

	// Divergent content with same name fails closed by default.
	divergent := bytes.Repeat([]byte("split-timeline-"), 1024)
	if _, err := s.ArchiveSegment(ctx, seg, bytes.NewReader(divergent), ArchiveOptions{Compress: true}); !errors.Is(err, ErrDivergentSegment) {
		t.Fatalf("divergent err = %v, want ErrDivergentSegment", err)
	}

	// With QuarantineDivergent, divergent bytes are quarantined without wedging future segments.
	qRes, err := s.ArchiveSegment(ctx, seg, bytes.NewReader(divergent), ArchiveOptions{Compress: true, QuarantineDivergent: true})
	if err != nil {
		t.Fatalf("quarantine archive: %v", err)
	}
	if !qRes.Quarantined {
		t.Fatal("expected Quarantined=true")
	}

	// Restore returns the original verified bytes intact.
	var restored bytes.Buffer
	m, err := s.RestoreSegment(ctx, seg, &restored)
	if err != nil {
		t.Fatalf("RestoreSegment: %v", err)
	}
	if !bytes.Equal(restored.Bytes(), data) {
		t.Fatalf("restored bytes differ (got %d want %d)", restored.Len(), len(data))
	}
	if m.RawBLAKE3 != res1.Manifest.RawBLAKE3 {
		t.Fatalf("manifest hash mismatch")
	}

	// Status reflects single committed segment without double-counting duplicates.
	st, err := s.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.TotalSegments != 1 || st.Round != 1 {
		t.Fatalf("unexpected status: %+v", st)
	}

	// Cross-service replay of ciphertext + manifest must fail AAD context binding check.
	other, err := NewStore(Config{Backend: be, Org: "hanzo", Service: "iam", Source: "pg-wal", Cipher: s.cipher})
	if err != nil {
		t.Fatalf("NewStore other: %v", err)
	}
	if _, err := other.RestoreSegment(ctx, seg, io.Discard); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cross-service restore err = %v, want ErrNotFound", err)
	}
	// Copy raw chunk + manifest into other's prefix to prove ciphertext cannot be replayed across services.
	rawChunk, _, err := be.Get(ctx, s.chunkKey(res1.Manifest.ChunkHash), backend.Unbounded)
	if err != nil {
		t.Fatalf("get chunk: %v", err)
	}
	rawMan, _, err := be.Get(ctx, s.segmentKey(res1.Manifest.Name), maxManifestBytes)
	if err != nil {
		t.Fatalf("get manifest: %v", err)
	}
	if err := be.Put(ctx, other.chunkKey(res1.Manifest.ChunkHash), rawChunk); err != nil {
		t.Fatalf("copy chunk: %v", err)
	}
	if err := be.Put(ctx, other.segmentKey(res1.Manifest.Name), rawMan); err != nil {
		t.Fatalf("copy manifest: %v", err)
	}
	if _, err := other.RestoreSegment(ctx, seg, io.Discard); !errors.Is(err, ErrCorruptFrame) {
		t.Fatalf("cross-service replayed ciphertext err = %v, want ErrCorruptFrame", err)
	}
}

func TestLTXStoreRoundTripRangeAndSeek(t *testing.T) {
	ctx := context.Background()
	be := openTestBackend(t)

	for _, sealed := range []bool{false, true} {
		var c Cipher
		svc := "sqlite-plain"
		if sealed {
			c = newTestCipher(t, "k-ltx")
			svc = "sqlite-sealed"
		}
		s, err := NewStore(Config{Backend: be, Org: "hanzo", Service: svc, Source: "sqlite-wal", Cipher: c})
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		ltx := NewLTXStore(s)

		payload1 := []byte("0123456789abcdef-tx-1")
		payload2 := []byte("fedcba9876543210-tx-2")
		if _, err := ltx.WriteLTX(ctx, 0, 1, 5, bytes.NewReader(payload1)); err != nil {
			t.Fatalf("WriteLTX 1: %v", err)
		}
		if _, err := ltx.WriteLTX(ctx, 0, 6, 10, bytes.NewReader(payload2)); err != nil {
			t.Fatalf("WriteLTX 2: %v", err)
		}

		// Range read inside first LTX file.
		rc, err := ltx.OpenLTX(ctx, 0, 1, 5, 4, 6)
		if err != nil {
			t.Fatalf("OpenLTX range: %v", err)
		}
		gotRange, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("read range: %v", err)
		}
		if string(gotRange) != "456789" {
			t.Fatalf("range = %q, want 456789", gotRange)
		}

		// Seek skips files with MaxTXID < seek.
		list, err := ltx.ListLTX(ctx, 0, 6)
		if err != nil {
			t.Fatalf("ListLTX seek: %v", err)
		}
		if len(list) != 1 || list[0].MinTXID != 6 || list[0].MaxTXID != 10 {
			t.Fatalf("seek list = %+v", list)
		}

		// Delete + verify os.ErrNotExist.
		if err := ltx.DeleteLTX(ctx, list); err != nil {
			t.Fatalf("DeleteLTX: %v", err)
		}
		if _, err := ltx.OpenLTX(ctx, 0, 6, 10, 0, 0); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("after delete err = %v, want os.ErrNotExist", err)
		}
	}
}

type chanSource struct {
	name   string
	frames []Frame
}

func (c chanSource) Name() string { return c.name }
func (c chanSource) PullFrames(ctx context.Context) (<-chan Frame, error) {
	ch := make(chan Frame, len(c.frames))
	for _, f := range c.frames {
		ch <- f
	}
	close(ch)
	return ch, nil
}
func (c chanSource) Restore(context.Context, <-chan Frame, string) error { return nil }

func TestPumpStreamsFrames(t *testing.T) {
	ctx := context.Background()
	be := openTestBackend(t)
	s, err := NewStore(Config{Backend: be, Org: "hanzo", Service: "kms", Source: "zapdb-log", Cipher: newTestCipher(t, "kz")})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	src := chanSource{
		name: "zapdb-log",
		frames: []Frame{
			{ID: 1, Flags: FlagSnapshot, Payload: []byte("snap-1")},
			{ID: 2, Flags: FlagDelta, Payload: []byte("delta-2")},
		},
	}
	n, err := s.Pump(ctx, src, ArchiveOptions{Compress: true, Round: 3})
	if err != nil {
		t.Fatalf("Pump: %v", err)
	}
	if n != 2 {
		t.Fatalf("pumped = %d, want 2", n)
	}
	segs, err := s.ListSegments(ctx)
	if err != nil {
		t.Fatalf("ListSegments: %v", err)
	}
	if len(segs) != 2 {
		t.Fatalf("segments = %v, want 2", segs)
	}
	var raw bytes.Buffer
	if _, err := s.RestoreSegment(ctx, segs[1], &raw); err != nil {
		t.Fatalf("RestoreSegment: %v", err)
	}
	f, err := DecodeFrame(raw.Bytes())
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if f.ID != 2 || string(f.Payload) != "delta-2" {
		t.Fatalf("restored frame = %+v", f)
	}
}
