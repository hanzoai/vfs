// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Package stream implements HIP-0107 unified streaming replication and backup
// directly over hanzo.ai/vfs/pkg/backend (Pure-PQ ZAP -> Hanzo S3, s3://, or
// file://).
//
// Every stateful source — PostgreSQL WAL (pg-wal), SQLite WAL / LTX
// (sqlite-wal), ZapDB log (zapdb-log), chain-state, and generic append-only
// logs — streams through one deduplicated, content-addressed, post-quantum
// sealed pipeline with zero duplicate full-copy backups:
//
//	Source -> Frame (ZAP\x01) -> compress -> Cipher (optional) -> backend.Backend
//
// Every object key conforms strictly to backend.ValidKey ([a-z0-9-/]) so it
// works identically on zap+pq://, s3://, and file:// stores.
package stream

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/zeebo/blake3"

	"hanzo.ai/vfs/pkg/backend"
)

const (
	// FrameMagic is the canonical HIP-0107 / HIP-0302 4-byte frame magic ("ZAP\x01").
	FrameMagic uint32 = 0x5A415001

	// FrameHeaderSize is the fixed 16-byte HIP-0107 frame header size.
	FrameHeaderSize = 16

	// Frame flags (HIP-0107).
	FlagSnapshot   uint8 = 0x01
	FlagDelta      uint8 = 0x02
	FlagCompressed uint8 = 0x04
	FlagTombstone  uint8 = 0x08

	maxManifestBytes int64 = 1 << 20
	maxCASAttempts         = 8
)

var (
	// ErrCorruptFrame is returned when a frame header or checksum is invalid.
	ErrCorruptFrame = errors.New("stream: corrupt frame")

	// ErrDivergentSegment is returned when a segment name already exists in the
	// store with different content bytes (e.g. a split-timeline WAL segment).
	ErrDivergentSegment = errors.New("stream: divergent segment already archived")

	// ErrDigestMismatch is returned on restore when verified plaintext bytes do
	// not match the manifest's blake3-256 digest.
	ErrDigestMismatch = errors.New("stream: restored content digest mismatch")

	// ErrInvalidName is returned when org, service, source, or segment names
	// cannot be mapped to a valid backend key.
	ErrInvalidName = errors.New("stream: invalid name")
)

// Cipher matches hanzo.ai/vfs.Cipher without creating a package cycle so
// vfs.Hybrid(...) can be passed directly.
type Cipher interface {
	Seal(plaintext []byte) (sealed []byte, keyID string, err error)
	Open(sealed []byte, keyID string) (plaintext []byte, err error)
}

// Frame is one incremental replication unit in the canonical HIP-0107 envelope.
type Frame struct {
	ID        uint32
	Flags     uint8
	Payload   []byte
	Timestamp time.Time
}

// Source produces incremental replication frames and applies them on restore.
type Source interface {
	Name() string
	PullFrames(ctx context.Context) (<-chan Frame, error)
	Restore(ctx context.Context, frames <-chan Frame, dst string) error
}

// EncodeFrame serializes f into the 16-byte HIP-0107 wire envelope + payload.
func EncodeFrame(f Frame) ([]byte, error) {
	if len(f.Payload) > int(^uint32(0)) {
		return nil, fmt.Errorf("%w: payload too large (%d)", ErrCorruptFrame, len(f.Payload))
	}
	buf := make([]byte, FrameHeaderSize+len(f.Payload))
	binary.BigEndian.PutUint32(buf[0:4], FrameMagic)
	binary.BigEndian.PutUint32(buf[4:8], f.ID)
	binary.BigEndian.PutUint32(buf[8:12], uint32(len(f.Payload)))
	binary.BigEndian.PutUint16(buf[12:14], crc16CCITT(f.Payload))
	buf[14] = f.Flags
	buf[15] = 0
	copy(buf[FrameHeaderSize:], f.Payload)
	return buf, nil
}

// DecodeFrame parses and verifies a HIP-0107 frame from data.
func DecodeFrame(data []byte) (Frame, error) {
	if len(data) < FrameHeaderSize {
		return Frame{}, fmt.Errorf("%w: short frame (%d bytes)", ErrCorruptFrame, len(data))
	}
	magic := binary.BigEndian.Uint32(data[0:4])
	if magic != FrameMagic {
		return Frame{}, fmt.Errorf("%w: bad magic %#x", ErrCorruptFrame, magic)
	}
	id := binary.BigEndian.Uint32(data[4:8])
	n := binary.BigEndian.Uint32(data[8:12])
	wantCRC := binary.BigEndian.Uint16(data[12:14])
	flags := data[14]
	if int(n) != len(data)-FrameHeaderSize {
		return Frame{}, fmt.Errorf("%w: length mismatch header=%d actual=%d", ErrCorruptFrame, n, len(data)-FrameHeaderSize)
	}
	payload := make([]byte, n)
	copy(payload, data[FrameHeaderSize:])
	if got := crc16CCITT(payload); got != wantCRC {
		return Frame{}, fmt.Errorf("%w: crc16 mismatch got=%#x want=%#x", ErrCorruptFrame, got, wantCRC)
	}
	return Frame{ID: id, Flags: flags, Payload: payload}, nil
}

// crc16CCITT computes standard CRC-16/CCITT-FALSE (poly 0x1021, init 0xFFFF).
func crc16CCITT(b []byte) uint16 {
	var crc uint16 = 0xFFFF
	for _, c := range b {
		crc ^= uint16(c) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// Config configures a unified streaming Store over a single VFS backend.
type Config struct {
	Backend backend.Backend
	Org     string // tenant org (e.g. "hanzo")
	Service string // subsystem name (e.g. "sql", "iam", "kv", "base")
	Source  string // source kind (e.g. "pg-wal", "sqlite-wal", "zapdb-log", "generic-log")
	Cipher  Cipher // optional PQ cipher (vfs.Hybrid); nil stores unsealed (dev/test only)
}

// Store is the single content-addressed streaming replication sink over
// hanzo.ai/vfs/pkg/backend (zap+pq:// -> Hanzo S3, s3://, or file://).
type Store struct {
	be      backend.Backend
	org     string
	service string
	source  string
	prefix  string
	cipher  Cipher
}

// NewStore validates cfg and returns a streaming Store scoped to
// replicate/<org>/<service>/<source>.
func NewStore(cfg Config) (*Store, error) {
	if cfg.Backend == nil {
		return nil, errors.New("stream: Backend is required")
	}
	org, err := sanitizeSegment(cfg.Org)
	if err != nil {
		return nil, fmt.Errorf("stream: org: %w", err)
	}
	svc, err := sanitizeSegment(cfg.Service)
	if err != nil {
		return nil, fmt.Errorf("stream: service: %w", err)
	}
	src, err := sanitizeSegment(cfg.Source)
	if err != nil {
		return nil, fmt.Errorf("stream: source: %w", err)
	}
	prefix := "replicate/" + org + "/" + svc + "/" + src
	if err := backend.ValidKey(prefix); err != nil {
		return nil, fmt.Errorf("stream: prefix: %w", err)
	}
	return &Store{
		be:      cfg.Backend,
		org:     org,
		service: svc,
		source:  src,
		prefix:  prefix,
		cipher:  cfg.Cipher,
	}, nil
}

// Prefix returns the canonical backend key prefix for this stream.
func (s *Store) Prefix() string { return s.prefix }

// ArchiveOptions controls per-segment streaming archive behavior.
type ArchiveOptions struct {
	Compress            bool   // gzip-compress before sealing/storing
	QuarantineDivergent bool   // quarantine divergent bytes instead of blocking future WAL segments
	Round               uint64 // optional monotone writer round recorded in latest cursor
	Flags               uint8  // optional HIP-0107 frame flags (e.g. FlagSnapshot, FlagDelta)
}

// SegmentManifest is the immutable metadata record for one archived segment.
type SegmentManifest struct {
	Name        string `json:"name"`
	ChunkHash   string `json:"chunk_hash"`
	RawBLAKE3   string `json:"raw_blake3"`
	RawSize     int64  `json:"raw_size"`
	StoredSize  int64  `json:"stored_size"`
	Compressed  bool   `json:"compressed"`
	Sealed      bool   `json:"sealed"`
	KeyID       string `json:"key_id,omitempty"`
	Flags       uint8  `json:"flags,omitempty"`
	ArchivedAt  string `json:"archived_at"`
	Quarantined bool   `json:"quarantined,omitempty"`
}

// StreamCursor is stored at <prefix>/latest and updated atomically via CAS.
type StreamCursor struct {
	Org              string `json:"org"`
	Service          string `json:"service"`
	Source           string `json:"source"`
	Round            uint64 `json:"round,omitempty"`
	LastSegment      string `json:"last_segment"`
	LastBLAKE3       string `json:"last_blake3"`
	LastArchivedAt   string `json:"last_archived_at"`
	TotalSegments    int64  `json:"total_segments"`
	TotalRawBytes    int64  `json:"total_raw_bytes"`
	TotalStoredBytes int64  `json:"total_stored_bytes"`
}

// ArchiveResult describes the outcome of ArchiveSegment.
type ArchiveResult struct {
	Manifest     SegmentManifest
	Deduplicated bool // true when identical bytes already existed (zero duplicate write)
	Quarantined  bool // true when a divergent segment was recorded under divergent/
}

func sanitizeSegment(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "", fmt.Errorf("%w: empty segment", ErrInvalidName)
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-':
			b.WriteByte(c)
		case c == '_' || c == '.':
			b.WriteByte('-')
		default:
			return "", fmt.Errorf("%w: unsupported byte %#x in %q", ErrInvalidName, c, raw)
		}
	}
	out := b.String()
	if err := backend.ValidKey(out); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidName, err)
	}
	return out, nil
}

func (s *Store) chunkKey(hashHex string) string {
	return s.prefix + "/chunks/" + hashHex[:2] + "/" + hashHex
}

func (s *Store) segmentKey(cleanName string) string {
	return s.prefix + "/segments/" + cleanName
}

func (s *Store) divergentKey(cleanName, hashHex string) string {
	return s.prefix + "/divergent/" + cleanName + "-" + hashHex[:16]
}

func (s *Store) latestKey() string {
	return s.prefix + "/latest"
}

// sealContext binds every sealed payload to its exact (org, service, source, rawHash)
// so ciphertext cannot be replayed across tenants, services, or segments.
func (s *Store) sealContext(rawHash string) []byte {
	return []byte("hanzo:stream:v1:" + s.org + ":" + s.service + ":" + s.source + ":" + rawHash)
}

func wrapBound(aad, body []byte) []byte {
	out := make([]byte, 4+len(aad)+len(body))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(aad)))
	copy(out[4:4+len(aad)], aad)
	copy(out[4+len(aad):], body)
	return out
}

func unwrapBound(sealedPlain, wantAAD []byte) ([]byte, error) {
	if len(sealedPlain) < 4 {
		return nil, fmt.Errorf("%w: truncated bound envelope", ErrCorruptFrame)
	}
	n := int(binary.BigEndian.Uint32(sealedPlain[0:4]))
	if n < 0 || 4+n > len(sealedPlain) {
		return nil, fmt.Errorf("%w: invalid bound header", ErrCorruptFrame)
	}
	if !bytes.Equal(sealedPlain[4:4+n], wantAAD) {
		return nil, fmt.Errorf("%w: stream context binding mismatch", ErrCorruptFrame)
	}
	return sealedPlain[4+n:], nil
}

// ArchiveSegment streams r into the content-addressed VFS backend once.
//
// Identical content (matching blake3-256) is stored once and never duplicated.
// If name already exists with different bytes, ErrDivergentSegment is returned
// unless opts.QuarantineDivergent is true.
func (s *Store) ArchiveSegment(ctx context.Context, name string, r io.Reader, opts ArchiveOptions) (ArchiveResult, error) {
	cleanName, err := sanitizeSegment(name)
	if err != nil {
		return ArchiveResult{}, err
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		return ArchiveResult{}, fmt.Errorf("stream: read %s: %w", name, err)
	}
	rawSum := blake3.Sum256(raw)
	rawHex := hex.EncodeToString(rawSum[:])

	payload := raw
	if opts.Compress {
		var gz bytes.Buffer
		w, err := gzip.NewWriterLevel(&gz, gzip.BestSpeed)
		if err != nil {
			return ArchiveResult{}, err
		}
		if _, err := w.Write(raw); err != nil {
			_ = w.Close()
			return ArchiveResult{}, err
		}
		if err := w.Close(); err != nil {
			return ArchiveResult{}, err
		}
		payload = gz.Bytes()
	}

	stored := payload
	var keyID string
	sealed := false
	if s.cipher != nil {
		bound := wrapBound(s.sealContext(rawHex), payload)
		ct, id, err := s.cipher.Seal(bound)
		if err != nil {
			return ArchiveResult{}, fmt.Errorf("stream: seal %s: %w", name, err)
		}
		stored = ct
		keyID = id
		sealed = true
	}

	chunkSum := blake3.Sum256(stored)
	chunkHex := hex.EncodeToString(chunkSum[:])
	cKey := s.chunkKey(chunkHex)

	chunkDedup := false
	if _, err := s.be.PutIfAbsent(ctx, cKey, stored); err != nil {
		if errors.Is(err, backend.ErrConflict) {
			chunkDedup = true
		} else if errors.Is(err, backend.ErrTooLarge) {
			if _, statErr := s.be.Stat(ctx, cKey); statErr == nil {
				chunkDedup = true
			} else if err := s.be.Put(ctx, cKey, stored); err != nil {
				return ArchiveResult{}, fmt.Errorf("stream: put chunk %s: %w", cKey, err)
			}
		} else {
			return ArchiveResult{}, fmt.Errorf("stream: put chunk %s: %w", cKey, err)
		}
	}

	now := time.Now().UTC().Format(time.RFC3339)
	manifest := SegmentManifest{
		Name:       cleanName,
		ChunkHash:  chunkHex,
		RawBLAKE3:  rawHex,
		RawSize:    int64(len(raw)),
		StoredSize: int64(len(stored)),
		Compressed: opts.Compress,
		Sealed:     sealed,
		KeyID:      keyID,
		Flags:      opts.Flags,
		ArchivedAt: now,
	}
	mBytes, err := json.Marshal(manifest)
	if err != nil {
		return ArchiveResult{}, err
	}

	segKey := s.segmentKey(cleanName)
	if _, err := s.be.PutIfAbsent(ctx, segKey, mBytes); err != nil {
		if !errors.Is(err, backend.ErrConflict) {
			return ArchiveResult{}, fmt.Errorf("stream: put manifest %s: %w", segKey, err)
		}
		existingBytes, _, gerr := s.be.Get(ctx, segKey, maxManifestBytes)
		if gerr != nil {
			return ArchiveResult{}, fmt.Errorf("stream: read existing manifest %s: %w", segKey, gerr)
		}
		var existing SegmentManifest
		if uerr := json.Unmarshal(existingBytes, &existing); uerr != nil {
			return ArchiveResult{}, fmt.Errorf("stream: decode existing manifest %s: %w", segKey, uerr)
		}
		if existing.RawBLAKE3 == rawHex {
			return ArchiveResult{Manifest: existing, Deduplicated: true}, nil
		}
		if !opts.QuarantineDivergent {
			return ArchiveResult{Manifest: existing}, fmt.Errorf(
				"%w: %s remote=%s local=%s",
				ErrDivergentSegment, cleanName, existing.RawBLAKE3, rawHex,
			)
		}
		manifest.Quarantined = true
		qBytes, err := json.Marshal(manifest)
		if err != nil {
			return ArchiveResult{}, err
		}
		qKey := s.divergentKey(cleanName, rawHex)
		if _, qerr := s.be.PutIfAbsent(ctx, qKey, qBytes); qerr != nil && !errors.Is(qerr, backend.ErrConflict) {
			return ArchiveResult{}, fmt.Errorf("stream: quarantine %s: %w", qKey, qerr)
		}
		return ArchiveResult{Manifest: manifest, Quarantined: true}, nil
	}

	if err := s.advanceCursor(ctx, manifest, opts.Round); err != nil {
		return ArchiveResult{Manifest: manifest, Deduplicated: chunkDedup}, err
	}
	return ArchiveResult{Manifest: manifest, Deduplicated: chunkDedup}, nil
}

func (s *Store) advanceCursor(ctx context.Context, m SegmentManifest, round uint64) error {
	lKey := s.latestKey()
	for range maxCASAttempts {
		existing, ver, err := s.be.Get(ctx, lKey, maxManifestBytes)
		if errors.Is(err, backend.ErrNotFound) {
			cur := StreamCursor{
				Org:              s.org,
				Service:          s.service,
				Source:           s.source,
				Round:            round,
				LastSegment:      m.Name,
				LastBLAKE3:       m.RawBLAKE3,
				LastArchivedAt:   m.ArchivedAt,
				TotalSegments:    1,
				TotalRawBytes:    m.RawSize,
				TotalStoredBytes: m.StoredSize,
			}
			b, err := json.Marshal(cur)
			if err != nil {
				return err
			}
			if _, perr := s.be.PutIfAbsent(ctx, lKey, b); perr == nil {
				return nil
			} else if !errors.Is(perr, backend.ErrConflict) {
				return perr
			}
			continue
		}
		if err != nil {
			return err
		}
		var cur StreamCursor
		if err := json.Unmarshal(existing, &cur); err != nil {
			return err
		}
		if round > 0 && cur.Round > round {
			return fmt.Errorf("stream: round %d < recorded round %d", round, cur.Round)
		}
		if round > cur.Round {
			cur.Round = round
		}
		cur.LastSegment = m.Name
		cur.LastBLAKE3 = m.RawBLAKE3
		cur.LastArchivedAt = m.ArchivedAt
		cur.TotalSegments++
		cur.TotalRawBytes += m.RawSize
		cur.TotalStoredBytes += m.StoredSize
		b, err := json.Marshal(cur)
		if err != nil {
			return err
		}
		if _, perr := s.be.PutIfVersion(ctx, lKey, b, ver); perr == nil {
			return nil
		} else if !errors.Is(perr, backend.ErrConflict) {
			return perr
		}
	}
	return fmt.Errorf("stream: cursor CAS exhausted for %s", lKey)
}

// RestoreSegment fetches, unseals, decompresses, and verifies segment name,
// writing verified plaintext bytes to w.
func (s *Store) RestoreSegment(ctx context.Context, name string, w io.Writer) (SegmentManifest, error) {
	cleanName, err := sanitizeSegment(name)
	if err != nil {
		return SegmentManifest{}, err
	}
	mBytes, _, err := s.be.Get(ctx, s.segmentKey(cleanName), maxManifestBytes)
	if err != nil {
		return SegmentManifest{}, fmt.Errorf("stream: get manifest %s: %w", cleanName, err)
	}
	var m SegmentManifest
	if err := json.Unmarshal(mBytes, &m); err != nil {
		return SegmentManifest{}, fmt.Errorf("stream: decode manifest %s: %w", cleanName, err)
	}
	stored, _, err := s.be.Get(ctx, s.chunkKey(m.ChunkHash), backend.Unbounded)
	if err != nil {
		return SegmentManifest{}, fmt.Errorf("stream: get chunk %s: %w", m.ChunkHash, err)
	}
	gotChunk := blake3.Sum256(stored)
	if hex.EncodeToString(gotChunk[:]) != m.ChunkHash {
		return SegmentManifest{}, fmt.Errorf("%w: chunk %s corrupted", ErrDigestMismatch, m.ChunkHash)
	}

	payload := stored
	if m.Sealed {
		if s.cipher == nil {
			return SegmentManifest{}, errors.New("stream: segment is sealed but no cipher configured")
		}
		plainBound, err := s.cipher.Open(stored, m.KeyID)
		if err != nil {
			return SegmentManifest{}, fmt.Errorf("stream: open %s: %w", cleanName, err)
		}
		payload, err = unwrapBound(plainBound, s.sealContext(m.RawBLAKE3))
		if err != nil {
			return SegmentManifest{}, err
		}
	}

	raw := payload
	if m.Compressed {
		gr, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return SegmentManifest{}, fmt.Errorf("stream: gunzip %s: %w", cleanName, err)
		}
		raw, err = io.ReadAll(gr)
		_ = gr.Close()
		if err != nil {
			return SegmentManifest{}, fmt.Errorf("stream: gunzip read %s: %w", cleanName, err)
		}
	}

	gotRaw := blake3.Sum256(raw)
	if hex.EncodeToString(gotRaw[:]) != m.RawBLAKE3 {
		return SegmentManifest{}, fmt.Errorf("%w: %s got=%s want=%s", ErrDigestMismatch, cleanName, hex.EncodeToString(gotRaw[:]), m.RawBLAKE3)
	}
	if _, err := w.Write(raw); err != nil {
		return SegmentManifest{}, err
	}
	return m, nil
}

// ListSegments returns all archived segment names in ascending lexicographical order.
func (s *Store) ListSegments(ctx context.Context) ([]string, error) {
	prefix := s.prefix + "/segments/"
	objs, errCh := s.be.List(ctx, prefix)
	var names []string
	for obj := range objs {
		name := strings.TrimPrefix(obj.Key, prefix)
		if name != "" && !strings.Contains(name, "/") {
			names = append(names, name)
		}
	}
	if err := <-errCh; err != nil {
		return nil, err
	}
	sort.Strings(names)
	return names, nil
}

// Status returns the current StreamCursor from <prefix>/latest.
func (s *Store) Status(ctx context.Context) (StreamCursor, error) {
	b, _, err := s.be.Get(ctx, s.latestKey(), maxManifestBytes)
	if err != nil {
		return StreamCursor{}, err
	}
	var cur StreamCursor
	if err := json.Unmarshal(b, &cur); err != nil {
		return StreamCursor{}, err
	}
	return cur, nil
}

// Pump streams frames continuously from src into s until src closes or ctx ends.
func (s *Store) Pump(ctx context.Context, src Source, opts ArchiveOptions) (int64, error) {
	frames, err := src.PullFrames(ctx)
	if err != nil {
		return 0, fmt.Errorf("stream: pull %s: %w", src.Name(), err)
	}
	var count int64
	for {
		select {
		case <-ctx.Done():
			return count, ctx.Err()
		case f, ok := <-frames:
			if !ok {
				return count, nil
			}
			wire, err := EncodeFrame(f)
			if err != nil {
				return count, err
			}
			segName := fmt.Sprintf("f-%010d", f.ID)
			fOpts := opts
			fOpts.Flags = f.Flags
			if _, err := s.ArchiveSegment(ctx, segName, bytes.NewReader(wire), fOpts); err != nil {
				return count, err
			}
			count++
		}
	}
}
