// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package stream

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zeebo/blake3"

	"hanzo.ai/vfs/pkg/backend"
)

// LTXInfo mirrors hanzoai/ltx.FileInfo without pulling external SQLite/LTX
// dependencies into hanzo.ai/vfs/pkg/stream. hanzoai/replicate wraps LTXStore
// directly to implement replicate.ReplicaClient over hanzo.ai/vfs (Pure-PQ ZAP
// -> Hanzo S3) with zero AWS SDK imports.
type LTXInfo struct {
	Level     int       `json:"level"`
	MinTXID   uint64    `json:"min_txid"`
	MaxTXID   uint64    `json:"max_txid"`
	Size      int64     `json:"size"`
	CreatedAt time.Time `json:"created_at"`
	ChunkHash string    `json:"chunk_hash"`
	Sealed    bool      `json:"sealed"`
	KeyID     string    `json:"key_id,omitempty"`
}

// LTXStore stores incremental LTX replication files (SQLite WAL / ZapDB /
// generic streams) inside the same content-addressed VFS backend prefix as
// Store: identical LTX payloads share one chunk object (zero duplicate writes).
type LTXStore struct {
	store *Store
}

// NewLTXStore wraps s as an LTX streaming store for hanzoai/replicate.
func NewLTXStore(s *Store) *LTXStore { return &LTXStore{store: s} }

func (l *LTXStore) ltxKey(level int, minTXID, maxTXID uint64) string {
	return fmt.Sprintf("%s/ltx/%04x/%016x-%016x", l.store.prefix, level, minTXID, maxTXID)
}

func (l *LTXStore) ltxLevelPrefix(level int) string {
	return fmt.Sprintf("%s/ltx/%04x/", l.store.prefix, level)
}

// WriteLTX writes one LTX file into the content-addressed VFS backend.
func (l *LTXStore) WriteLTX(ctx context.Context, level int, minTXID, maxTXID uint64, r io.Reader) (LTXInfo, error) {
	if level < 0 {
		return LTXInfo{}, fmt.Errorf("%w: negative level %d", ErrInvalidName, level)
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		return LTXInfo{}, fmt.Errorf("stream: read ltx: %w", err)
	}
	rawSum := blake3.Sum256(raw)
	rawHex := hex.EncodeToString(rawSum[:])

	stored := raw
	var keyID string
	sealed := false
	if l.store.cipher != nil {
		bound := wrapBound(l.store.sealContext(rawHex), raw)
		ct, id, err := l.store.cipher.Seal(bound)
		if err != nil {
			return LTXInfo{}, fmt.Errorf("stream: seal ltx: %w", err)
		}
		stored = ct
		keyID = id
		sealed = true
	}

	chunkSum := blake3.Sum256(stored)
	chunkHex := hex.EncodeToString(chunkSum[:])
	cKey := l.store.chunkKey(chunkHex)
	if _, err := l.store.be.PutIfAbsent(ctx, cKey, stored); err != nil && !errors.Is(err, backend.ErrConflict) {
		if errors.Is(err, backend.ErrTooLarge) {
			if err := l.store.be.Put(ctx, cKey, stored); err != nil {
				return LTXInfo{}, fmt.Errorf("stream: put ltx chunk: %w", err)
			}
		} else {
			return LTXInfo{}, fmt.Errorf("stream: put ltx chunk: %w", err)
		}
	}

	info := LTXInfo{
		Level:     level,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Size:      int64(len(raw)),
		CreatedAt: time.Now().UTC(),
		ChunkHash: chunkHex,
		Sealed:    sealed,
		KeyID:     keyID,
	}
	b, err := json.Marshal(info)
	if err != nil {
		return LTXInfo{}, err
	}
	key := l.ltxKey(level, minTXID, maxTXID)
	if err := l.store.be.Put(ctx, key, b); err != nil {
		return LTXInfo{}, fmt.Errorf("stream: put ltx index %s: %w", key, err)
	}
	return info, nil
}

// OpenLTX opens an LTX file at (level, minTXID, maxTXID). If size > 0, returns
// the byte slice [offset, offset+size), using backend.GetRange directly when
// unsealed to avoid reading the whole object.
func (l *LTXStore) OpenLTX(ctx context.Context, level int, minTXID, maxTXID uint64, offset, size int64) (io.ReadCloser, error) {
	key := l.ltxKey(level, minTXID, maxTXID)
	b, _, err := l.store.be.Get(ctx, key, maxManifestBytes)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	var info LTXInfo
	if err := json.Unmarshal(b, &info); err != nil {
		return nil, err
	}
	cKey := l.store.chunkKey(info.ChunkHash)

	if !info.Sealed && size > 0 {
		data, err := l.store.be.GetRange(ctx, cKey, offset, size)
		if err != nil {
			if errors.Is(err, backend.ErrNotFound) {
				return nil, os.ErrNotExist
			}
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	stored, _, err := l.store.be.Get(ctx, cKey, backend.Unbounded)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	raw := stored
	if info.Sealed {
		if l.store.cipher == nil {
			return nil, errors.New("stream: ltx object is sealed but no cipher configured")
		}
		plainBound, err := l.store.cipher.Open(stored, info.KeyID)
		if err != nil {
			return nil, err
		}
		if len(plainBound) < 4 {
			return nil, ErrCorruptFrame
		}
		n := int(uint32(plainBound[0])<<24 | uint32(plainBound[1])<<16 | uint32(plainBound[2])<<8 | uint32(plainBound[3]))
		if n < 0 || 4+n > len(plainBound) {
			return nil, ErrCorruptFrame
		}
		raw = plainBound[4+n:]
		rawSum := blake3.Sum256(raw)
		wantAAD := l.store.sealContext(hex.EncodeToString(rawSum[:]))
		if !bytes.Equal(plainBound[4:4+n], wantAAD) {
			return nil, fmt.Errorf("%w: ltx stream context mismatch", ErrCorruptFrame)
		}
	}

	if offset > 0 || size > 0 {
		if offset < 0 || offset > int64(len(raw)) {
			return nil, io.EOF
		}
		end := int64(len(raw))
		if size > 0 && offset+size < end {
			end = offset + size
		}
		raw = raw[offset:end]
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

// ListLTX returns LTX entries for level with MaxTXID >= seek, sorted by MinTXID.
func (l *LTXStore) ListLTX(ctx context.Context, level int, seek uint64) ([]LTXInfo, error) {
	prefix := l.ltxLevelPrefix(level)
	objs, errCh := l.store.be.List(ctx, prefix)
	var out []LTXInfo
	for obj := range objs {
		name := strings.TrimPrefix(obj.Key, prefix)
		minHex, maxHex, ok := strings.Cut(name, "-")
		if !ok || strings.Contains(name, "/") {
			continue
		}
		minID, err1 := strconv.ParseUint(minHex, 16, 64)
		maxID, err2 := strconv.ParseUint(maxHex, 16, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		if seek > 0 && maxID < seek {
			continue
		}
		b, _, gerr := l.store.be.Get(ctx, obj.Key, maxManifestBytes)
		if gerr != nil {
			if errors.Is(gerr, backend.ErrNotFound) {
				continue
			}
			return nil, gerr
		}
		var info LTXInfo
		if err := json.Unmarshal(b, &info); err != nil {
			return nil, err
		}
		info.MinTXID = minID
		info.MaxTXID = maxID
		out = append(out, info)
	}
	if err := <-errCh; err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].MinTXID != out[j].MinTXID {
			return out[i].MinTXID < out[j].MinTXID
		}
		return out[i].MaxTXID < out[j].MaxTXID
	})
	return out, nil
}

// DeleteLTX removes the index entries for the named LTX files. Content chunks
// remain eligible for GC once unreferenced.
func (l *LTXStore) DeleteLTX(ctx context.Context, items []LTXInfo) error {
	for _, it := range items {
		if err := l.store.be.Delete(ctx, l.ltxKey(it.Level, it.MinTXID, it.MaxTXID)); err != nil {
			return err
		}
	}
	return nil
}

// DeleteAll removes all LTX index entries under this stream prefix.
func (l *LTXStore) DeleteAll(ctx context.Context) error {
	objs, errCh := l.store.be.List(ctx, l.store.prefix+"/ltx/")
	var keys []string
	for obj := range objs {
		keys = append(keys, obj.Key)
	}
	if err := <-errCh; err != nil {
		return err
	}
	for _, k := range keys {
		if err := l.store.be.Delete(ctx, k); err != nil {
			return err
		}
	}
	return nil
}
