// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Package cetofs instruments the FUSE/VFS -> Volume and Volume -> Backend
// boundaries of hanzoai/vfs to audit and eliminate redundant requests without
// weakening CAS, fenced-Head, or AEAD guarantees (HIP-1345, CETOFS).
package cetofs

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"hanzo.ai/vfs/pkg/backend"
)

// DefaultCoalesceGap is the gap threshold used to flag adjacent pack GetRange
// calls that could have been merged into one ranged GET.
const DefaultCoalesceGap = 64 << 10

// LatencySummary summarizes observed request latencies in microseconds.
type LatencySummary struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_us"`
	P50   float64 `json:"p50_us"`
	P95   float64 `json:"p95_us"`
	P99   float64 `json:"p99_us"`
}

// SummarizeLatencies computes mean, p50, p95, and p99 in microseconds.
func SummarizeLatencies(durs []time.Duration) LatencySummary {
	n := len(durs)
	if n == 0 {
		return LatencySummary{}
	}
	cp := make([]time.Duration, n)
	copy(cp, durs)
	slices.Sort(cp)
	var sum float64
	for _, d := range cp {
		sum += float64(d.Nanoseconds()) / 1000.0
	}
	pct := func(p float64) float64 {
		idx := int(float64(n-1) * p)
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return float64(cp[idx].Nanoseconds()) / 1000.0
	}
	return LatencySummary{
		Count: n,
		Mean:  sum / float64(n),
		P50:   pct(0.50),
		P95:   pct(0.95),
		P99:   pct(0.99),
	}
}

// StoreSnapshot is a point-in-time summary of Volume -> Backend requests.
type StoreSnapshot struct {
	Get          int64
	GetRange     int64
	Put          int64
	PutIfAbsent  int64
	PutIfVersion int64
	Delete       int64
	List         int64
	Stat         int64

	BytesRead    int64
	BytesWritten int64

	HeadOps int64
	MetaOps int64
	PackOps int64

	RepeatedGets      int64
	GetBeforeCondPut  int64
	CoalesceableRange int64

	Latency LatencySummary
}

// TotalOps returns the total number of backend RPCs observed.
func (s StoreSnapshot) TotalOps() int64 {
	return s.Get + s.GetRange + s.Put + s.PutIfAbsent + s.PutIfVersion + s.Delete + s.List + s.Stat
}

// StoreTracer wraps any backend.Backend to record every store request,
// key class, latency, and CETOFS redundancy pattern.
type StoreTracer struct {
	be backend.Backend

	mu                sync.Mutex
	snap              StoreSnapshot
	seenGets          map[string]int
	lastOp            string
	lastKey           string
	lastPackKey       string
	lastPackEnd       int64
	latencies         []time.Duration
	coalesceGapWindow int64
}

// NewStoreTracer returns a StoreTracer wrapping be.
func NewStoreTracer(be backend.Backend) *StoreTracer {
	return &StoreTracer{
		be:                be,
		seenGets:          make(map[string]int),
		coalesceGapWindow: DefaultCoalesceGap,
	}
}

// Reset clears all recorded counters and latency samples.
func (t *StoreTracer) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.snap = StoreSnapshot{}
	clear(t.seenGets)
	t.lastOp = ""
	t.lastKey = ""
	t.lastPackKey = ""
	t.lastPackEnd = 0
	t.latencies = t.latencies[:0]
}

// Snapshot returns a copy of the current store counters and latency summary.
func (t *StoreTracer) Snapshot() StoreSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.snap
	s.Latency = SummarizeLatencies(t.latencies)
	return s
}

func (t *StoreTracer) classifyKey(key string) {
	switch {
	case key == "head":
		t.snap.HeadOps++
	case strings.HasPrefix(key, "meta/"):
		t.snap.MetaOps++
	case strings.HasPrefix(key, "pack/"):
		t.snap.PackOps++
	}
}

func (t *StoreTracer) Get(ctx context.Context, key string, max int64) ([]byte, backend.Version, error) {
	start := time.Now()
	data, ver, err := t.be.Get(ctx, key, max)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.Get++
	t.snap.BytesRead += int64(len(data))
	t.classifyKey(key)
	if t.seenGets[key] > 0 {
		t.snap.RepeatedGets++
	}
	t.seenGets[key]++
	t.lastOp = "get"
	t.lastKey = key
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return data, ver, err
}

func (t *StoreTracer) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	start := time.Now()
	data, err := t.be.GetRange(ctx, key, off, n)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.GetRange++
	t.snap.BytesRead += int64(len(data))
	t.classifyKey(key)
	if strings.HasPrefix(key, "pack/") && t.lastPackKey == key && off >= t.lastPackEnd && off-t.lastPackEnd <= t.coalesceGapWindow {
		t.snap.CoalesceableRange++
	}
	if strings.HasPrefix(key, "pack/") {
		t.lastPackKey = key
		t.lastPackEnd = off + n
	}
	t.lastOp = "getrange"
	t.lastKey = key
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return data, err
}

func (t *StoreTracer) Put(ctx context.Context, key string, data []byte) error {
	start := time.Now()
	err := t.be.Put(ctx, key, data)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.Put++
	t.snap.BytesWritten += int64(len(data))
	t.classifyKey(key)
	t.lastOp = "put"
	t.lastKey = key
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return err
}

func (t *StoreTracer) PutIfAbsent(ctx context.Context, key string, data []byte) (backend.Version, error) {
	start := time.Now()
	ver, err := t.be.PutIfAbsent(ctx, key, data)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.PutIfAbsent++
	t.snap.BytesWritten += int64(len(data))
	t.classifyKey(key)
	t.lastOp = "putifabsent"
	t.lastKey = key
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return ver, err
}

func (t *StoreTracer) PutIfVersion(ctx context.Context, key string, data []byte, v backend.Version) (backend.Version, error) {
	start := time.Now()
	ver, err := t.be.PutIfVersion(ctx, key, data, v)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.PutIfVersion++
	t.snap.BytesWritten += int64(len(data))
	t.classifyKey(key)
	if t.lastOp == "get" && t.lastKey == key {
		t.snap.GetBeforeCondPut++
	}
	t.lastOp = "putifversion"
	t.lastKey = key
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return ver, err
}

func (t *StoreTracer) Delete(ctx context.Context, key string) error {
	start := time.Now()
	err := t.be.Delete(ctx, key)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.Delete++
	t.classifyKey(key)
	t.lastOp = "delete"
	t.lastKey = key
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return err
}

func (t *StoreTracer) List(ctx context.Context, prefix string) (<-chan backend.Object, <-chan error) {
	start := time.Now()
	objs, errs := t.be.List(ctx, prefix)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.List++
	t.lastOp = "list"
	t.lastKey = prefix
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return objs, errs
}

func (t *StoreTracer) Stat(ctx context.Context, key string) (int64, error) {
	start := time.Now()
	sz, err := t.be.Stat(ctx, key)
	dur := time.Since(start)

	t.mu.Lock()
	t.snap.Stat++
	t.classifyKey(key)
	t.lastOp = "stat"
	t.lastKey = key
	t.latencies = append(t.latencies, dur)
	t.mu.Unlock()
	return sz, err
}

func (t *StoreTracer) Close() error   { return t.be.Close() }
func (t *StoreTracer) String() string { return t.be.String() }

// BoundarySnapshot records FUSE/VFS handler -> Volume boundary crossings.
type BoundarySnapshot struct {
	Lookup  int64
	Stat    int64
	ReadDir int64
	Open    int64
	Read    int64
	Write   int64
	Create  int64
	Mkdir   int64
	Remove  int64
	Rename  int64
	Flush   int64

	Latency LatencySummary
}

// TotalOps returns the total FUSE/VFS -> Volume calls recorded.
func (b BoundarySnapshot) TotalOps() int64 {
	return b.Lookup + b.Stat + b.ReadDir + b.Open + b.Read + b.Write + b.Create + b.Mkdir + b.Remove + b.Rename + b.Flush
}

// BoundaryTracer counts operations crossing the FUSE/VFS -> Volume boundary.
type BoundaryTracer struct {
	mu        sync.Mutex
	snap      BoundarySnapshot
	latencies []time.Duration
}

// NewBoundaryTracer constructs a BoundaryTracer.
func NewBoundaryTracer() *BoundaryTracer { return &BoundaryTracer{} }

// Reset clears counters and latency samples.
func (b *BoundaryTracer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.snap = BoundarySnapshot{}
	b.latencies = b.latencies[:0]
}

// Record records one boundary operation and its elapsed duration.
func (b *BoundaryTracer) Record(op string, dur time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch op {
	case "lookup":
		b.snap.Lookup++
	case "stat":
		b.snap.Stat++
	case "readdir":
		b.snap.ReadDir++
	case "open":
		b.snap.Open++
	case "read":
		b.snap.Read++
	case "write":
		b.snap.Write++
	case "create":
		b.snap.Create++
	case "mkdir":
		b.snap.Mkdir++
	case "remove":
		b.snap.Remove++
	case "rename":
		b.snap.Rename++
	case "flush":
		b.snap.Flush++
	}
	b.latencies = append(b.latencies, dur)
}

// Snapshot returns a copy of the boundary counters and latency summary.
func (b *BoundaryTracer) Snapshot() BoundarySnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.snap
	s.Latency = SummarizeLatencies(b.latencies)
	return s
}
