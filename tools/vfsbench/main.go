// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Command vfsbench runs throughput and latency benchmarks against VFS,
// ext4, and overlayfs on the same host.
//
//	go run ./tools/vfsbench -duration 30s -size 1G -csv vfsbench.csv
//	go run ./tools/vfsbench -json -duration 10s
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luxfi/age"

	"github.com/hanzoai/vfs"
	"github.com/hanzoai/vfs/internal/storetest"
	"github.com/hanzoai/vfs/pkg/backend"
	_ "github.com/hanzoai/vfs/pkg/backend/file"
)

const (
	defaultDuration = 30 * time.Second
	defaultSize     = 1 << 30 // 1 GiB
)

type benchmarkConfig struct {
	Duration     time.Duration
	TotalSize    int64
	Backend      string
	CSVPath      string
	JSONPath     string
	Seed         int64
	Verbose      bool
	RunExt4      bool
	RunOverlayFS bool
}

type backendType int

const (
	backendVFS backendType = iota
	backendExt4
	backendOverlayFS
)

type benchmarkResult struct {
	Backend       string
	Operation     string
	DurationMs    int64
	TotalBytes    int64
	ThroughputMBs float64
	OpsCount      int64
	P50LatencyMs  float64
	P99LatencyMs  float64
	MaxLatencyMs  float64
	Error         string
}

type latencyRecorder struct {
	mu        sync.Mutex
	latencies []time.Duration
}

func (l *latencyRecorder) record(d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.latencies = append(l.latencies, d)
}

func (l *latencyRecorder) percentile(p float64) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.latencies) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(l.latencies))
	copy(sorted, l.latencies)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func (l *latencyRecorder) max() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	var max time.Duration
	for _, d := range l.latencies {
		if d > max {
			max = d
		}
	}
	return max
}

func (l *latencyRecorder) count() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return int64(len(l.latencies))
}

func main() {
	cfg := &benchmarkConfig{}
	flag.DurationVar(&cfg.Duration, "duration", defaultDuration, "benchmark duration")
	flag.Int64Var(&cfg.TotalSize, "size", defaultSize, "total data size in bytes")
	flag.StringVar(&cfg.Backend, "backend", "file:///tmp/vfsbench", "VFS backend URL")
	flag.StringVar(&cfg.CSVPath, "csv", "", "optional CSV output path")
	flag.StringVar(&cfg.JSONPath, "json", "", "optional JSON output path")
	flag.Int64Var(&cfg.Seed, "seed", time.Now().UnixNano(), "random seed")
	flag.BoolVar(&cfg.Verbose, "verbose", false, "verbose output")
	flag.BoolVar(&cfg.RunExt4, "ext4", true, "run ext4 benchmark (requires /tmp on ext4)")
	flag.BoolVar(&cfg.RunOverlayFS, "overlayfs", false, "run overlayfs benchmark (requires mount)")
	flag.Parse()

	rand.Seed(cfg.Seed)

	fmt.Printf("=== VFS Benchmark Suite ===\n")
	fmt.Printf("Duration: %v, Size: %d bytes\n", cfg.Duration, cfg.TotalSize)
	fmt.Printf("VFS Backend: %s\n", cfg.Backend)
	fmt.Printf("Host: %s/%s (%d CPUs)\n\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())

	var allResults []benchmarkResult

	// Run VFS benchmark
	fmt.Println("--- Running VFS benchmark ---")
	vfsResults := runVFSBenchmark(cfg)
	allResults = append(allResults, vfsResults...)
	printResults(vfsResults)

	// Run ext4 benchmark if requested
	if cfg.RunExt4 {
		fmt.Println("\n--- Running ext4 benchmark ---")
		ext4Results := runExt4Benchmark(cfg)
		allResults = append(allResults, ext4Results...)
		printResults(ext4Results)
	}

	// Run overlayfs benchmark if requested
	if cfg.RunOverlayFS {
		fmt.Println("\n--- Running overlayfs benchmark ---")
		overlayResults := runOverlayFSBenchmark(cfg)
		allResults = append(allResults, overlayResults...)
		printResults(overlayResults)
	}

	// Write results
	if cfg.CSVPath != "" {
		if err := writeCSV(cfg.CSVPath, allResults); err != nil {
			fmt.Fprintf(os.Stderr, "write csv: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("\nResults written to %s\n", cfg.CSVPath)
	}
	if cfg.JSONPath != "" {
		if err := writeJSON(cfg.JSONPath, allResults); err != nil {
			fmt.Fprintf(os.Stderr, "write json: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("Results written to %s\n", cfg.JSONPath)
	}

	fmt.Println("\n=== Summary ===")
	printSummaryTable(allResults)
}

func runVFSBenchmark(cfg *benchmarkConfig) []benchmarkResult {
	ctx := context.Background()

	// Generate key
	key, err := age.GenerateHybridIdentity()
	if err != nil {
		fmt.Fprintf(os.Stderr, "generate key: %v\n", err)
		os.Exit(1)
	}
	cipher := vfs.Hybrid(key)

	// Open backend
	uniqueBackend := cfg.Backend + "-" + fmt.Sprintf("%d", time.Now().UnixNano())
	be, err := backend.Open(ctx, uniqueBackend)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open backend: %v\n", err)
		os.Exit(1)
	}

	// Create volume
	config := vfs.Config{
		Backend:         be,
		Cipher:          cipher,
		Round:           0,
		Journal:         storetest.Journals(),
		JournalCapacity: 64 << 20,
		Disk:            storetest.Disk,
	}
	if err := vfs.Create(ctx, config); err != nil {
		fmt.Fprintf(os.Stderr, "create volume: %v\n", err)
		os.Exit(1)
	}

	// Attach at round 1
	v, err := vfs.Attach(ctx, vfs.Config{
		Backend:         be,
		Cipher:          cipher,
		Round:           1,
		Journal:         storetest.Journals(),
		JournalCapacity: 64 << 20,
		Disk:            storetest.Disk,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "attach: %v\n", err)
		os.Exit(1)
	}
	defer v.Close()

	var results []benchmarkResult

	// Sequential write
	results = append(results, benchVFSSequentialWrite(ctx, v, cfg)...)
	// Sequential read
	results = append(results, benchVFSSequentialRead(ctx, v, cfg)...)
	// Random write
	results = append(results, benchVFSRandomWrite(ctx, v, cfg)...)
	// Random read
	results = append(results, benchVFSRandomRead(ctx, v, cfg)...)

	return results
}

func benchVFSSequentialWrite(ctx context.Context, v *vfs.Volume, cfg *benchmarkConfig) []benchmarkResult {
	const blockSize = 1 << 20 // 1 MiB blocks
	numBlocks := cfg.TotalSize / blockSize
	if numBlocks == 0 {
		numBlocks = 1
	}

	data := make([]byte, blockSize)
	if _, err := rand.Read(data); err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "seq_write", Error: err.Error()}}
	}

	recorder := &latencyRecorder{}
	var totalBytes atomic.Int64
	var opsCount atomic.Int64

	in, err := v.Create(ctx, vfs.RootInode, "seq_write.dat", 0o644)
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "seq_write", Error: err.Error()}}
	}
	f, err := v.Open(ctx, in.ID)
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "seq_write", Error: err.Error()}}
	}

	start := time.Now()
	endTime := start.Add(cfg.Duration)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		offset := int64(0)
		for time.Now().Before(endTime) {
			opStart := time.Now()
			n, err := f.WriteAt(ctx, data, offset)
			if err != nil {
				fmt.Fprintf(os.Stderr, "write error: %v\n", err)
				break
			}
			recorder.record(time.Since(opStart))
			totalBytes.Add(int64(n))
			opsCount.Add(1)
			offset += blockSize
			if offset >= cfg.TotalSize {
				offset = 0 // wrap around
			}
		}
	}()

	wg.Wait()
	flushStart := time.Now()
	if err := v.Flush(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "flush error: %v\n", err)
	}
	_ = time.Since(flushStart)

	duration := time.Since(start).Milliseconds()
	throughput := float64(totalBytes.Load()) / 1024.0 / 1024.0 / (float64(duration) / 1000.0)

	return []benchmarkResult{{
		Backend:       "vfs",
		Operation:     "seq_write",
		DurationMs:    duration,
		TotalBytes:    totalBytes.Load(),
		ThroughputMBs: throughput,
		OpsCount:      opsCount.Load(),
		P50LatencyMs:  float64(recorder.percentile(0.5).Microseconds()) / 1000.0,
		P99LatencyMs:  float64(recorder.percentile(0.99).Microseconds()) / 1000.0,
		MaxLatencyMs:  float64(recorder.max().Microseconds()) / 1000.0,
	}}
}

func benchVFSSequentialRead(ctx context.Context, v *vfs.Volume, cfg *benchmarkConfig) []benchmarkResult {
	const blockSize = 1 << 20
	numBlocks := cfg.TotalSize / blockSize
	if numBlocks == 0 {
		numBlocks = 1
	}

	// First ensure data exists
	in, err := v.Lookup(ctx, vfs.RootInode, "seq_write.dat")
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "seq_read", Error: "seq_write.dat not found"}}
	}
	f, err := v.Open(ctx, in.ID)
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "seq_read", Error: err.Error()}}
	}

	recorder := &latencyRecorder{}
	var totalBytes atomic.Int64
	var opsCount atomic.Int64

	buf := make([]byte, blockSize)

	start := time.Now()
	endTime := start.Add(cfg.Duration)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		offset := int64(0)
		for time.Now().Before(endTime) {
			opStart := time.Now()
			n, err := f.ReadAt(ctx, buf, offset)
			if err != nil && n == 0 {
				break
			}
			recorder.record(time.Since(opStart))
			totalBytes.Add(int64(n))
			opsCount.Add(1)
			offset += blockSize
			if offset >= cfg.TotalSize {
				offset = 0
			}
		}
	}()

	wg.Wait()

	duration := time.Since(start).Milliseconds()
	throughput := float64(totalBytes.Load()) / 1024.0 / 1024.0 / (float64(duration) / 1000.0)

	return []benchmarkResult{{
		Backend:       "vfs",
		Operation:     "seq_read",
		DurationMs:    duration,
		TotalBytes:    totalBytes.Load(),
		ThroughputMBs: throughput,
		OpsCount:      opsCount.Load(),
		P50LatencyMs:  float64(recorder.percentile(0.5).Microseconds()) / 1000.0,
		P99LatencyMs:  float64(recorder.percentile(0.99).Microseconds()) / 1000.0,
		MaxLatencyMs:  float64(recorder.max().Microseconds()) / 1000.0,
	}}
}

func benchVFSRandomWrite(ctx context.Context, v *vfs.Volume, cfg *benchmarkConfig) []benchmarkResult {
	const blockSize = 4 << 10 // 4 KiB blocks
	numBlocks := cfg.TotalSize / blockSize
	if numBlocks == 0 {
		numBlocks = 1
	}

	data := make([]byte, blockSize)
	if _, err := rand.Read(data); err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "rand_write", Error: err.Error()}}
	}

	recorder := &latencyRecorder{}
	var totalBytes atomic.Int64
	var opsCount atomic.Int64

	in, err := v.Create(ctx, vfs.RootInode, "rand_write.dat", 0o644)
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "rand_write", Error: err.Error()}}
	}
	// Pre-extend file
	if err := v.Truncate(ctx, in.ID, uint64(cfg.TotalSize)); err != nil {
		fmt.Fprintf(os.Stderr, "truncate error: %v\n", err)
	}
	f, err := v.Open(ctx, in.ID)
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "rand_write", Error: err.Error()}}
	}

	start := time.Now()
	endTime := start.Add(cfg.Duration)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r := rand.New(rand.NewSource(12345))
		for time.Now().Before(endTime) {
			offset := int64(r.Uint64() % uint64(numBlocks) * blockSize)
			opStart := time.Now()
			n, err := f.WriteAt(ctx, data, offset)
			if err != nil {
				fmt.Fprintf(os.Stderr, "write error: %v\n", err)
				break
			}
			recorder.record(time.Since(opStart))
			totalBytes.Add(int64(n))
			opsCount.Add(1)
		}
	}()

	wg.Wait()
	flushStart := time.Now()
	if err := v.Flush(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "flush error: %v\n", err)
	}
	_ = time.Since(flushStart)

	duration := time.Since(start).Milliseconds()
	throughput := float64(totalBytes.Load()) / 1024.0 / 1024.0 / (float64(duration) / 1000.0)

	return []benchmarkResult{{
		Backend:       "vfs",
		Operation:     "rand_write",
		DurationMs:    duration,
		TotalBytes:    totalBytes.Load(),
		ThroughputMBs: throughput,
		OpsCount:      opsCount.Load(),
		P50LatencyMs:  float64(recorder.percentile(0.5).Microseconds()) / 1000.0,
		P99LatencyMs:  float64(recorder.percentile(0.99).Microseconds()) / 1000.0,
		MaxLatencyMs:  float64(recorder.max().Microseconds()) / 1000.0,
	}}
}

func benchVFSRandomRead(ctx context.Context, v *vfs.Volume, cfg *benchmarkConfig) []benchmarkResult {
	const blockSize = 4 << 10
	numBlocks := cfg.TotalSize / blockSize
	if numBlocks == 0 {
		numBlocks = 1
	}

	// Use the random write file
	in, err := v.Lookup(ctx, vfs.RootInode, "rand_write.dat")
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "rand_read", Error: "rand_write.dat not found"}}
	}
	f, err := v.Open(ctx, in.ID)
	if err != nil {
		return []benchmarkResult{{Backend: "vfs", Operation: "rand_read", Error: err.Error()}}
	}

	recorder := &latencyRecorder{}
	var totalBytes atomic.Int64
	var opsCount atomic.Int64

	buf := make([]byte, blockSize)

	start := time.Now()
	endTime := start.Add(cfg.Duration)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r := rand.New(rand.NewSource(12345))
		for time.Now().Before(endTime) {
			offset := int64(r.Uint64() % uint64(numBlocks) * blockSize)
			opStart := time.Now()
			n, err := f.ReadAt(ctx, buf, offset)
			if err != nil && n == 0 {
				break
			}
			recorder.record(time.Since(opStart))
			totalBytes.Add(int64(n))
			opsCount.Add(1)
		}
	}()

	wg.Wait()

	duration := time.Since(start).Milliseconds()
	throughput := float64(totalBytes.Load()) / 1024.0 / 1024.0 / (float64(duration) / 1000.0)

	return []benchmarkResult{{
		Backend:       "vfs",
		Operation:     "rand_read",
		DurationMs:    duration,
		TotalBytes:    totalBytes.Load(),
		ThroughputMBs: throughput,
		OpsCount:      opsCount.Load(),
		P50LatencyMs:  float64(recorder.percentile(0.5).Microseconds()) / 1000.0,
		P99LatencyMs:  float64(recorder.percentile(0.99).Microseconds()) / 1000.0,
		MaxLatencyMs:  float64(recorder.max().Microseconds()) / 1000.0,
	}}
}

func runExt4Benchmark(cfg *benchmarkConfig) []benchmarkResult {
	dir := filepath.Join("/tmp", fmt.Sprintf("vfsbench-ext4-%d", time.Now().UnixNano()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return []benchmarkResult{{Backend: "ext4", Error: err.Error()}}
	}
	defer os.RemoveAll(dir)

	return append(benchFSBenchmark("ext4", dir, cfg, true), benchFSBenchmark("ext4", dir, cfg, false)...)
}

func runOverlayFSBenchmark(cfg *benchmarkConfig) []benchmarkResult {
	// Overlayfs requires root/mount capabilities - skip if not available
	fmt.Println("overlayfs benchmark requires mount capabilities; skipping")
	return []benchmarkResult{{Backend: "overlayfs", Operation: "all", Error: "requires mount capabilities"}}
}

func benchFSBenchmark(backend, dir string, cfg *benchmarkConfig, isWrite bool) []benchmarkResult {
	const blockSize = 1 << 20 // 1 MiB for sequential

	opName := "seq_write"
	if !isWrite {
		opName = "seq_read"
	}

	// Always use the same file for read and write
	filePath := filepath.Join(dir, "seq_write.dat")
	data := make([]byte, blockSize)
	if _, err := rand.Read(data); err != nil {
		return []benchmarkResult{{Backend: backend, Operation: opName, Error: err.Error()}}
	}

	recorder := &latencyRecorder{}
	var totalBytes int64
	var opsCount int64

	start := time.Now()
	endTime := start.Add(cfg.Duration)

	if isWrite {
		f, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return []benchmarkResult{{Backend: backend, Operation: opName, Error: err.Error()}}
		}
		offset := int64(0)
		for time.Now().Before(endTime) {
			opStart := time.Now()
			n, err := f.WriteAt(data, offset)
			if err != nil {
				break
			}
			recorder.record(time.Since(opStart))
			totalBytes += int64(n)
			opsCount++
			offset += blockSize
			if offset >= cfg.TotalSize {
				offset = 0
			}
		}
		syncStart := time.Now()
		f.Sync()
		_ = time.Since(syncStart)
		f.Close()
	} else {
		f, err := os.Open(filePath)
		if err != nil {
			return []benchmarkResult{{Backend: backend, Operation: opName, Error: err.Error()}}
		}
		buf := make([]byte, blockSize)
		offset := int64(0)
		for time.Now().Before(endTime) {
			opStart := time.Now()
			n, err := f.ReadAt(buf, offset)
			if err != nil && n == 0 {
				break
			}
			recorder.record(time.Since(opStart))
			totalBytes += int64(n)
			opsCount++
			offset += blockSize
			if offset >= cfg.TotalSize {
				offset = 0
			}
		}
		f.Close()
	}

	duration := time.Since(start).Milliseconds()
	throughput := float64(totalBytes) / 1024.0 / 1024.0 / (float64(duration) / 1000.0)

	return []benchmarkResult{{
		Backend:       backend,
		Operation:     opName,
		DurationMs:    duration,
		TotalBytes:    totalBytes,
		ThroughputMBs: throughput,
		OpsCount:      opsCount,
		P50LatencyMs:  float64(recorder.percentile(0.5).Microseconds()) / 1000.0,
		P99LatencyMs:  float64(recorder.percentile(0.99).Microseconds()) / 1000.0,
		MaxLatencyMs:  float64(recorder.max().Microseconds()) / 1000.0,
	}}
}

func printResults(results []benchmarkResult) {
	for _, r := range results {
		if r.Error != "" {
			fmt.Printf("  %s %s: ERROR - %s\n", r.Backend, r.Operation, r.Error)
			continue
		}
		fmt.Printf("  %s %s: %.2f MB/s, p50=%.2fms p99=%.2fms max=%.2fms (%d ops, %d MB)\n",
			r.Backend, r.Operation, r.ThroughputMBs,
			r.P50LatencyMs, r.P99LatencyMs, r.MaxLatencyMs,
			r.OpsCount, r.TotalBytes/1024/1024)
	}
}

func printSummaryTable(results []benchmarkResult) {
	fmt.Printf("%-12s %-12s %10s %10s %10s %10s %8s\n", "Backend", "Operation", "MB/s", "p50(ms)", "p99(ms)", "max(ms)", "Ops")
	fmt.Println(strings.Repeat("-", 80))
	for _, r := range results {
		if r.Error != "" {
			fmt.Printf("%-12s %-12s %10s %10s %10s %10s %8s\n", r.Backend, r.Operation, "ERROR", "", "", "", "")
			continue
		}
		fmt.Printf("%-12s %-12s %10.2f %10.2f %10.2f %10.2f %8d\n",
			r.Backend, r.Operation, r.ThroughputMBs, r.P50LatencyMs, r.P99LatencyMs, r.MaxLatencyMs, r.OpsCount)
	}
}

func writeCSV(path string, results []benchmarkResult) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	if err := w.Write([]string{
		"backend", "operation", "duration_ms", "total_bytes",
		"throughput_mb_s", "ops_count", "p50_latency_ms",
		"p99_latency_ms", "max_latency_ms", "error",
	}); err != nil {
		return err
	}

	for _, r := range results {
		if err := w.Write([]string{
			r.Backend,
			r.Operation,
			strconv.FormatInt(r.DurationMs, 10),
			strconv.FormatInt(r.TotalBytes, 10),
			fmt.Sprintf("%.2f", r.ThroughputMBs),
			strconv.FormatInt(r.OpsCount, 10),
			fmt.Sprintf("%.2f", r.P50LatencyMs),
			fmt.Sprintf("%.2f", r.P99LatencyMs),
			fmt.Sprintf("%.2f", r.MaxLatencyMs),
			r.Error,
		}); err != nil {
			return err
		}
	}
	return nil
}

func writeJSON(path string, results []benchmarkResult) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(results)
}
