package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestCLIDiskCacheFlags(t *testing.T) {
	dir := t.TempDir()
	be := "--backend=file://" + filepath.Join(dir, "store")
	cacheDir := filepath.Join(dir, "nvme-cache")

	key, err := vfsRun(t, "", "keygen")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := vfsRun(t, key, "init", be); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(dir, "in.bin")
	data := bytes.Repeat([]byte("nvme-cache-cli-test-"), 20_000) // ~400 KiB chunked
	if err := os.WriteFile(src, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := vfsRun(t, key, "put", be, "--round=1", src, "/cached.bin"); err != nil {
		t.Fatal(err)
	}
	got, err := vfsRun(t, key, "get", be, "--disk-cache-dir="+cacheDir, "--disk-cache-bytes=16777216", "/cached.bin")
	if err != nil || got != string(data) {
		t.Fatalf("get with --disk-cache-dir returned %d bytes, %v; want %d", len(got), err, len(data))
	}
	// Second get reuses warm NVMe disk cache.
	got2, err := vfsRun(t, key, "get", be, "--disk-cache-dir="+cacheDir, "--disk-cache-bytes=16777216", "/cached.bin")
	if err != nil || got2 != string(data) {
		t.Fatalf("second get with --disk-cache-dir returned %d bytes, %v; want %d", len(got2), err, len(data))
	}
}
