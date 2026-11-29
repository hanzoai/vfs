package vfs

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luxfi/age"

	"github.com/hanzoai/vfs/internal/storetest"
)

// legacyStore is the store of the fixture under the place it was written at.
type legacyStore struct{ *storetest.Mem }

func (legacyStore) String() string { return "mem://legacy-journal-fixture" }

// testdata/legacy-journal.tar.gz is what the build before journals were bound to their place
// (0b56b28) left: a Volume whose Round 1 wrote a file, fsynced it and closed without
// publishing, so the change is only in the journal <id>/r1. A node upgraded in that state
// replays it, under the new build, instead of reporting it lost; and the old journal goes
// once its changes are in the store.
func TestAJournalOfTheBuildBeforeIsReplayed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	untar(t, "testdata/legacy-journal.tar.gz", dir)
	mem := storetest.NewMem()
	root := filepath.Join(dir, "store")
	if err := filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		return mem.Put(ctx, filepath.ToSlash(rel), b)
	}); err != nil {
		t.Fatal(err)
	}
	k, err := age.ParseHybridIdentity(goldenIdentity)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Backend: legacyStore{mem}, Cipher: Hybrid(k), Round: 2, Journal: filepath.Join(dir, "journal"),
		JournalCapacity: 16 << 20, Bound: time.Hour, Disk: storetest.Disk}
	v, err := Attach(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	if rec := v.Recovery(); rec.Lost || rec.Replayed == 0 {
		t.Fatalf("the journal the build before left was not replayed: %+v", rec)
	}
	in, err := v.Lookup(ctx, RootInode, "acknowledged")
	if err != nil {
		t.Fatal(err)
	}
	f, err := v.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, in.Size)
	if _, err := f.ReadAt(ctx, buf, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(buf), "written and fsynced") {
		t.Fatalf("replayed file holds %q", buf)
	}
	old := v.legacyJournalOf(1).at
	for _, p := range []string{old.dir, old.key} {
		if exists(p) {
			t.Fatalf("%s is still there after its changes were published", p)
		}
	}
}

func untar(t *testing.T, archive, dst string) {
	t.Helper()
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dst, filepath.FromSlash(h.Name))
		if !strings.HasPrefix(p, dst+string(filepath.Separator)) {
			t.Fatalf("%s leaves the directory", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(p, 0o700); err != nil {
				t.Fatal(err)
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(tr)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
}
