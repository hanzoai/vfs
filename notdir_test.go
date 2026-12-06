package vfs_test

import (
	"context"
	"errors"
	"io/fs"
	"testing"

	"hanzo.ai/vfs"
)

func TestNonDirParentReturnsErrNotDir(t *testing.T) {
	ctx := context.Background()
	_, _, v := newMem(t)

	f, err := v.Create(ctx, vfs.RootInode, "file", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	other, err := v.Create(ctx, vfs.RootInode, "other", 0o644)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("Lookup", func(t *testing.T) {
		if _, err := v.Lookup(ctx, f.ID, "x"); !errors.Is(err, vfs.ErrNotDir) {
			t.Fatalf("Lookup under file: got %v, want ErrNotDir", err)
		}
		if _, err := v.Lookup(ctx, vfs.InodeID(99999), "x"); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Lookup under missing inode: got %v, want ErrNotExist", err)
		}
	})

	t.Run("Resolve", func(t *testing.T) {
		if _, err := v.Resolve(ctx, "/file/x"); !errors.Is(err, vfs.ErrNotDir) {
			t.Fatalf("Resolve through file: got %v, want ErrNotDir", err)
		}
	})

	t.Run("Remove", func(t *testing.T) {
		if err := v.Remove(ctx, f.ID, "x"); !errors.Is(err, vfs.ErrNotDir) {
			t.Fatalf("Remove under file: got %v, want ErrNotDir", err)
		}
		if err := v.Remove(ctx, vfs.InodeID(99999), "x"); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Remove under missing inode: got %v, want ErrNotExist", err)
		}
	})

	t.Run("Rename", func(t *testing.T) {
		if err := v.Rename(ctx, f.ID, "x", vfs.RootInode, "y", 0); !errors.Is(err, vfs.ErrNotDir) {
			t.Fatalf("Rename with file oldDir: got %v, want ErrNotDir", err)
		}
		if err := v.Rename(ctx, vfs.RootInode, "other", f.ID, "y", 0); !errors.Is(err, vfs.ErrNotDir) {
			t.Fatalf("Rename with file newDir: got %v, want ErrNotDir", err)
		}
		if err := v.Rename(ctx, f.ID, "x", other.ID, "y", 0); !errors.Is(err, vfs.ErrNotDir) {
			t.Fatalf("Rename with file oldDir and newDir: got %v, want ErrNotDir", err)
		}
		if err := v.Rename(ctx, vfs.InodeID(99999), "x", vfs.RootInode, "y", 0); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Rename with missing oldDir: got %v, want ErrNotExist", err)
		}
	})
}
