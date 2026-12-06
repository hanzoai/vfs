package vfs_test

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"hanzo.ai/vfs"
)

func TestFileDoubleClose(t *testing.T) {
	ctx := context.Background()

	t.Run("PreservesSiblingOrphanHandle", func(t *testing.T) {
		_, _, v := newMem(t)
		in, err := v.Create(ctx, vfs.RootInode, "orphan", 0o644)
		if err != nil {
			t.Fatal(err)
		}
		h1, err := v.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		h2, err := v.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}

		want := []byte("hello orphan handle")
		if _, err := h1.WriteAt(ctx, want, 0); err != nil {
			t.Fatal(err)
		}
		if err := v.Remove(ctx, vfs.RootInode, "orphan"); err != nil {
			t.Fatal(err)
		}

		// Closing h1 twice must return os.ErrClosed (fs.ErrClosed) and must not
		// decrement h2's refcount or discard the orphan's live layer while h2 is open.
		if err := h1.Close(); err != nil {
			t.Fatalf("first h1.Close: %v", err)
		}
		if err := h1.Close(); !errors.Is(err, os.ErrClosed) || !errors.Is(err, fs.ErrClosed) {
			t.Fatalf("second h1.Close = %v, want os.ErrClosed", err)
		}

		st, err := h2.Stat(ctx)
		if err != nil {
			t.Fatalf("h2.Stat after h1 double-close: %v", err)
		}
		if st.Size != uint64(len(want)) {
			t.Fatalf("h2.Stat size = %d, want %d", st.Size, len(want))
		}
		got := make([]byte, len(want))
		n, err := h2.ReadAt(ctx, got, 0)
		if err != nil {
			t.Fatalf("h2.ReadAt after h1 double-close: %v", err)
		}
		if n != len(want) || !bytes.Equal(got, want) {
			t.Fatalf("h2.ReadAt = %q (n=%d), want %q", got[:n], n, want)
		}

		if err := h2.Close(); err != nil {
			t.Fatalf("h2.Close: %v", err)
		}
	})

	t.Run("ConcurrentDoubleClose", func(t *testing.T) {
		_, _, v := newMem(t)
		in, err := v.Create(ctx, vfs.RootInode, "conc", 0o644)
		if err != nil {
			t.Fatal(err)
		}
		h1, err := v.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		h2, err := v.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		want := []byte("still alive")
		if _, err := h1.WriteAt(ctx, want, 0); err != nil {
			t.Fatal(err)
		}
		if err := v.Remove(ctx, vfs.RootInode, "conc"); err != nil {
			t.Fatal(err)
		}

		const callers = 8
		var succeeded, alreadyClosed atomic.Int32
		var wg sync.WaitGroup
		for range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				switch err := h1.Close(); {
				case err == nil:
					succeeded.Add(1)
				case errors.Is(err, os.ErrClosed):
					alreadyClosed.Add(1)
				default:
					t.Errorf("unexpected h1.Close error: %v", err)
				}
			}()
		}
		wg.Wait()
		if got := succeeded.Load(); got != 1 {
			t.Fatalf("concurrent h1.Close succeeded %d times, want 1", got)
		}
		if got := alreadyClosed.Load(); got != callers-1 {
			t.Fatalf("concurrent h1.Close returned os.ErrClosed %d times, want %d", got, callers-1)
		}

		got := make([]byte, len(want))
		if _, err := h2.ReadAt(ctx, got, 0); err != nil {
			t.Fatalf("h2.ReadAt after concurrent h1.Close: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("h2.ReadAt = %q, want %q", got, want)
		}
		if err := h2.Close(); err != nil {
			t.Fatalf("h2.Close: %v", err)
		}
	})
}
