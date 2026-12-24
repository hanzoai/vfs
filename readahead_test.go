package vfs_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hanzo.ai/vfs"
	"hanzo.ai/vfs/internal/storetest"
	"hanzo.ai/vfs/pkg/backend"
	"hanzo.ai/vfs/pkg/readahead"
)

type meteredBackend struct {
	backend.Backend
	delay        time.Duration
	getRanges    atomic.Int64
	bytesFetched atomic.Int64
	onRange      func(ctx context.Context, key string, off, n int64)
}

func (m *meteredBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	m.getRanges.Add(1)
	if m.onRange != nil {
		m.onRange(ctx, key, off, n)
	}
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	b, err := m.Backend.GetRange(ctx, key, off, n)
	if err == nil {
		m.bytesFetched.Add(int64(len(b)))
	}
	return b, err
}

func (m *meteredBackend) reset() {
	m.getRanges.Store(0)
	m.bytesFetched.Store(0)
}

func TestReadAheadSequentialCoalescingAcceptance(t *testing.T) {
	const fileSize = 8 << 20 // 8 MiB (~16 FastCDC chunks in one pack)
	const readSize = 256 << 10
	const s3RTT = 4 * time.Millisecond

	data := content(19001, fileSize)
	be, c, v := newMem(t)
	in := write(t, v, vfs.RootInode, "seq.bin", data)
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Plain local disk baseline for the same 8 MiB sequential read.
	diskPath := filepath.Join(t.TempDir(), "seq.bin")
	if err := os.WriteFile(diskPath, data, 0o600); err != nil {
		t.Fatalf("write plain disk file: %v", err)
	}
	diskStart := time.Now()
	df, err := os.Open(diskPath)
	if err != nil {
		t.Fatal(err)
	}
	diskBuf := make([]byte, readSize)
	var diskRead int
	for {
		n, err := df.Read(diskBuf)
		diskRead += n
		if err == io.EOF {
			break
		}
		if err != nil {
			df.Close()
			t.Fatal(err)
		}
	}
	df.Close()
	diskDur := time.Since(diskStart)
	diskMBs := float64(diskRead) / (1 << 20) / max(diskDur.Seconds(), 1e-9)

	runColdSequential := func(enableRA bool) (mbPerSec float64, gets int64, fetched int64) {
		mb := &meteredBackend{Backend: be, delay: s3RTT}
		ro, err := vfs.Open(ctx, vfs.Config{Backend: mb, Cipher: c, Cache: 64 << 20})
		if err != nil {
			t.Fatalf("open ro volume: %v", err)
		}
		defer ro.Close()

		f, err := ro.Open(ctx, in.ID)
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		if !enableRA {
			f.DisableReadAhead()
		}

		got := make([]byte, 0, fileSize)
		buf := make([]byte, readSize)
		start := time.Now()
		for off := int64(0); off < fileSize; {
			n, err := f.ReadAt(ctx, buf, off)
			got = append(got, buf[:n]...)
			off += int64(n)
			if err == io.EOF {
				break
			}
			if err != nil {
				f.Close()
				t.Fatalf("ReadAt(%d): %v", off, err)
			}
		}
		dur := time.Since(start)
		if err := f.Close(); err != nil {
			t.Fatalf("close file: %v", err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("sequential read data mismatch (enableRA=%v)", enableRA)
		}
		mbPerSec = float64(fileSize) / (1 << 20) / max(dur.Seconds(), 1e-9)
		return mbPerSec, mb.getRanges.Load(), mb.bytesFetched.Load()
	}

	baseMBs, baseGETs, baseFetched := runColdSequential(false)
	raMBs, raGETs, raFetched := runColdSequential(true)

	baseAmp := float64(baseFetched) / float64(fileSize)
	raAmp := float64(raFetched) / float64(fileSize)

	t.Logf("Cold sequential 8 MiB (RTT=%v):", s3RTT)
	t.Logf("  plain local disk : %.1f MB/s", diskMBs)
	t.Logf("  vfs baseline     : %.1f MB/s | GetRange=%d | fetched=%d B | used=%d B | amp=%.3fx",
		baseMBs, baseGETs, baseFetched, fileSize, baseAmp)
	t.Logf("  vfs readahead    : %.1f MB/s | GetRange=%d | fetched=%d B | used=%d B | amp=%.3fx",
		raMBs, raGETs, raFetched, fileSize, raAmp)

	if raGETs >= baseGETs {
		t.Fatalf("expected fewer GetRange calls with readahead+coalescing: got %d vs baseline %d", raGETs, baseGETs)
	}
	if raMBs <= baseMBs {
		t.Fatalf("expected higher cold sequential MB/s with readahead+coalescing: got %.1f vs baseline %.1f", raMBs, baseMBs)
	}
	if raAmp > 1.05 {
		t.Fatalf("byte amplification too high: %.3fx (fetched=%d, used=%d)", raAmp, raFetched, fileSize)
	}
}

func TestReadAheadLargeMultiChunkCoalescing(t *testing.T) {
	const fileSize = 6 << 20
	data := content(19002, fileSize)
	be := storetest.NewMem()
	c := vfs.Hybrid(newKey(t))
	initCfg := cfg(be, c, 0)
	initCfg.Workers = 1
	if err := vfs.Create(ctx, initCfg); err != nil {
		t.Fatal(err)
	}
	attCfg := cfg(be, c, 1)
	attCfg.Workers = 1
	v, err := vfs.Attach(ctx, attCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	in := write(t, v, vfs.RootInode, "multi.bin", data)
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Baseline: single 4 MiB cold read without coalescing.
	mbBase := &meteredBackend{Backend: be}
	roBase, err := vfs.Open(ctx, vfs.Config{Backend: mbBase, Cipher: c, Cache: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer roBase.Close()
	fb, err := roBase.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	fb.DisableReadAhead()
	bufBase := make([]byte, 4<<20)
	if n, err := fb.ReadAt(ctx, bufBase, 0); err != nil || n != len(bufBase) {
		t.Fatalf("baseline ReadAt: n=%d err=%v", n, err)
	}
	fb.Close()

	// Coalesced: single 4 MiB cold read with default policy.
	mbCoal := &meteredBackend{Backend: be}
	roCoal, err := vfs.Open(ctx, vfs.Config{Backend: mbCoal, Cipher: c, Cache: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer roCoal.Close()
	fc, err := roCoal.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	bufCoal := make([]byte, 4<<20)
	if n, err := fc.ReadAt(ctx, bufCoal, 0); err != nil || n != len(bufCoal) {
		t.Fatalf("coalesced ReadAt: n=%d err=%v", n, err)
	}
	fc.Close()

	if !bytes.Equal(bufCoal, data[:4<<20]) {
		t.Fatal("coalesced read content mismatch")
	}
	if mbCoal.getRanges.Load() != 1 {
		t.Fatalf("expected 1 coalesced GetRange for 4 MiB contiguous read, got %d (baseline=%d)",
			mbCoal.getRanges.Load(), mbBase.getRanges.Load())
	}
	if mbBase.getRanges.Load() <= 1 {
		t.Fatalf("expected baseline to span multiple chunks, got %d", mbBase.getRanges.Load())
	}
}

func TestReadAheadRandomReadNoWastedPrefetch(t *testing.T) {
	const fileSize = 6 << 20
	data := content(19003, fileSize)
	be, c, v := newMem(t)
	in := write(t, v, vfs.RootInode, "rand.bin", data)
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	offsets := []int64{4 << 20, 128 << 10, 5 << 20, 2 << 20, 512 << 10}
	runRandom := func(enableRA bool) (gets int64, fetched int64) {
		mb := &meteredBackend{Backend: be}
		ro, err := vfs.Open(ctx, vfs.Config{Backend: mb, Cipher: c, Cache: 64 << 20})
		if err != nil {
			t.Fatal(err)
		}
		defer ro.Close()
		f, err := ro.Open(ctx, in.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !enableRA {
			f.DisableReadAhead()
		}
		buf := make([]byte, 4<<10)
		for _, off := range offsets {
			n, err := f.ReadAt(ctx, buf, off)
			if err != nil || n != len(buf) {
				f.Close()
				t.Fatalf("ReadAt(%d): n=%d err=%v", off, n, err)
			}
			if !bytes.Equal(buf, data[off:off+int64(len(buf))]) {
				f.Close()
				t.Fatalf("data mismatch at %d", off)
			}
		}
		f.Close()
		return mb.getRanges.Load(), mb.bytesFetched.Load()
	}

	baseGETs, baseFetched := runRandom(false)
	raGETs, raFetched := runRandom(true)
	if raGETs != baseGETs || raFetched != baseFetched {
		t.Fatalf("random reads should not trigger wasted prefetch: ra=(%d GETs, %d B) vs base=(%d GETs, %d B)",
			raGETs, raFetched, baseGETs, baseFetched)
	}
}

func TestReadAheadSeekCancelsInflightPrefetch(t *testing.T) {
	const fileSize = 6 << 20
	data := content(19004, fileSize)
	be, c, v := newMem(t)
	in := write(t, v, vfs.RootInode, "cancel.bin", data)
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	prefetchEntered := make(chan struct{})
	prefetchCancelled := make(chan struct{})
	var callNum atomic.Int64

	mb := &meteredBackend{
		Backend: be,
		onRange: func(rctx context.Context, key string, off, n int64) {
			// Calls 1..2 are the two foreground sequential reads; call 3 is the background prefetch.
			if callNum.Add(1) == 3 {
				close(prefetchEntered)
				<-rctx.Done()
				close(prefetchCancelled)
			}
		},
	}

	ro, err := vfs.Open(ctx, vfs.Config{Backend: mb, Cipher: c, Cache: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()

	f, err := ro.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	f.SetReadAhead(readahead.Policy{
		ConfirmReads:    2,
		InitialWindow:   2 << 20,
		MaxWindow:       4 << 20,
		MaxChunks:       8,
		SequentialSlack: 4 << 10,
	}, readahead.DefaultCoalescePolicy())

	buf := make([]byte, 64<<10)
	// First two sequential reads confirm sequential stream and launch prefetch wave.
	if _, err := f.ReadAt(ctx, buf, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(ctx, buf, 64<<10); err != nil {
		t.Fatal(err)
	}
	// If chunks 0 and 1 were in the same chunk, advance until prefetch triggers.
	for off := int64(128 << 10); off < 2<<20; off += 64 << 10 {
		select {
		case <-prefetchEntered:
			goto entered
		default:
		}
		if _, err := f.ReadAt(ctx, buf, off); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-prefetchEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for background prefetch to start")
	}

entered:
	// Random jump to the end of the file must cancel the in-flight prefetch.
	if _, err := f.ReadAt(ctx, buf, fileSize-64<<10); err != nil {
		t.Fatalf("seek ReadAt: %v", err)
	}
	select {
	case <-prefetchCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight prefetch was not cancelled on random seek")
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestReadAheadConcurrentReadersAndClose(t *testing.T) {
	const fileSize = 4 << 20
	data := content(19005, fileSize)
	be, c, v := newMem(t)
	in := write(t, v, vfs.RootInode, "conc.bin", data)
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	mb := &meteredBackend{Backend: be, delay: time.Millisecond}
	ro, err := vfs.Open(ctx, vfs.Config{Backend: mb, Cipher: c, Cache: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f, err := ro.Open(ctx, in.ID)
			if err != nil {
				t.Errorf("open: %v", err)
				return
			}
			defer f.Close()
			got := make([]byte, 0, fileSize)
			buf := make([]byte, 128<<10)
			for off := int64(0); off < fileSize; {
				n, err := f.ReadAt(ctx, buf, off)
				got = append(got, buf[:n]...)
				off += int64(n)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Errorf("ReadAt: %v", err)
					return
				}
			}
			if !bytes.Equal(got, data) {
				t.Errorf("concurrent sequential read mismatch")
			}
		}()
	}
	wg.Wait()
}

func TestReadAheadCloseCancelsInflightPrefetch(t *testing.T) {
	const fileSize = 6 << 20
	data := content(19006, fileSize)
	be, c, v := newMem(t)
	in := write(t, v, vfs.RootInode, "close-cancel.bin", data)
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	prefetchEntered := make(chan struct{})
	var prefetchExited atomic.Bool
	var callNum atomic.Int64

	mb := &meteredBackend{
		Backend: be,
		onRange: func(rctx context.Context, key string, off, n int64) {
			if callNum.Add(1) == 3 {
				close(prefetchEntered)
				<-rctx.Done()
				prefetchExited.Store(true)
			}
		},
	}

	ro, err := vfs.Open(ctx, vfs.Config{Backend: mb, Cipher: c, Cache: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()

	fh, err := ro.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	fh.SetReadAhead(readahead.Policy{
		ConfirmReads:    2,
		InitialWindow:   2 << 20,
		MaxWindow:       4 << 20,
		MaxChunks:       8,
		SequentialSlack: 4 << 10,
	}, readahead.DefaultCoalescePolicy())

	buf := make([]byte, 64<<10)
	for off := int64(0); off < 2<<20; off += 64 << 10 {
		select {
		case <-prefetchEntered:
			goto entered
		default:
		}
		if _, err := fh.ReadAt(ctx, buf, off); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-prefetchEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for background prefetch to start")
	}

entered:
	if err := fh.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !prefetchExited.Load() {
		t.Fatal("File.Close returned before in-flight background prefetch was cancelled and exited")
	}
}

func TestReadAheadCallerContextCancelsInflightPrefetch(t *testing.T) {
	const fileSize = 6 << 20
	data := content(19007, fileSize)
	be, c, v := newMem(t)
	in := write(t, v, vfs.RootInode, "ctx-cancel.bin", data)
	if err := v.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	prefetchEntered := make(chan struct{})
	prefetchCancelled := make(chan struct{})
	var callNum atomic.Int64

	mb := &meteredBackend{
		Backend: be,
		onRange: func(rctx context.Context, key string, off, n int64) {
			if callNum.Add(1) == 3 {
				close(prefetchEntered)
				<-rctx.Done()
				close(prefetchCancelled)
			}
		},
	}

	ro, err := vfs.Open(ctx, vfs.Config{Backend: mb, Cipher: c, Cache: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()

	fh, err := ro.Open(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	fh.SetReadAhead(readahead.Policy{
		ConfirmReads:    2,
		InitialWindow:   2 << 20,
		MaxWindow:       4 << 20,
		MaxChunks:       8,
		SequentialSlack: 4 << 10,
	}, readahead.DefaultCoalescePolicy())

	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	buf := make([]byte, 64<<10)
	for off := int64(0); off < 2<<20; off += 64 << 10 {
		select {
		case <-prefetchEntered:
			goto entered
		default:
		}
		if _, err := fh.ReadAt(rctx, buf, off); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-prefetchEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for background prefetch to start")
	}

entered:
	cancel()
	select {
	case <-prefetchCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("cancelling caller context did not cancel in-flight background prefetch")
	}

	// Subsequent read with a fresh context must still succeed cleanly.
	check := make([]byte, 64<<10)
	n, err := fh.ReadAt(ctx, check, fileSize-64<<10)
	if err != nil || n != len(check) {
		t.Fatalf("post-cancel ReadAt: n=%d err=%v", n, err)
	}
	if !bytes.Equal(check, data[fileSize-64<<10:]) {
		t.Fatal("post-cancel ReadAt data mismatch")
	}
}
