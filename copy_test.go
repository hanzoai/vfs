package vfs_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hanzoai/vfs"
	"github.com/hanzoai/vfs/internal/storetest"
	"github.com/hanzoai/vfs/pkg/backend"
)

// copyPopulate is a Volume holding every form a file takes (inline, one chunk, many chunks,
// a hole), a directory, a symbolic link, a hard link and an extension object, committed.
func copyPopulate(t testing.TB) (*storetest.Mem, vfs.Cipher, *vfs.Volume, map[string][]byte) {
	be, c, v, want := resealPopulate(t)
	d := mkdir(t, v, vfs.RootInode, "notes")
	write(t, v, d, "memory.md", []byte("the agent's memory"))
	want["notes/memory.md"] = []byte("the agent's memory")
	if _, err := v.Symlink(ctx, vfs.RootInode, "latest", "notes/memory.md"); err != nil {
		t.Fatal(err)
	}
	f5 := mustLookup(t, v, "f5")
	if _, err := v.Link(ctx, f5.ID, d, "f5-again"); err != nil {
		t.Fatal(err)
	}
	want["notes/f5-again"] = want["f5"]
	sparse := write(t, v, vfs.RootInode, "sparse", []byte("start"))
	if err := v.Truncate(ctx, sparse.ID, 3<<20); err != nil {
		t.Fatal(err)
	}
	want["sparse"] = append([]byte("start"), make([]byte, 3<<20-5)...)
	if err := v.PutExt(ctx, "index", []byte("embeddings"), []byte("vectors of the agent's documents")); err != nil {
		t.Fatal(err)
	}
	flush(t, v)
	return be, c, v, want
}

// A backup is a Copy; a restore is a Copy of the backup. Both are the source byte for byte,
// every check of the copy agrees with the source's, and the restored Volume is attached and
// written without touching the source or the backup.
func TestCopyBacksUpAndRestores(t *testing.T) {
	src, c, v, want := copyPopulate(t)
	before := snapshot(t, reopen(t, src, c))

	bk := storetest.NewMem()
	r, err := vfs.Copy(ctx, cfg(src, c, 0), bk)
	if err != nil {
		t.Fatal(err)
	}
	if r.Source.Chunks == 0 || r.Source.Chunks != r.Copy.Chunks || r.Source.Shards != r.Copy.Shards ||
		r.Source.Packs != r.Copy.Packs || r.Source.Inline != r.Copy.Inline || r.Ext != 1 || r.Kept != 0 {
		t.Fatalf("report: %+v source %+v copy %+v", r, r.Source, r.Copy)
	}
	sameSnapshot(t, "the backup", snapshot(t, reopen(t, bk, c)), before)

	rs := storetest.NewMem()
	if _, err := vfs.Copy(ctx, cfg(bk, c, 0), rs); err != nil {
		t.Fatal(err)
	}
	w, err := vfs.Attach(ctx, cfg(rs, c, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if rec := w.Recovery(); rec.Replayed != 0 {
		t.Fatalf("the restored Volume replayed %d changes", rec.Replayed)
	}
	for name, data := range want {
		in, err := w.Resolve(ctx, "/"+name)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		mustEqual(t, "restored "+name, readAll(t, w, in.ID), data)
	}
	if got, err := w.GetExt(ctx, "index", []byte("embeddings")); err != nil || string(got) != "vectors of the agent's documents" {
		t.Fatalf("restored extension object: %q %v", got, err)
	}
	if target, err := w.Readlink(ctx, mustLookup(t, w, "latest").ID); err != nil || target != "notes/memory.md" {
		t.Fatalf("restored link: %q %v", target, err)
	}

	write(t, w, vfs.RootInode, "after-restore", []byte("new work"))
	flush(t, w)
	sameSnapshot(t, "the source after the restore was written", snapshot(t, reopen(t, src, c)), before)
	sameSnapshot(t, "the backup after the restore was written", snapshot(t, reopen(t, bk, c)), before)
	_ = v
}

// A Copy holds only the objects the Head reaches, the source's ciphertext as it was: no
// plaintext byte, no name, no key, and it does not open under another workspace's key.
func TestCopyHoldsNoPlaintextAndNoKey(t *testing.T) {
	be := storetest.NewMem()
	id := newKey(t)
	c := vfs.Hybrid(id)
	if err := vfs.Create(ctx, cfg(be, c, 0)); err != nil {
		t.Fatal(err)
	}
	v, err := vfs.Attach(ctx, cfg(be, c, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	marker := []byte("PRIVATE-CUSTOMER-LEDGER-7f3a")
	big := bytes.Repeat(marker, (2<<20)/len(marker))
	write(t, v, vfs.RootInode, "ledger-secret-name.csv", big)
	write(t, v, vfs.RootInode, "small", marker)
	if err := v.PutExt(ctx, "index", []byte("k"), marker); err != nil {
		t.Fatal(err)
	}
	flush(t, v)

	bk := storetest.NewMem()
	if _, err := vfs.Copy(ctx, cfg(be, c, 0), bk); err != nil {
		t.Fatal(err)
	}
	secrets := [][]byte{marker[:16], []byte("ledger-secret-name"), []byte(id.String()), []byte(id.Recipient().String())}
	dump := bk.Dump()
	for k, b := range dump {
		for _, s := range secrets {
			if bytes.Contains(b, s) || strings.Contains(k, string(s)) {
				t.Fatalf("%s holds %q", k, s[:8])
			}
		}
		if k == "head" {
			continue // sealed to the copy's place
		}
		if !bytes.Equal(be.Dump()[k], b) {
			t.Fatalf("the copy holds %s, and not as the source holds it", k)
		}
	}
	if _, err := vfs.Open(ctx, cfg(bk, vfs.Hybrid(newKey(t)), 0)); err == nil {
		t.Fatal("the copy opened under another workspace's key")
	}
}

// A Copy cut off at any write leaves no Volume at the destination (no Head), and a Copy to it
// again finishes, keeping what is there.
func TestCopyInterruptedAtEveryWrite(t *testing.T) {
	src, c, _, want := copyPopulate(t)
	probe := storetest.NewMem()
	r, err := vfs.Copy(ctx, cfg(src, c, 0), probe)
	if err != nil {
		t.Fatal(err)
	}
	writes := r.Objects + 1 // and the Head
	for n := 1; n <= writes; n++ {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			dst := storetest.NewMem()
			seen := 0
			cut := &storetest.Hook{Backend: dst, Before: func(op, key string) error {
				if op == "put" || op == "putabsent" || op == "putver" {
					if seen++; seen == n {
						return errors.New("the power went")
					}
				}
				return nil
			}}
			if _, err := vfs.Copy(ctx, cfg(src, c, 0), cut); err == nil {
				t.Fatal("a Copy whose write failed succeeded")
			}
			if _, err := vfs.Open(ctx, cfg(dst, c, 0)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("an interrupted Copy left a Volume: %v", err)
			}
			again, err := vfs.Copy(ctx, cfg(src, c, 0), dst)
			if err != nil {
				t.Fatal(err)
			}
			if n > 1 && again.Kept == 0 {
				t.Fatal("the second Copy kept nothing the first had written")
			}
			ro := reopen(t, dst, c)
			for name, data := range want {
				in, err := ro.Resolve(ctx, "/"+name)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				mustEqual(t, name, readAll(t, ro, in.ID), data)
			}
		})
	}
}

// A Copy never replaces a Volume, and never copies to the place it reads.
func TestCopyRefusesAVolume(t *testing.T) {
	src, c, _, _ := copyPopulate(t)
	dst, _, _ := newMem(t)
	before := dst.Dump()
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("a Copy over a Volume: %v", err)
	}
	after := dst.Dump()
	if len(after) != len(before) || !bytes.Equal(after["head"], before["head"]) {
		t.Fatal("a refused Copy wrote to the destination")
	}
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), src); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("a Copy onto its own place: %v", err)
	}
}

// A source with a damaged chunk is refused with ErrCorrupt, the damaged pack is not copied, and
// no Head is written. A destination holding other bytes under an object's name is refused too.
func TestCopyDoesNotCarryDamage(t *testing.T) {
	src, c, _, _ := copyPopulate(t)
	var pack string
	for k := range src.Dump() {
		if strings.HasPrefix(k, "pack/") {
			pack = k
			break
		}
	}
	good := src.Dump()[pack]
	bad := append([]byte(nil), good...)
	bad[len(bad)/2] ^= 1
	if err := src.Put(ctx, pack, bad); err != nil {
		t.Fatal(err)
	}
	dst := storetest.NewMem()
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); !errors.Is(err, vfs.ErrCorrupt) {
		t.Fatalf("a Copy of a damaged source: %v", err)
	}
	if _, ok := dst.Dump()[pack]; ok {
		t.Fatal("the damaged pack was copied")
	}
	if _, ok := dst.Dump()["head"]; ok {
		t.Fatal("a Head names a damaged copy")
	}

	if err := src.Put(ctx, pack, good); err != nil {
		t.Fatal(err)
	}
	if err := dst.Put(ctx, pack, bad); err != nil { // the destination itself holds the damage
		t.Fatal(err)
	}
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); !errors.Is(err, vfs.ErrCorrupt) {
		t.Fatalf("a Copy over other bytes: %v", err)
	}
	if _, ok := dst.Dump()["head"]; ok {
		t.Fatal("a Head names a copy that is not the source")
	}
}

// rot is a store that keeps other bytes than it was given for packs, and says it kept them.
type rot struct{ *storetest.Mem }

func (r rot) PutIfAbsent(c context.Context, key string, data []byte) (backend.Version, error) {
	if strings.HasPrefix(key, "pack/") {
		data = append([]byte(nil), data...)
		data[len(data)-1] ^= 1
	}
	return r.Mem.PutIfAbsent(c, key, data)
}

// What the destination holds is what a restore reads: a copy is read back and verified there
// before a Head names it, so a store that loses bytes silently is caught at backup time.
func TestCopyVerifiesWhatTheDestinationKept(t *testing.T) {
	src, c, _, _ := copyPopulate(t)
	dst := rot{storetest.NewMem()}
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); !errors.Is(err, vfs.ErrCorrupt) {
		t.Fatalf("a Copy to a store that rots its packs: %v", err)
	}
	if _, ok := dst.Dump()["head"]; ok {
		t.Fatal("a Head names a copy the store did not keep")
	}
}

// An extension object that does not open as the Volume's is refused, as a pack or shard is.
func TestCopyRefusesADamagedExtensionObject(t *testing.T) {
	src, c, v, _ := copyPopulate(t)
	key, err := v.ExtKey("index", []byte("embeddings"))
	if err != nil {
		t.Fatal(err)
	}
	b := append([]byte(nil), src.Dump()[key]...)
	b[len(b)/2] ^= 1
	if err := src.Put(ctx, key, b); err != nil {
		t.Fatal(err)
	}
	dst := storetest.NewMem()
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); !errors.Is(err, vfs.ErrCorrupt) {
		t.Fatalf("a Copy of a damaged extension object: %v", err)
	}
	if _, ok := dst.Dump()["head"]; ok {
		t.Fatal("a Head names a copy with a damaged extension object")
	}
}

// A damaged shard is refused and no Head is written. Every shard is damaged, so the ones the
// Head reaches are (the store also holds shards of earlier commits, which a Copy does not read).
func TestCopyRefusesADamagedShard(t *testing.T) {
	src, c, _, _ := copyPopulate(t)
	for k, b := range src.Dump() {
		if strings.HasPrefix(k, "meta/") {
			b = append([]byte(nil), b...)
			b[len(b)/2] ^= 1
			if err := src.Put(ctx, k, b); err != nil {
				t.Fatal(err)
			}
		}
	}
	dst := storetest.NewMem()
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); !errors.Is(err, vfs.ErrCorrupt) {
		t.Fatalf("a Copy of a damaged shard: %v", err)
	}
	if _, ok := dst.Dump()["head"]; ok {
		t.Fatal("a Head names a copy with a damaged shard")
	}
}

// Two Copies race to one place: an old backup, and the workspace as it is now. The one that
// writes its Head first wins, and the other is refused without replacing anything it holds,
// extension objects included.
func TestCopyThatLosesTheRaceReplacesNothing(t *testing.T) {
	src, c, v, _ := copyPopulate(t)
	old := storetest.NewMem()
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), old); err != nil {
		t.Fatal(err)
	}
	if err := v.PutExt(ctx, "index", []byte("embeddings"), []byte("NEW")); err != nil {
		t.Fatal(err)
	}
	write(t, v, vfs.RootInode, "newer", []byte("newer"))
	flush(t, v)

	dst := storetest.NewMem()
	var raced bool
	slow := &storetest.Hook{Backend: dst, Before: func(op, key string) error {
		if !raced && op == "putabsent" {
			raced = true // the live workspace's Copy lands while the backup's is under way
			if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); err != nil {
				t.Errorf("the winning Copy: %v", err)
			}
		}
		return nil
	}}
	if _, err := vfs.Copy(ctx, cfg(old, c, 0), slow); err == nil {
		t.Fatal("the Copy that lost the race succeeded")
	}
	won := dst.Dump()["head"]
	if len(won) == 0 {
		t.Fatal("the winning Copy wrote no Head")
	}
	ro := reopen(t, dst, c)
	if got, err := ro.GetExt(ctx, "index", []byte("embeddings")); err != nil || string(got) != "NEW" {
		t.Fatalf("the losing Copy replaced the winner's extension object: %q %v", got, err)
	}
	mustLookup(t, ro, "newer")
}

// A Copy into the place it reads, or into a place inside it, is refused.
func TestCopyRefusesANestedPlace(t *testing.T) {
	dir := t.TempDir()
	be := reopenBackendTB(t, dir)
	c := vfsAge(t)
	if err := vfs.Create(ctx, cfg(be, c, 0)); err != nil {
		t.Fatal(err)
	}
	for _, in := range []string{filepath.Join(dir, "ext", "bk"), filepath.Join(dir, "backup")} {
		if _, err := vfs.Copy(ctx, cfg(be, c, 0), reopenBackendTB(t, in)); !errors.Is(err, fs.ErrInvalid) {
			t.Fatalf("a Copy into %s: %v", in, err)
		}
	}
	if _, err := vfs.Copy(ctx, cfg(reopenBackendTB(t, filepath.Join(dir, "ext")), c, 0), be); err == nil {
		t.Fatal("a Copy from inside the destination succeeded")
	}
}

// closeCount counts the Closes of a store.
type closeCount struct {
	*storetest.Mem
	n int
}

func (c *closeCount) Close() error { c.n++; return nil }

// The stores are the caller's: Copy closes neither.
func TestCopyClosesNoStore(t *testing.T) {
	mem, c, _, _ := copyPopulate(t)
	src, dst := &closeCount{Mem: mem}, &closeCount{Mem: storetest.NewMem()}
	if _, err := vfs.Copy(ctx, cfg(src, c, 0), dst); err != nil {
		t.Fatal(err)
	}
	if src.n != 0 || dst.n != 0 {
		t.Fatalf("Copy closed the source %d times and the destination %d times", src.n, dst.n)
	}
}
