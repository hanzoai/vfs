package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/hanzoai/vfs/pkg/backend"
)

// Copy makes a whole, independent Volume at dst from the Head committed at src.Backend. It is
// the one way to back a Volume up and to restore it: a backup is a Copy to another place, a
// restore is a Copy of the backup to the place the Volume is to live at, and either is then
// opened, or attached, like any Volume.
//
// The copy is the state of one Head. Copy opens src read-only (it claims nothing, so a writer
// attached there goes on writing, and what it commits after the Head Copy read is not in the
// copy) and walks that Head with Verify: every shard is checked against its name and its seal,
// every chunk the tree names against its seal and its id, and an object is written to dst
// only after it held. Only the objects the Head reaches are copied, byte for byte, as the
// ciphertext they are: Copy never sees a plaintext byte outside the Cipher and never writes a
// key, so a copy holds nothing a holder of the store can read. Extension objects (ext/, kept
// beside the tree and outside the Head) are copied as they are when Copy lists them, each
// after it opened as this Volume's, under its name and key; one the destination holds with
// other bytes is refused, as a shard or pack is.
//
// The Head is written last, after the copy was read back from dst and verified there like the
// source, sealed to dst's place and created at Round 0 only if dst holds no Volume. So:
//
//   - a Copy that is interrupted (a crash, a cancelled context, a store that failed) leaves
//     no Head at dst, which is then no Volume: Open says fs.ErrNotExist, and a Copy to it
//     again carries on, keeping what is already there and byte-identical;
//   - a Copy never replaces a Volume: dst with a Head is refused with fs.ErrExist, before
//     anything is written and again, atomically, at the end;
//   - a source with damage is refused with ErrCorrupt, and the damage is not copied.
//
// The copy has the Volume's id, so it opens only under the Cipher of the source (keys are
// the caller's: see Provider), and its journals on a node are its own, apart from those of
// the source (journalPlaces). dst must be another place than src, and neither may hold the
// other.
func Copy(ctx context.Context, src Config, dst backend.Backend) (*CopyReport, error) {
	if dst == nil {
		return nil, fmt.Errorf("%w: Copy needs a destination", fs.ErrInvalid)
	}
	src.Round = 0 // read-only: Copy claims nothing at the source
	v, err := Open(ctx, src)
	if err != nil {
		return nil, err
	}
	defer v.stop() // the backends are the caller's: Copy closes neither
	here := dst.String()
	if nested(here, v.place) {
		return nil, fmt.Errorf("%w: Copy between %s and %s, one of which holds the other", fs.ErrInvalid, v.place, here)
	}
	if err := noVolumeAt(ctx, dst); err != nil {
		return nil, err
	}

	r := &CopyReport{Seq: v.head.Seq}
	put := func(key string, b []byte) error {
		n, err := keepOnce(ctx, dst, key, b)
		r.Objects++
		r.Bytes += int64(len(b))
		r.Kept += n
		return err
	}
	if r.Source, err = v.verify(ctx, VerifyOptions{}, put); err != nil {
		return r, fmt.Errorf("vfs: copy of %s: %w", v.place, err)
	}
	if err := v.copyExt(ctx, dst, r); err != nil {
		return r, err
	}

	// The copy is read back from dst and verified there, under dst's Volume, before a Head
	// names it: what dst holds is what a restore will read, whatever dst did with the writes.
	dcfg := src
	dcfg.Backend = dst
	if dcfg, err = dcfg.valid(); err != nil {
		return r, err
	}
	w := newVolume(dcfg)
	defer w.stop()
	w.adopt(v.head)
	if err := w.checkTree(ctx, true); err != nil {
		return r, fmt.Errorf("vfs: the copy at %s is not whole: %w", here, err)
	}
	if r.Copy, err = w.verify(ctx, VerifyOptions{}, nil); err != nil {
		return r, fmt.Errorf("vfs: the copy at %s is not whole: %w", here, err)
	}

	sealed, err := seal(w.c, headAAD(here), v.head.marshal())
	if err != nil {
		return r, err
	}
	if err := w.fence.Create(ctx, headKey, sealed); err != nil {
		if errors.Is(err, backend.ErrConflict) {
			return r, fmt.Errorf("vfs: %s already holds a volume: %w", here, fs.ErrExist)
		}
		return r, err
	}
	return r, nil
}

// CopyReport is what Copy read and wrote.
type CopyReport struct {
	Seq     uint64        // the Head that was copied
	Objects int           // objects written or found already whole at the destination
	Kept    int           // of those, objects the destination already held, byte for byte
	Bytes   int64         // bytes of those objects
	Ext     int           // extension objects copied
	Source  *VerifyReport // the source, read once and verified
	Copy    *VerifyReport // the destination, read back and verified before its Head was written
}

// noVolumeAt refuses a destination that holds a Volume.
func noVolumeAt(ctx context.Context, dst backend.Backend) error {
	_, err := dst.Stat(ctx, headKey)
	switch {
	case err == nil:
		return fmt.Errorf("vfs: %s already holds a volume: %w", dst, fs.ErrExist)
	case errors.Is(err, backend.ErrNotFound):
		return nil
	default:
		return err
	}
}

// keepOnce writes an immutable object (a shard or a pack, named for good when it was made)
// unless dst holds it, and refuses a dst that holds other bytes under its name. It returns 1
// when the object was already there.
func keepOnce(ctx context.Context, dst backend.Backend, key string, b []byte) (int, error) {
	_, err := dst.PutIfAbsent(ctx, key, b)
	if !errors.Is(err, backend.ErrConflict) {
		return 0, err
	}
	have, _, err := dst.Get(ctx, key, int64(len(b)))
	if err == nil && bytes.Equal(have, b) {
		return 1, nil
	}
	if err == nil || errors.Is(err, backend.ErrTooLarge) {
		err = fmt.Errorf("%w: %s holds other bytes at %s", ErrCorrupt, dst, key)
	}
	return 0, err
}

// nested reports whether two places are one, or one is inside the other: a copy into its own
// ext/ space, say, which would then be listed and copied again.
func nested(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// copyExt copies the extension objects as they are now. They are sealed to the Volume, their
// name and their key in the store, not to a place, so each is opened here before it is copied
// and opens at the copy as it did here. They are written as shards and packs are, only where
// dst holds nothing or the same bytes, so a Copy refused at the end replaces nothing.
func (v *Volume) copyExt(ctx context.Context, dst backend.Backend, r *CopyReport) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // ends the listing if a copy fails
	objs, errs := v.be.List(ctx, "ext/")
	for o := range objs {
		b, _, err := v.be.Get(ctx, o.Key, maxExtSealed)
		if errors.Is(err, backend.ErrNotFound) {
			continue // replaced or removed since it was listed
		}
		if err != nil {
			return fmt.Errorf("vfs: copy %s: %w", o.Key, err)
		}
		name, rest, ok := strings.Cut(strings.TrimPrefix(o.Key, "ext/"), "/")
		if !ok || validExtName(name) != nil {
			return fmt.Errorf("%w: %s is not an extension object", ErrCorrupt, o.Key)
		}
		if _, err := unseal(v.c, extAAD(v.id, name, rest), b); err != nil {
			return fmt.Errorf("%w: %s does not open: %v", ErrCorrupt, o.Key, err)
		}
		n, err := keepOnce(ctx, dst, o.Key, b)
		if err != nil {
			return fmt.Errorf("vfs: copy %s: %w", o.Key, err)
		}
		back, _, err := dst.Get(ctx, o.Key, maxExtSealed)
		if err != nil {
			return fmt.Errorf("vfs: read back %s: %w", o.Key, err)
		}
		if !bytes.Equal(back, b) {
			return fmt.Errorf("%w: %s did not keep %s", ErrCorrupt, dst, o.Key)
		}
		r.Ext++
		r.Objects++
		r.Kept += n
		r.Bytes += int64(len(b))
	}
	return <-errs
}
