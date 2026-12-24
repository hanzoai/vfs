//go:build !fuse

// Package mount serves a *vfs.Volume to the kernel over FUSE. Without the `fuse`
// build tag this is a stub: Mount returns an error pointing at `make build-fuse`.
package mount

import (
	"context"
	"fmt"

	"hanzo.ai/vfs"
)

// FUSESupported reports whether this binary was built with kernel FUSE mount support.
func FUSESupported() bool { return false }

// Mount returns a build-tag error. Build with `-tags fuse` to enable.
func Mount(ctx context.Context, vol *vfs.Volume, mountpoint string) error {
	return MountWithOptions(ctx, vol, mountpoint, Options{})
}

// MountWithOptions validates opts and returns a build-tag error. Build with
// `-tags fuse` to enable kernel FUSE mounts.
func MountWithOptions(_ context.Context, _ *vfs.Volume, _ string, opts Options) error {
	if _, err := opts.resolve(); err != nil {
		return err
	}
	return fmt.Errorf("mount: this binary was built without FUSE support — use `make build-fuse` or `go build -tags fuse`")
}

// MountWithRecovery returns a build-tag error. Build with `-tags fuse` to enable.
func MountWithRecovery(_ context.Context, _ *vfs.Volume, _ string, _ *RecoveryController) error {
	return fmt.Errorf("mount: this binary was built without FUSE support — use `make build-fuse` or `go build -tags fuse`")
}
