//go:build !fuse || !linux

package mount

import (
	"context"
	"fmt"

	"hanzo.ai/vfs"
)

// WritebackMount is a stub on non-Linux or non-FUSE builds.
type WritebackMount struct{}

// StartWriteback returns a build-tag/platform error unless built with -tags fuse on Linux.
func StartWriteback(_ context.Context, _ *vfs.Volume, _ string, _ WritebackConfig) (*WritebackMount, error) {
	return nil, fmt.Errorf("mount: StartWriteback requires Linux built with -tags fuse")
}

// MountWriteback returns a build-tag/platform error unless built with -tags fuse on Linux.
func MountWriteback(_ context.Context, _ *vfs.Volume, _ string, _ WritebackConfig) error {
	return fmt.Errorf("mount: MountWriteback requires Linux built with -tags fuse")
}

// Stats returns a zero snapshot on unsupported platforms.
func (*WritebackMount) Stats() WritebackSnapshot { return WritebackSnapshot{} }

// ContractStatus returns a zero status on unsupported platforms.
func (*WritebackMount) ContractStatus() ContractStatus { return ContractStatus{} }

// SyncAndPublish returns an error on unsupported platforms.
func (*WritebackMount) SyncAndPublish(context.Context) error {
	return fmt.Errorf("mount: SyncAndPublish requires Linux built with -tags fuse")
}

// Suspend returns an error on unsupported platforms.
func (*WritebackMount) Suspend(context.Context) error {
	return fmt.Errorf("mount: Suspend requires Linux built with -tags fuse")
}

// PrepareDetach returns an error on unsupported platforms.
func (*WritebackMount) PrepareDetach(context.Context) error {
	return fmt.Errorf("mount: PrepareDetach requires Linux built with -tags fuse")
}

// Stop returns an error on unsupported platforms.
func (*WritebackMount) Stop(context.Context) error {
	return fmt.Errorf("mount: Stop requires Linux built with -tags fuse")
}

// Wait returns an error on unsupported platforms.
func (*WritebackMount) Wait() error {
	return fmt.Errorf("mount: Wait requires Linux built with -tags fuse")
}
