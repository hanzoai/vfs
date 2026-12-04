package vfs_test

import (
	"os"
	"testing"

	"hanzo.ai/vfs/internal/storetest"
)

func TestMain(m *testing.M) {
	code := m.Run()
	storetest.StopReal()
	os.Exit(code)
}
