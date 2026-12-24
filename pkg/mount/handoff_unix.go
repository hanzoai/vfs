//go:build linux || darwin

package mount

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"syscall"
	"time"
)

// HandoffMeta accompanies a file descriptor transferred from Supervisor to a
// FUSE daemon worker over a Unix domain socket via SCM_RIGHTS.
type HandoffMeta struct {
	Generation uint64        `json:"generation"`
	Mountpoint string        `json:"mountpoint"`
	StateDir   string        `json:"state_dir"`
	Scope      RecoveryScope `json:"scope"`
}

// SendFD transmits fd and metadata over a connected Unix domain socket using
// POSIX SCM_RIGHTS ancillary data so a newly spawned worker can take over a
// live kernel /dev/fuse (or transport) file descriptor without unmounting.
func SendFD(conn *net.UnixConn, fd int, meta HandoffMeta) error {
	if conn == nil {
		return errors.New("mount: nil unix connection")
	}
	if fd < 0 {
		return fmt.Errorf("mount: invalid fd %d", fd)
	}
	payload, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("mount: marshal handoff meta: %w", err)
	}
	rights := syscall.UnixRights(fd)
	n, oobn, err := conn.WriteMsgUnix(payload, rights, nil)
	if err != nil {
		return fmt.Errorf("mount: sendmsg SCM_RIGHTS: %w", err)
	}
	if n != len(payload) || oobn != len(rights) {
		return fmt.Errorf("mount: short SCM_RIGHTS send (data=%d/%d oob=%d/%d)", n, len(payload), oobn, len(rights))
	}
	return nil
}

// RecvFD receives a file descriptor and HandoffMeta sent by SendFD.
func RecvFD(conn *net.UnixConn) (int, HandoffMeta, error) {
	if conn == nil {
		return -1, HandoffMeta{}, errors.New("mount: nil unix connection")
	}
	buf := make([]byte, 4096)
	oob := make([]byte, syscall.CmsgSpace(4))
	n, oobn, _, _, err := conn.ReadMsgUnix(buf, oob)
	if err != nil {
		return -1, HandoffMeta{}, fmt.Errorf("mount: recvmsg SCM_RIGHTS: %w", err)
	}
	var meta HandoffMeta
	if err := json.Unmarshal(buf[:n], &meta); err != nil {
		return -1, HandoffMeta{}, fmt.Errorf("mount: unmarshal handoff meta: %w", err)
	}
	msgs, err := syscall.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return -1, HandoffMeta{}, fmt.Errorf("mount: parse cmsg: %w", err)
	}
	for _, m := range msgs {
		fds, err := syscall.ParseUnixRights(&m)
		if err != nil {
			continue
		}
		if len(fds) > 0 {
			return fds[0], meta, nil
		}
	}
	return -1, HandoffMeta{}, errors.New("mount: no file descriptor in SCM_RIGHTS payload")
}

// Supervisor owns the primary FUSE/transport FD across worker daemon crashes.
// Because the Supervisor retains the original FD open, killing a worker with
// SIGKILL does not close the kernel's /dev/fuse session; the Supervisor bumps
// the generation epoch (fencing the dead/stale worker) and hands a dup'd FD to
// the replacement worker via SCM_RIGHTS.
type Supervisor struct {
	mu          sync.Mutex
	primaryFD   int
	mountpoint  string
	rc          *RecoveryController
	restarts    int
	lastRecover time.Duration
	closed      bool
}

// NewSupervisor wraps primaryFD and rc so worker restarts can inherit dup'd FDs.
func NewSupervisor(primaryFD int, mountpoint string, rc *RecoveryController) (*Supervisor, error) {
	if primaryFD < 0 {
		return nil, fmt.Errorf("mount: invalid primary fd %d", primaryFD)
	}
	if rc == nil {
		return nil, errors.New("mount: recovery controller required")
	}
	return &Supervisor{
		primaryFD:  primaryFD,
		mountpoint: mountpoint,
		rc:         rc,
	}, nil
}

// HandoffNextGeneration bumps the persisted generation epoch (fencing all
// earlier workers), duplicates primaryFD, and transmits the dup'd FD and
// HandoffMeta over conn. The caller owns closing conn.
func (s *Supervisor) HandoffNextGeneration(conn *net.UnixConn) (HandoffMeta, error) {
	start := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return HandoffMeta{}, errors.New("mount: supervisor closed")
	}
	gen, err := s.rc.AdvanceGeneration()
	if err != nil {
		return HandoffMeta{}, err
	}
	dupFD, err := syscall.Dup(s.primaryFD)
	if err != nil {
		return HandoffMeta{}, fmt.Errorf("mount: dup primary fd: %w", err)
	}
	defer func() { _ = syscall.Close(dupFD) }()

	meta := HandoffMeta{
		Generation: gen,
		Mountpoint: s.mountpoint,
		StateDir:   s.rc.store.Dir(),
		Scope:      s.rc.store.Scope(),
	}
	if err := SendFD(conn, dupFD, meta); err != nil {
		return HandoffMeta{}, err
	}
	if gen > 1 {
		s.restarts++
	}
	s.lastRecover = time.Since(start)
	return meta, nil
}

// Restarts returns the number of crash-recovery handoffs performed (gen > 1).
func (s *Supervisor) Restarts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restarts
}

// LastHandoffDuration returns the duration of the most recent generation handoff.
func (s *Supervisor) LastHandoffDuration() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRecover
}

// Close releases the supervisor's primary FD.
func (s *Supervisor) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return syscall.Close(s.primaryFD)
}
