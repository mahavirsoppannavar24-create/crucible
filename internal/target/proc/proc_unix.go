//go:build unix

package proc

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// Signal is a signal deliverable to a process group.
type Signal int

const (
	// SigTerm requests a graceful stop.
	SigTerm Signal = Signal(syscall.SIGTERM)
	// SigKill cannot be caught.
	SigKill Signal = Signal(syscall.SIGKILL)
)

func setProcessGroup(cmd *exec.Cmd) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return nil
}

// signalGroup signals every process of group pgid. A group that no longer
// exists is not an error: the goal state (nothing left running) holds.
func signalGroup(pgid int, sig Signal) error {
	if pgid <= 1 {
		return errors.New("proc: refusing to signal an invalid process group")
	}
	err := syscall.Kill(-pgid, syscall.Signal(sig))
	if err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

func groupAlive(pgid int) bool {
	if pgid <= 1 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	// EPERM means a member exists that we may not signal; it is alive.
	return err == nil || errors.Is(err, syscall.EPERM)
}

func exitOf(st *os.ProcessState) Exit {
	if ws, ok := st.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		sig := ws.Signal()
		return Exit{Code: -1, Signaled: true, Signal: sig.String(), SignalNum: int(sig)}
	}
	return Exit{Code: st.ExitCode()}
}
