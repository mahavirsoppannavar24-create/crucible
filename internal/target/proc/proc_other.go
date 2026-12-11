//go:build !unix

package proc

import (
	"errors"
	"os"
	"os/exec"
)

// Signal is a signal deliverable to a process group.
type Signal int

const (
	SigTerm Signal = 15
	SigKill Signal = 9
)

// Process groups are a POSIX facility; subprocess targets and plugins are
// supported on Unix-like systems only.
var errUnsupported = errors.New("proc: subprocess targets and plugins require a Unix-like operating system")

func setProcessGroup(*exec.Cmd) error { return errUnsupported }
func signalGroup(int, Signal) error   { return errUnsupported }
func groupAlive(int) bool             { return false }
func exitOf(st *os.ProcessState) Exit { return Exit{Code: st.ExitCode()} }
