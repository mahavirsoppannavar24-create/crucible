// Package proc supervises child processes for the subprocess target and the
// plugin host: environment construction from an explicit allow-list, own
// process groups, signal escalation, and bounded output capture.
//
// The invariant the callers rely on is that no process started through this
// package outlives its supervisor's interest in it. A child runs in its own
// process group (so that grandchildren share its fate), and Terminate and
// Reap signal the whole group rather than only the leader. A stray agent
// helper that keeps running after its trial would keep calling the systems
// under test and corrupt the verification of the next trial.
package proc

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"
)

// Spec describes a process to start. Path and Args form the argv without a
// shell; Env is the complete child environment (nothing is inherited
// implicitly).
type Spec struct {
	Path string
	Args []string
	Dir  string
	Env  []string
}

// Exit describes how a process ended.
type Exit struct {
	// Code is the exit status; -1 when the process was killed by a signal.
	Code int
	// Signaled is true when a signal terminated the process.
	Signaled bool
	// Signal names the terminating signal ("killed", "segmentation fault").
	Signal    string
	SignalNum int
}

// Success reports a normal exit with status 0.
func (e Exit) Success() bool { return !e.Signaled && e.Code == 0 }

// String renders the exit for messages.
func (e Exit) String() string {
	if e.Signaled {
		return fmt.Sprintf("terminated by signal %d (%s)", e.SignalNum, e.Signal)
	}
	return fmt.Sprintf("exit status %d", e.Code)
}

// Process is a started child process.
type Process struct {
	// Stdin is the write end of the child's standard input.
	Stdin *os.File
	// Stdout and Stderr are the read ends of the child's output pipes.
	Stdout *os.File
	Stderr *os.File

	cmd  *exec.Cmd
	pgid int
	done chan struct{}
	exit Exit
	err  error
	once sync.Once
}

// Start launches the process in a new process group with all three standard
// streams connected to pipes.
func Start(s Spec) (*Process, error) {
	if s.Path == "" {
		return nil, errors.New("proc: empty command")
	}
	cmd := exec.Command(s.Path, s.Args...)
	cmd.Dir = s.Dir
	cmd.Env = s.Env
	if cmd.Env == nil {
		// A nil Env makes os/exec inherit the parent environment. The
		// contract is the opposite: an empty slice means an empty
		// environment.
		cmd.Env = []string{}
	}
	if err := setProcessGroup(cmd); err != nil {
		return nil, err
	}
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("proc: stdin pipe: %w", err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		closeAll(inR, inW)
		return nil, fmt.Errorf("proc: stdout pipe: %w", err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		closeAll(inR, inW, outR, outW)
		return nil, fmt.Errorf("proc: stderr pipe: %w", err)
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = inR, outW, errW
	if err := cmd.Start(); err != nil {
		closeAll(inR, inW, outR, outW, errR, errW)
		return nil, err
	}
	// The child holds its own copies of the child-side descriptors.
	closeAll(inR, outW, errW)
	p := &Process{Stdin: inW, Stdout: outR, Stderr: errR, cmd: cmd, pgid: cmd.Process.Pid, done: make(chan struct{})}
	go func() {
		st, err := cmd.Process.Wait()
		p.err = err
		if st != nil {
			p.exit = exitOf(st)
		}
		close(p.done)
	}()
	return p, nil
}

func closeAll(fs ...*os.File) {
	for _, f := range fs {
		_ = f.Close()
	}
}

// Pid returns the leader's process id (which is also the group id).
func (p *Process) Pid() int { return p.pgid }

// Done is closed when the leader has been reaped.
func (p *Process) Done() <-chan struct{} { return p.done }

// Exit returns how the leader ended. It must only be called after Done.
func (p *Process) Exit() (Exit, error) {
	<-p.done
	return p.exit, p.err
}

// Signal sends sig to the whole process group.
func (p *Process) Signal(sig Signal) error { return signalGroup(p.pgid, sig) }

// GroupAlive reports whether any process of the group still exists
// (including zombies that were not yet reaped by their parent).
func (p *Process) GroupAlive() bool { return groupAlive(p.pgid) }

// Terminate asks the group to stop with SIGTERM, waits up to grace for the
// leader to exit and the group to empty, then sends SIGKILL to whatever is
// left. It returns after the leader has been reaped.
func (p *Process) Terminate(grace time.Duration) {
	_ = p.Signal(SigTerm)
	deadline := time.NewTimer(grace)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if p.exited() && !p.GroupAlive() {
				return
			}
		case <-deadline.C:
			p.Kill()
			return
		}
	}
}

func (p *Process) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// Kill sends SIGKILL to the group and waits for the leader to be reaped.
func (p *Process) Kill() {
	_ = p.Signal(SigKill)
	<-p.done
}

// Reap kills any members of the group that outlived the leader and closes
// the parent's ends of the pipes. It is safe to call more than once. Callers
// that read the pipes should let their readers finish (they see EOF once the
// group is gone) before calling Close on the read ends.
func (p *Process) Reap() {
	<-p.done
	_ = p.Signal(SigKill)
	p.CloseStdin()
}

// CloseStdin closes the child's standard input (idempotent).
func (p *Process) CloseStdin() { p.once.Do(func() { _ = p.Stdin.Close() }) }

// Close releases the parent's pipe ends.
func (p *Process) Close() {
	p.CloseStdin()
	_ = p.Stdout.Close()
	_ = p.Stderr.Close()
}

// BuildEnv returns a child environment containing only the inherited
// variables named in inherit (looked up with lookup; absent names stay
// absent) overlaid, in order, with layers. Later layers win. The result is
// sorted so that equal inputs give equal environments.
func BuildEnv(lookup func(string) (string, bool), inherit []string, layers ...map[string]string) ([]string, error) {
	m := map[string]string{}
	for _, name := range inherit {
		if err := validName(name); err != nil {
			return nil, err
		}
		if v, ok := lookup(name); ok {
			m[name] = v
		}
	}
	for _, l := range layers {
		for k, v := range l {
			if err := validName(k); err != nil {
				return nil, err
			}
			if strings.ContainsRune(v, 0) {
				return nil, fmt.Errorf("proc: value of %s contains a NUL byte", k)
			}
			m[k] = v
		}
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k + "=" + m[k]
	}
	return out, nil
}

func validName(n string) error {
	if n == "" || strings.ContainsAny(n, "=\x00") {
		return fmt.Errorf("proc: invalid environment variable name %q", n)
	}
	return nil
}

// Capped is an io.Writer that keeps the first Limit bytes and counts the
// rest. Write never fails, so a copy loop keeps draining the child's pipe
// after the limit: a full pipe would block the child.
type Capped struct {
	Limit int

	mu    sync.Mutex
	buf   []byte
	total int64
}

// Write implements io.Writer.
func (c *Capped) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.total += int64(len(b))
	if room := c.Limit - len(c.buf); room > 0 {
		if len(b) < room {
			room = len(b)
		}
		c.buf = append(c.buf, b[:room]...)
	}
	return len(b), nil
}

// Bytes returns a copy of the captured prefix.
func (c *Capped) Bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.buf...)
}

// Total is the number of bytes written, captured or not.
func (c *Capped) Total() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}

// Truncated reports whether bytes beyond the limit were discarded.
func (c *Capped) Truncated() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total > int64(len(c.buf))
}

// Tail returns the last n captured bytes (the whole capture if shorter).
func (c *Capped) Tail(n int) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.buf
	if len(b) > n {
		b = b[len(b)-n:]
	}
	return append([]byte(nil), b...)
}

var _ io.Writer = (*Capped)(nil)
