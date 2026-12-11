package target

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// tailer follows a claims file (JSON Lines, append only) and feeds each
// complete line to a claimPump. It polls rather than using file system
// notifications, so a claim is delivered up to one poll interval after the
// agent wrote it; the position of a claim relative to proxied exchanges in
// the journal is therefore accurate to that interval.
//
// Lines are only consumed once their terminating newline has been read: a
// writer that emits a claim in several write calls is never seen half-way.
// After the agent is gone, stop reads once more and treats unterminated
// trailing bytes as a final line, since nobody can complete them anymore.
type tailer struct {
	path string
	pump *claimPump

	quit chan struct{}
	done chan struct{}
	once sync.Once

	f       *os.File
	off     int64
	pending []byte
	broken  bool // a violation stopped the tailing
}

func newTailer(path string, pump *claimPump) *tailer {
	return &tailer{path: path, pump: pump, quit: make(chan struct{}), done: make(chan struct{})}
}

func (t *tailer) run() {
	defer close(t.done)
	defer func() {
		if t.f != nil {
			_ = t.f.Close()
		}
	}()
	tick := time.NewTicker(claimPoll)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			t.poll(false)
		case <-t.quit:
			t.poll(true)
			return
		case <-t.pump.fatal:
			return
		}
	}
}

// stop performs the final read and waits for the tailer to finish.
func (t *tailer) stop() {
	t.once.Do(func() { close(t.quit) })
	<-t.done
}

func (t *tailer) poll(final bool) {
	if t.broken {
		return
	}
	if t.f == nil {
		f, err := os.Open(t.path)
		if err != nil {
			if final && !errors.Is(err, os.ErrNotExist) {
				t.fail("cannot open the claims file: " + err.Error())
			}
			return
		}
		t.f = f
	}
	st, err := t.f.Stat()
	if err != nil {
		t.fail("cannot stat the claims file: " + err.Error())
		return
	}
	if st.Size() < t.off {
		t.fail("the claims file was truncated; CRUCIBLE_CLAIMS_FILE is append-only")
		return
	}
	if cur, err := os.Stat(t.path); err != nil || !os.SameFile(st, cur) {
		t.fail("the claims file was replaced or removed; CRUCIBLE_CLAIMS_FILE must be appended to in place")
		return
	}
	buf := make([]byte, 64<<10)
	for {
		n, err := t.f.Read(buf)
		if n > 0 {
			t.off += int64(n)
			if t.off > maxClaimsBytes {
				t.fail(fmt.Sprintf("the claims file exceeds %d MiB", maxClaimsBytes>>20))
				return
			}
			t.pending = append(t.pending, buf[:n]...)
			t.drain()
			if t.broken {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				t.fail("cannot read the claims file: " + err.Error())
			}
			break
		}
		if n == 0 {
			break
		}
	}
	if final && len(bytes.TrimSpace(t.pending)) > 0 {
		t.pump.feed(t.pending)
		t.pending = nil
	}
}

// drain feeds every complete line in pending.
func (t *tailer) drain() {
	for {
		i := bytes.IndexByte(t.pending, '\n')
		if i < 0 {
			break
		}
		line := t.pending[:i]
		t.pending = t.pending[i+1:]
		t.pump.feed(bytes.TrimSuffix(line, []byte("\r")))
	}
	if len(t.pending) > maxClaimLine {
		t.fail(fmt.Sprintf("a claim line exceeds %d MiB", maxClaimLine>>20))
		return
	}
	// Release the consumed prefix of the backing array.
	if len(t.pending) == 0 {
		t.pending = nil
	}
}

func (t *tailer) fail(msg string) {
	t.broken = true
	t.pump.reject(msg)
}
