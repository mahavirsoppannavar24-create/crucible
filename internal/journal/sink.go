package journal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/state"
)

// Sink accepts events for one trial. Implementations assign Seq, At and
// Wall, and are safe for concurrent use: the proxy, the scheduler, target
// adapters and the runner append concurrently, and the order in which
// Append calls are serialized is the trial's total order.
type Sink interface {
	// Append records e and returns the stored event (with Seq, At, Wall).
	// The caller must not modify e after the call.
	Append(ctx context.Context, e Event) (Event, error)
}

// Clock abstracts time for the recorder.
type Clock interface {
	Now() time.Time
}

// SystemClock uses time.Now, whose monotonic reading makes At immune to
// wall-clock steps.
type SystemClock struct{}

// Now implements Clock.
func (SystemClock) Now() time.Time { return time.Now() }

// Recorder is the standard Sink: it writes each event through a Writer as it
// is appended (so a crash leaves a verifiable prefix) and keeps the events in
// memory for evaluation at the end of the trial.
type Recorder struct {
	mu     sync.Mutex
	w      *Writer
	clock  Clock
	start  time.Time
	events []Event
	closed bool
	err    error
}

// NewRecorder starts a recorder whose At values are relative to start.
func NewRecorder(w *Writer, clock Clock, start time.Time) *Recorder {
	if clock == nil {
		clock = SystemClock{}
	}
	return &Recorder{w: w, clock: clock, start: start}
}

// ErrClosed is returned by Append after Close.
var ErrClosed = errors.New("journal: recorder closed")

// Append implements Sink.
func (r *Recorder) Append(_ context.Context, e Event) (Event, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return Event{}, ErrClosed
	}
	if r.err != nil {
		return Event{}, r.err
	}
	now := r.clock.Now()
	e.Seq = uint64(len(r.events) + 1)
	e.At = int64(now.Sub(r.start))
	e.Wall = now.UTC()
	_, err := r.w.Append(&e)
	if err == nil {
		// Flush per event: a crashed trial leaves a verifiable prefix.
		err = r.w.Flush()
	}
	if err != nil {
		// A journal that cannot be written makes the trial unverifiable;
		// latch the error so every later append fails too.
		r.err = err
		return Event{}, err
	}
	r.events = append(r.events, e)
	return e, nil
}

// Events returns a copy of the events appended so far.
func (r *Recorder) Events() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.events...)
}

// Close flushes the writer and rejects further appends. It returns the head.
func (r *Recorder) Close() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return HeadString(r.w.Head()), r.err
	}
	r.closed = true
	if err := r.w.Flush(); err != nil && r.err == nil {
		r.err = fmt.Errorf("journal: flush: %w", err)
	}
	return HeadString(r.w.Head()), r.err
}

// BlobReader reads content-addressed blobs.
type BlobReader interface {
	// Get returns the blob with the given digest ("sha256:<hex>"), or an
	// error wrapping fs.ErrNotExist.
	Get(ctx context.Context, digest string) ([]byte, error)
}

// BlobStore stores content-addressed blobs. Put is idempotent: storing the
// same bytes twice yields the same digest and no error.
type BlobStore interface {
	BlobReader
	Put(ctx context.Context, data []byte) (string, error)
	Has(ctx context.Context, digest string) (bool, error)
}

// Digest returns the "sha256:<hex>" digest of data.
func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ParseDigest validates a digest and returns its hex part.
func ParseDigest(d string) (string, error) {
	hexPart, ok := strings.CutPrefix(d, "sha256:")
	if !ok || len(hexPart) != 64 {
		return "", fmt.Errorf("journal: %q is not a sha256 digest", d)
	}
	if _, err := hex.DecodeString(hexPart); err != nil {
		return "", fmt.Errorf("journal: %q is not a sha256 digest", d)
	}
	return hexPart, nil
}

// FileBlobs stores blobs under dir/sha256/<aa>/<rest>. Writes are atomic
// (temp file + rename) so a concurrent reader never sees a partial blob.
type FileBlobs struct {
	Dir string
}

func (f FileBlobs) path(d string) (string, error) {
	h, err := ParseDigest(d)
	if err != nil {
		return "", err
	}
	return filepath.Join(f.Dir, "sha256", h[:2], h[2:]), nil
}

// Put implements BlobStore.
func (f FileBlobs) Put(_ context.Context, data []byte) (string, error) {
	d := Digest(data)
	p, _ := f.path(d)
	if _, err := os.Stat(p); err == nil {
		return d, nil
	}
	// Owner-only, like the run directory the blobs usually live in: blobs
	// are captured bodies and snapshots. CreateTemp below creates 0600 files.
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return "", fmt.Errorf("journal: blob dir: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if err != nil {
		return "", fmt.Errorf("journal: blob temp: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return "", fmt.Errorf("journal: blob write: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return "", fmt.Errorf("journal: blob close: %w", err)
	}
	if err := os.Rename(tmp.Name(), p); err != nil {
		os.Remove(tmp.Name())
		return "", fmt.Errorf("journal: blob rename: %w", err)
	}
	return d, nil
}

// Get implements BlobReader. The content is verified against its digest.
func (f FileBlobs) Get(_ context.Context, d string) ([]byte, error) {
	p, err := f.path(d)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("journal: blob %s: %w", d, fs.ErrNotExist)
		}
		return nil, fmt.Errorf("journal: blob %s: %w", d, err)
	}
	if Digest(b) != d {
		return nil, fmt.Errorf("%w: blob %s content does not match its digest", ErrCorrupt, d)
	}
	return b, nil
}

// Has implements BlobStore.
func (f FileBlobs) Has(_ context.Context, d string) (bool, error) {
	p, err := f.path(d)
	if err != nil {
		return false, err
	}
	_, err = os.Stat(p)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// Redactor removes secrets and configured sensitive data before anything is
// journaled or written to a report. Implementations must be deterministic
// within a run (the same input yields the same output) so that redacted
// values remain comparable, and must never return their input slices or maps
// (callers keep using the originals for forwarding).
type Redactor interface {
	// Header returns a redacted copy of h.
	Header(h http.Header) http.Header
	// Body returns a redacted copy of a body and whether anything changed.
	// contentType selects structural (JSON key) redaction; pattern
	// redaction applies to every textual body.
	Body(contentType string, b []byte) ([]byte, bool)
	// Text redacts free text (process output, error messages).
	Text(s string) string
	// Rows returns redacted copies of probe rows.
	Rows(rows []state.Row) []state.Row
}

// RedactQuery redacts a raw URL query string. Query strings have form
// syntax, so they are redacted as a form body first (key rules such as
// api_key=..., percent-encoded secrets) and then as text. Recording and
// replay must both use it: a live query compared with a recording redacted
// differently would diverge.
func RedactQuery(r Redactor, q string) string {
	if q == "" || r == nil {
		return q
	}
	out, _ := r.Body("application/x-www-form-urlencoded", []byte(q))
	return r.Text(string(out))
}
