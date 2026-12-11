package journal

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Journal file format (journal.jsonl): one JSON object per line,
//
//	{"h":"<hex sha256>","e":{...event...}}
//
// where h = SHA-256( prev || e ), prev is the 32-byte hash of the previous
// line (32 zero bytes for the first line) and e is the exact byte sequence
// of the "e" value as stored. Hashing the stored bytes rather than a
// re-encoding makes verification independent of JSON library behaviour, so
// a journal can be verified by any language. The hash of the last line is
// the journal head; it identifies the complete trial history.

// ZeroHash is the predecessor of the first event.
var ZeroHash [32]byte

type line struct {
	H string          `json:"h"`
	E json.RawMessage `json:"e"`
}

// Writer appends events to an io.Writer in journal format. It is not safe
// for concurrent use; Recorder serializes access.
type Writer struct {
	w    *bufio.Writer
	prev [32]byte
	n    uint64
}

// NewWriter returns a Writer starting a new chain.
func NewWriter(w io.Writer) *Writer {
	return &Writer{w: bufio.NewWriterSize(w, 64<<10)}
}

// Append encodes and writes e, returning its chain hash.
func (w *Writer) Append(e *Event) ([32]byte, error) {
	if !e.Check() {
		return [32]byte{}, fmt.Errorf("journal: event seq %d kind %q has an inconsistent payload", e.Seq, e.Kind)
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return [32]byte{}, fmt.Errorf("journal: encode event %d: %w", e.Seq, err)
	}
	h := chain(w.prev, raw)
	out, err := json.Marshal(line{H: hex.EncodeToString(h[:]), E: raw})
	if err != nil {
		return [32]byte{}, err
	}
	out = append(out, '\n')
	if _, err := w.w.Write(out); err != nil {
		return [32]byte{}, fmt.Errorf("journal: write: %w", err)
	}
	w.prev = h
	w.n++
	return h, nil
}

// Flush flushes buffered lines to the underlying writer.
func (w *Writer) Flush() error { return w.w.Flush() }

// Head returns the hash of the last appended event.
func (w *Writer) Head() [32]byte { return w.prev }

// Len returns the number of events written.
func (w *Writer) Len() uint64 { return w.n }

func chain(prev [32]byte, raw []byte) [32]byte {
	h := sha256.New()
	h.Write(prev[:])
	h.Write(raw)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// HeadString renders a head hash as "sha256:<hex>".
func HeadString(h [32]byte) string { return "sha256:" + hex.EncodeToString(h[:]) }

// ErrCorrupt is returned (wrapped) when a journal fails verification.
var ErrCorrupt = errors.New("journal: corrupt")

// ReadAll decodes and verifies a complete journal. It checks the hash
// chain, that sequence numbers are 1..n without gaps, and that every event's
// payload matches its kind. It returns the events and the head hash.
func ReadAll(r io.Reader) ([]Event, [32]byte, error) {
	var (
		events []Event
		prev   [32]byte
	)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
	n := 0
	for sc.Scan() {
		n++
		b := sc.Bytes()
		if len(bytes.TrimSpace(b)) == 0 {
			continue
		}
		var l line
		if err := json.Unmarshal(b, &l); err != nil {
			return nil, prev, fmt.Errorf("%w: line %d: %v", ErrCorrupt, n, err)
		}
		want := chain(prev, l.E)
		if l.H != hex.EncodeToString(want[:]) {
			return nil, prev, fmt.Errorf("%w: line %d: hash mismatch (history altered or truncated mid-line)", ErrCorrupt, n)
		}
		var e Event
		if err := json.Unmarshal(l.E, &e); err != nil {
			return nil, prev, fmt.Errorf("%w: line %d: %v", ErrCorrupt, n, err)
		}
		if e.Seq != uint64(len(events)+1) {
			return nil, prev, fmt.Errorf("%w: line %d: sequence %d, want %d", ErrCorrupt, n, e.Seq, len(events)+1)
		}
		if !e.Check() {
			return nil, prev, fmt.Errorf("%w: line %d: payload does not match kind %q", ErrCorrupt, n, e.Kind)
		}
		events = append(events, e)
		prev = want
	}
	if err := sc.Err(); err != nil {
		return nil, prev, fmt.Errorf("journal: read: %w", err)
	}
	return events, prev, nil
}
