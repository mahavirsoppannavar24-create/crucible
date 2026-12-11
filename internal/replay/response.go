package replay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
)

type forwarder struct {
	r        *Replayer
	upstream string
}

// Forward serves the recorded response of the matched exchange.
func (f *forwarder) Forward(ctx context.Context, req *interpose.Request) (*interpose.Response, error) {
	if req.Upstream != f.upstream {
		return nil, errs.Newf(errs.KindInternal, "replay.forward", "request for upstream %q routed to the replay forwarder of %q", req.Upstream, f.upstream)
	}
	rec, err := f.r.match(ctx, req)
	if err != nil {
		return nil, err
	}
	return f.r.respond(ctx, rec)
}

func (r *Replayer) respond(ctx context.Context, rec *recorded) (*interpose.Response, error) {
	resp := rec.resp
	if resp == nil || (!resp.Forwarded && resp.UpstreamError == "") {
		// No upstream response exists in the recording: the exchange was
		// outstanding when the recorded trial ended, or the client left
		// before it was forwarded. Deliver exactly that: nothing. The proxy
		// closes the connection when the request context ends.
		<-ctx.Done()
		return nil, ctx.Err()
	}
	original := r.pacing == core.PacingOriginal
	if original && resp.UpstreamLatency > 0 {
		if err := sleep(ctx, time.Duration(resp.UpstreamLatency)); err != nil {
			return nil, err
		}
	}
	if resp.UpstreamError != "" {
		return nil, &TransportError{Class: resp.UpstreamError, Sent: resp.Forwarded}
	}

	r.mu.Lock()
	aliases := r.aliases
	header := resp.UpstreamHeader.Clone()
	if header == nil {
		header = http.Header{}
	}
	offsets := make([]int64, len(resp.Chunks))
	for i, c := range resp.Chunks {
		offsets[i] = c.Offset
	}
	for k, vs := range header {
		for i, v := range vs {
			vs[i] = aliases.substitute(v)
		}
		header[k] = vs
	}
	// substituteBody returns a fresh slice, so the recorded body is never
	// shared with the client.
	body, offsets := aliases.substituteBody(rec.respBody, offsets)
	r.mu.Unlock()

	if header.Get("Content-Length") != "" {
		// Substitution may change the length, and a body recorded only up to
		// the capture limit is shorter than the original Content-Length.
		header.Set("Content-Length", strconv.Itoa(len(body)))
	}
	out := &interpose.Response{Status: resp.UpstreamStatus, Header: header, Replayed: true}
	if original && len(resp.Chunks) > 0 {
		out.Body = newPacedBody(ctx, body, offsets, resp.Chunks)
	} else {
		out.Body = io.NopCloser(bytes.NewReader(body))
	}
	return out, nil
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pacedBody re-emits a streamed body with its recorded timing: segment i
// (from chunk offset i to offset i+1) becomes readable at the recorded At of
// chunk i, measured from when the response headers were returned. A Read
// returns at most one segment, so the proxy flushes each recorded chunk as
// its own write.
type pacedBody struct {
	ctx     context.Context
	start   time.Time
	segs    [][]byte
	ats     []time.Duration
	next    int
	cur     []byte
	closed  chan struct{}
	closeMu sync.Once
}

func newPacedBody(ctx context.Context, body []byte, offsets []int64, chunks []journal.Chunk) *pacedBody {
	p := &pacedBody{ctx: ctx, start: time.Now(), closed: make(chan struct{})}
	n := int64(len(body))
	// Bytes before the first recorded chunk (if any) are emitted at once.
	if len(offsets) > 0 && offsets[0] > 0 {
		p.segs = append(p.segs, body[:min(offsets[0], n)])
		p.ats = append(p.ats, 0)
	}
	for i := range offsets {
		start := min(offsets[i], n)
		end := n
		if i+1 < len(offsets) {
			end = min(offsets[i+1], n)
		}
		if start >= n && i > 0 {
			// Chunks beyond the captured prefix (capture limit) carry no
			// recorded bytes.
			break
		}
		p.segs = append(p.segs, body[start:max(start, end)])
		p.ats = append(p.ats, time.Duration(chunks[i].At))
	}
	return p
}

func (p *pacedBody) Read(b []byte) (int, error) {
	for len(p.cur) == 0 {
		if p.next >= len(p.segs) {
			return 0, io.EOF
		}
		if d := time.Until(p.start.Add(p.ats[p.next])); d > 0 {
			t := time.NewTimer(d)
			select {
			case <-t.C:
			case <-p.closed:
				t.Stop()
				return 0, errors.New("replay: read on closed body")
			case <-p.ctx.Done():
				t.Stop()
				return 0, p.ctx.Err()
			}
		}
		p.cur = p.segs[p.next]
		p.next++
	}
	n := copy(b, p.cur)
	p.cur = p.cur[n:]
	return n, nil
}

func (p *pacedBody) Close() error {
	p.closeMu.Do(func() { close(p.closed) })
	return nil
}

// TransportError reproduces an upstream transport failure recorded in the
// journal. Its chain contains the standard error a live transport would have
// produced for the class (syscall.ECONNREFUSED, syscall.ECONNRESET,
// os.ErrDeadlineExceeded, context.Canceled, *net.DNSError), so a classifier
// written for live errors assigns the same class; TransportErrorClass returns
// the recorded class directly.
type TransportError struct {
	Class string
	// Sent is the recorded forwarded flag: the request had reached the
	// upstream before the error, so the replayed exchange is journaled as
	// forwarded too (interpose.SentError).
	Sent bool
}

// RequestSent implements interpose.SentError.
func (e *TransportError) RequestSent() bool { return e.Sent }

var _ interpose.SentError = (*TransportError)(nil)

func (e *TransportError) Error() string {
	return "replay: recorded upstream transport error (" + e.Class + ")"
}

// TransportErrorClass returns the recorded interpose.ErrClass* value.
func (e *TransportError) TransportErrorClass() string { return e.Class }

var _ interpose.ClassifiedError = (*TransportError)(nil)

// Unwrap returns the canonical cause for the class.
func (e *TransportError) Unwrap() error {
	switch e.Class {
	case interpose.ErrClassTimeout:
		return os.ErrDeadlineExceeded
	case interpose.ErrClassRefused:
		return syscall.ECONNREFUSED
	case interpose.ErrClassReset:
		return syscall.ECONNRESET
	case interpose.ErrClassCanceled:
		return context.Canceled
	case interpose.ErrClassDNS:
		return &net.DNSError{Err: "recorded lookup failure", Name: "upstream", IsNotFound: true}
	}
	return nil
}
