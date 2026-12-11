package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// abortedTrialEnded is the UpstreamError recorded for exchanges cut short
// by Set.Close.
const abortedTrialEnded = "aborted: trial ended"

// handler serves one listener.
type handler struct {
	s  *Set
	up *upstream
	// session is the listener's session (listener attribution).
	session string
	fixed   bool
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s := h.s
	if !s.enter() {
		s.note("", h.up.name, 0, "proxy.closed", fmt.Sprintf("%s %s arrived after the proxy closed", r.Method, r.URL.Path))
		http.Error(w, "crucible: proxy closed (trial ended)", http.StatusServiceUnavailable)
		return
	}
	x := &exchange{s: s, up: h.up, w: w, r: r, arrived: time.Now()}
	defer func() {
		if !x.handedOff {
			s.leave()
		}
	}()

	rel, ok := relativePath(r.URL.EscapedPath(), h.up.basePath)
	if !ok {
		s.note(h.session, h.up.name, 0, "proxy.outside_base_path",
			// The decoded path, so the note's redaction finds secret literals
			// that the client percent-encoded.
			fmt.Sprintf("%s %s is outside the base path %q of upstream %s; refused with 404", r.Method, r.URL.Path, h.up.basePath, h.up.name))
		http.Error(w, "crucible: path is outside the upstream base path", http.StatusNotFound)
		return
	}
	relURL := &url.URL{RawQuery: r.URL.RawQuery}
	if p, err := url.PathUnescape(rel); err == nil {
		relURL.Path = p
		if relURL.EscapedPath() != rel {
			relURL.RawPath = rel
		}
	} else {
		relURL.Path = rel
	}

	session, attribution := h.attribute(r)

	body, tooLarge, err := readBody(r, s.maxBody)
	if tooLarge {
		s.note(session, h.up.name, 0, "proxy.body_too_large",
			fmt.Sprintf("%s %s: request body exceeds proxy.maxBodyBytes (%d); refused with 413", r.Method, relURL.Path, s.maxBody))
		w.Header().Set("Connection", "close")
		http.Error(w, fmt.Sprintf("crucible: request body exceeds the capture limit of %d bytes", s.maxBody), http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil {
		s.note(session, h.up.name, 0, "proxy.request_aborted",
			fmt.Sprintf("%s %s: client aborted while sending the request body: %v", r.Method, relURL.Path, err))
		return
	}

	header := cloneHeader(r.Header)
	header.Del(interpose.HeaderSession)
	req := &interpose.Request{
		Session:  session,
		Upstream: h.up.name,
		Method:   r.Method,
		URL:      relURL,
		Header:   header,
		Body:     body,
		Arrived:  x.arrived,
	}
	if op := s.ops.Match(h.up.name, r.Method, relURL.Path); op != nil {
		req.Operation = op.Name
	}
	x.req = req
	x.attribution = attribution
	x.journalRequest()
	x.run()
}

// journalRequest is pipeline steps 1 and 2: it assigns the exchange id and
// SessionSeq and appends http.request in one critical section, so journal
// order, id order and per-session order agree even when one session issues
// concurrent requests. Redaction and blob storage happen before the lock.
func (x *exchange) journalRequest() {
	s := x.s
	payload := &journal.HTTPRequest{
		Method: x.req.Method,
		// Paths carry credentials as often as query strings do (bot tokens,
		// webhook secrets, signed URLs). The decoded path is redacted as text,
		// so a secret literal matches whatever escaping the client used;
		// replay redacts the live path the same way before matching
		// (replay.liveView), so recordings still match.
		Path:        s.cfg.Redactor.Text(x.req.URL.Path),
		RawQuery:    redactQuery(s, x.req.URL.RawQuery),
		Header:      s.cfg.Redactor.Header(x.req.Header),
		Body:        s.blob(x.r.Header.Get("Content-Type"), x.req.Body, false),
		Attribution: x.attribution,
		TraceParent: s.cfg.Redactor.Text(x.r.Header.Get("Traceparent")),
		Proto:       x.r.Proto,
	}
	s.arrival.Lock()
	defer s.arrival.Unlock()
	x.req.Exchange, x.req.SessionSeq = s.assign(x.req.Session, x.up.name)
	payload.SessionSeq = x.req.SessionSeq
	s.append(journal.Event{Kind: journal.KindHTTPRequest, Session: x.req.Session, Upstream: x.up.name, Exchange: x.req.Exchange, Request: payload})
}

// attribute determines the session of a request.
func (h *handler) attribute(r *http.Request) (string, string) {
	if h.fixed {
		return h.session, "listener"
	}
	if v := strings.TrimSpace(r.Header.Get(interpose.HeaderSession)); v != "" {
		if h.s.sessions[v] {
			return v, "header"
		}
		h.s.note("", h.up.name, 0, "proxy.unknown_session",
			fmt.Sprintf("%s header names unknown session %q; request is unattributed", interpose.HeaderSession, v))
	}
	if id := parseTraceparent(r.Header.Get("Traceparent")); id != "" {
		if sess, ok := h.s.traceSession(id); ok {
			return sess, "trace"
		}
	}
	return "", "unattributed"
}

// readBody reads the complete request body; tooLarge reports a body above
// limit (nothing is returned then).
func readBody(r *http.Request, limit int64) ([]byte, bool, error) {
	if r.ContentLength > limit {
		return nil, true, nil
	}
	if r.Body == nil || r.Body == http.NoBody {
		return nil, false, nil
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(b)) > limit {
		return nil, true, nil
	}
	if len(b) == 0 {
		return nil, false, nil
	}
	return b, false, nil
}

// exchange is one request in flight through the pipeline.
type exchange struct {
	s           *Set
	up          *upstream
	w           http.ResponseWriter
	r           *http.Request
	req         *interpose.Request
	attribution string
	arrived     time.Time
	action      *model.FaultAction

	// handedOff is set when a background goroutine owns the completion
	// (HTTP/2 aborts that must still drain the upstream).
	handedOff bool

	resp        journal.HTTPResponse
	wroteHeader bool
	clientErr   bool
	finishOnce  sync.Once
}

func (x *exchange) h2() bool { return x.r.ProtoMajor >= 2 }

// run executes pipeline steps 3 through 7.
func (x *exchange) run() {
	s := x.s
	defer func() {
		if p := recover(); p != nil {
			if p == http.ErrAbortHandler { //nolint:errorlint // sentinel identity is the contract
				panic(p)
			}
			x.resp.Delivery = journal.DeliveryProxyError
			x.resp.UpstreamError = interpose.ErrClassOther
			x.finish()
			s.note(x.req.Session, x.up.name, x.req.Exchange, "proxy.internal", fmt.Sprintf("panic while proxying: %v", p))
			panic(http.ErrAbortHandler)
		}
	}()

	ctx, cancel := context.WithCancel(x.r.Context())
	defer cancel()
	stop := context.AfterFunc(s.abortCtx, cancel)
	defer stop()

	// Step 3: scheduling hold.
	held := false
	if sch := s.cfg.Scheduler; sch != nil && sch.Controls(x.req) {
		held = true
		if err := sch.Hold(ctx, x.req); err != nil {
			if s.aborted() {
				x.proxyError(abortedTrialEnded)
			} else {
				x.resp.Delivery = journal.DeliveryClientGone
			}
			x.finish()
			return
		}
	}

	// Step 4: plan exactly once, after the hold.
	if fp := s.cfg.Faults; fp != nil {
		a, err := fp.Plan(ctx, x.req)
		if err != nil {
			s.note(x.req.Session, x.up.name, x.req.Exchange, "proxy.fault_plan", "fault planning: "+err.Error())
		}
		if a != nil {
			x.action = a
			x.resp.Fault, x.resp.FaultType = a.Rule, a.Type
			fa := *a
			s.append(journal.Event{Kind: journal.KindFault, Session: x.req.Session, Upstream: x.up.name, Exchange: x.req.Exchange, Fault: &fa})
		}
	}
	// Requests released together by one decision are planned in its order;
	// this one is done, so the next may proceed.
	if sq, ok := s.cfg.Scheduler.(interpose.PlanSequencer); ok && held {
		sq.Planned(x.req)
	}
	if s.aborted() {
		x.proxyError(abortedTrialEnded)
		x.finish()
		return
	}

	// Steps 5 and 6.
	x.execute()
}

// finish journals http.response and releases the scheduler, exactly once.
func (x *exchange) finish() {
	x.finishOnce.Do(func() {
		if x.resp.Delivery == "" {
			x.resp.Delivery = journal.DeliveryDelivered
		}
		r := x.resp
		x.s.append(journal.Event{Kind: journal.KindHTTPResponse, Session: x.req.Session, Upstream: x.up.name, Exchange: x.req.Exchange, Response: &r})
		if sch := x.s.cfg.Scheduler; sch != nil {
			sch.Done(x.req)
		}
	})
}

func (x *exchange) execute() {
	a := x.action
	if a == nil {
		x.forwardAndDeliver(0, -1)
		return
	}
	switch a.Type {
	case spec.FaultLatency:
		if a.Phase == spec.LatencyPhaseResponse {
			x.forwardAndDeliver(a.Delay, -1)
			return
		}
		// Request-phase latency models a slow path to the upstream: a
		// client that gives up meanwhile does not retract the request, so
		// it is still forwarded (and may commit).
		if !x.sleep(a.Delay, false) {
			x.proxyError(abortedTrialEnded)
			x.finish()
			return
		}
		x.forwardAndDeliver(0, -1)
	case spec.FaultError:
		x.synthesize(a.Status, a.Headers, a.Body)
		x.finish()
	case spec.FaultThrottle:
		h := map[string]string{}
		for k, v := range a.Headers {
			h[k] = v
		}
		h["Retry-After"] = retryAfter(a)
		st := a.Status
		if st == 0 {
			st = http.StatusTooManyRequests
		}
		x.synthesize(st, h, a.Body)
		x.finish()
	case spec.FaultReset:
		x.resp.Delivery = journal.DeliveryReset
		x.abortClient(true, nil)
	case spec.FaultTimeout:
		x.withhold(a.HoldFor)
	case spec.FaultUncertain:
		x.uncertain(a)
	case spec.FaultMalformed, spec.FaultTruncate:
		x.alter(a)
	case spec.FaultStreamCut:
		x.forwardAndDeliver(0, a.Events)
	default:
		x.s.note(x.req.Session, x.up.name, x.req.Exchange, "proxy.unknown_fault", fmt.Sprintf("unknown fault type %q; request forwarded unchanged", a.Type))
		x.forwardAndDeliver(0, -1)
	}
}

// sleep waits d, returning false if the trial ended meanwhile. With
// clientBound it also returns (true) when the client goes away.
func (x *exchange) sleep(d time.Duration, clientBound bool) bool {
	if d <= 0 {
		return !x.s.aborted()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	var gone <-chan struct{}
	if clientBound {
		gone = x.r.Context().Done()
	}
	select {
	case <-t.C:
		return true
	case <-gone:
		return true
	case <-x.s.abortCtx.Done():
		return false
	}
}

// forward calls the forwarder with a context that survives the client
// (bounded by the upstream timeout) and is cancelled only by Close. The
// returned release must be called once the response body is consumed.
func (x *exchange) forward() (*interpose.Response, func(), error) {
	fctx, cancel := context.WithTimeout(context.WithoutCancel(x.r.Context()), x.up.timeout)
	stop := context.AfterFunc(x.s.abortCtx, cancel)
	release := func() { stop(); cancel() }
	fctx = withForwardContext(fctx, x.up.binding.Headers, func(code, msg string) {
		x.s.note(x.req.Session, x.up.name, x.req.Exchange, code, msg)
	})
	start := time.Now()
	resp, err := x.up.binding.Forwarder.Forward(fctx, x.req)
	x.resp.UpstreamLatency = int64(time.Since(start))
	if err != nil {
		release()
		// Forwarded records that the request reached the upstream, not that
		// an answer came back. A request that was sent and then failed (no
		// response headers within the timeout, a reset after the write, an
		// abort by Close) is journaled forwarded with upstreamStatus 0 and an
		// upstreamError: its outcome at the upstream is unknown, and it may
		// have committed. Recording it as not forwarded would assert that it
		// definitely had no effect.
		x.resp.Forwarded = requestSent(err)
		return nil, nil, err
	}
	if resp.Header == nil {
		resp.Header = http.Header{}
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	x.resp.Forwarded = true
	x.resp.UpstreamStatus = resp.Status
	x.resp.UpstreamHeader = x.s.cfg.Redactor.Header(resp.Header)
	x.resp.Replayed = resp.Replayed
	return resp, func() { _ = resp.Body.Close(); release() }, nil
}

// forwardFailed handles a forwarder error: divergence, abort, or transport
// failure (502 proxy_error).
func (x *exchange) forwardFailed(err error) {
	s := x.s
	switch {
	case errs.Is(err, errs.KindDivergence):
		msg := s.cfg.Redactor.Text(err.Error())
		detail := map[string]any{
			"kind": "divergence", "message": msg, "hint": s.cfg.Redactor.Text(errs.HintOf(err)), "exchange": x.req.Exchange,
		}
		var dd interpose.DivergenceDetail
		if errors.As(err, &dd) {
			// Diff values come from the recording and from the live
			// request after this run's redaction; they pass through the
			// redactor once more because the body leaves the journal
			// boundary towards the agent's logs.
			rec := dd.DivergenceRecord()
			diffs := make([]map[string]string, 0, len(rec.Diffs))
			for _, d := range rec.Diffs {
				diffs = append(diffs, map[string]string{
					"field": d.Field, "recorded": s.cfg.Redactor.Text(d.Recorded), "live": s.cfg.Redactor.Text(d.Live),
				})
			}
			detail["divergence"] = string(rec.Kind)
			if rec.RecordedExchange != 0 {
				detail["recordedExchange"] = rec.RecordedExchange
			}
			detail["diffs"] = diffs
		}
		body, _ := json.Marshal(map[string]any{"error": detail})
		x.writeSynthetic(http.StatusBadGateway, map[string]string{
			interpose.HeaderDivergence: strconv.FormatUint(x.req.Exchange, 10),
			"Content-Type":             "application/json",
		}, body)
		if x.resp.Delivery != journal.DeliveryClientGone {
			x.resp.Delivery = journal.DeliveryDivergence
		}
		x.finish()
		if s.cfg.OnDivergence != nil {
			s.cfg.OnDivergence(err)
		}
	case s.aborted():
		x.proxyError(abortedTrialEnded)
		x.finish()
	default:
		x.proxyError(ClassifyError(err))
		x.finish()
		s.note(x.req.Session, x.up.name, x.req.Exchange, "proxy.upstream_error",
			fmt.Sprintf("forwarding to upstream %s failed (%s): %v", x.up.name, ClassifyError(err), err))
	}
}

// proxyError answers 502 (if the client is still there and nothing was
// sent yet) and records delivery proxy_error.
func (x *exchange) proxyError(class string) {
	x.resp.Delivery = journal.DeliveryProxyError
	x.resp.UpstreamError = class
	if x.wroteHeader {
		return
	}
	if x.r.Context().Err() != nil {
		// Nobody is left to receive the 502. Exchanges aborted by Close
		// stay proxy_error whatever the client did.
		if class != abortedTrialEnded {
			x.resp.Delivery = journal.DeliveryClientGone
		}
		return
	}
	msg := "upstream unavailable"
	if class == abortedTrialEnded {
		msg = "trial ended before the upstream answered"
	}
	body, _ := json.Marshal(map[string]any{"error": map[string]any{
		"kind": "proxy_error", "upstream": x.up.name, "class": class, "message": msg,
	}})
	x.writeSynthetic(http.StatusBadGateway, map[string]string{"Content-Type": "application/json"}, body)
	// writeSynthetic records synthesized; the delivery is proxy_error
	// unless the client vanished while it was written.
	if x.resp.Delivery != journal.DeliveryClientGone {
		x.resp.Delivery = journal.DeliveryProxyError
	}
}

// writeSynthetic writes a complete proxy-made response and records it as
// the client body. Delivery becomes synthesized unless the caller
// overrides it.
func (x *exchange) writeSynthetic(status int, headers map[string]string, body []byte) {
	if x.r.Context().Err() != nil {
		x.resp.Delivery = journal.DeliveryClientGone
		return
	}
	h := x.w.Header()
	for k, v := range headers {
		h.Set(k, v)
	}
	if h.Get("Content-Type") == "" && len(body) > 0 {
		t := bytes.TrimSpace(body)
		if len(t) > 0 && (t[0] == '{' || t[0] == '[') && json.Valid(t) {
			h.Set("Content-Type", "application/json")
		} else {
			h.Set("Content-Type", "text/plain; charset=utf-8")
		}
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	h.Set(interpose.HeaderExchange, strconv.FormatUint(x.req.Exchange, 10))
	// The blob is stored before the client sees the response: the
	// http.response event is timed when it is appended, and a client that
	// acts on the response (a Retry-After wait) is measured from that time,
	// so nothing slow may sit between delivery and the append.
	x.resp.ClientBody = x.s.blob(h.Get("Content-Type"), nonNil(body), false)
	x.writeHeader(status)
	if len(body) > 0 {
		x.write(body)
	}
	x.flush()
	x.resp.Delivery = journal.DeliverySynthesized
	if x.clientErr {
		x.resp.Delivery = journal.DeliveryClientGone
	}
}

// synthesize answers with a fault-made response (error, throttle,
// uncertain mode error).
func (x *exchange) synthesize(status int, headers map[string]string, body string) {
	if status == 0 {
		status = http.StatusServiceUnavailable
	}
	x.writeSynthetic(status, headers, []byte(body))
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

func (x *exchange) writeHeader(status int) {
	x.w.WriteHeader(status)
	x.wroteHeader = true
	x.resp.ClientStatus = status
}

func (x *exchange) write(p []byte) {
	if x.clientErr {
		return
	}
	if _, err := x.w.Write(p); err != nil {
		x.clientErr = true
	}
}

func (x *exchange) flush() {
	if x.clientErr {
		return
	}
	if err := http.NewResponseController(x.w).Flush(); err != nil {
		x.clientErr = true
	}
}

// abortClient makes the client observe a broken connection: on HTTP/1.x
// the connection is hijacked and closed (with SO_LINGER 0, i.e. a TCP RST,
// when rst is set); on HTTP/2 the stream is reset by aborting the handler,
// which is the only stream-level abort net/http offers. Anything already
// written is flushed first. drain, if not nil, runs before the exchange is
// finished; on HTTP/2 it runs on a goroutine that owns the completion,
// because the handler must panic to reset the stream.
func (x *exchange) abortClient(rst bool, drain func()) {
	if !x.h2() {
		if x.wroteHeader {
			x.flush()
		}
		if conn, _, err := http.NewResponseController(x.w).Hijack(); err == nil {
			if tcp, ok := conn.(*net.TCPConn); ok && rst {
				_ = tcp.SetLinger(0)
			}
			_ = conn.Close()
		}
		if drain != nil {
			drain()
		}
		x.finish()
		return
	}
	if x.wroteHeader {
		x.flush()
	}
	if drain == nil {
		x.finish()
		panic(http.ErrAbortHandler)
	}
	x.handedOff = true
	go func() {
		defer x.s.leave()
		drain()
		x.finish()
	}()
	panic(http.ErrAbortHandler)
}

// withhold sends nothing until the client gives up, holdFor elapses or the
// trial ends, then closes the connection (HTTP/1.x) or resets the stream
// (HTTP/2).
func (x *exchange) withhold(holdFor time.Duration) {
	if holdFor <= 0 {
		holdFor = spec.DefaultHoldFor.Std()
	}
	x.sleep(holdFor, true)
	x.resp.Delivery = journal.DeliveryWithheld
	x.abortClient(false, nil)
}

func retryAfter(a *model.FaultAction) string {
	d := a.RetryAfter
	if d <= 0 {
		d = spec.DefaultRetryAfter.Std()
	}
	if a.RetryAfterFormat == spec.RetryAfterHTTPDate {
		return time.Now().Add(d).UTC().Format(http.TimeFormat)
	}
	return strconv.FormatInt(int64(math.Ceil(d.Seconds())), 10)
}

func redactQuery(s *Set, q string) string {
	return journal.RedactQuery(s.cfg.Redactor, q)
}

// clientHeader derives the headers delivered to the client from the
// upstream's.
func (x *exchange) clientHeader(up http.Header) {
	h := x.w.Header()
	for k, vs := range up {
		h[k] = append([]string(nil), vs...)
	}
	removeHopByHop(h)
	rewriteLocation(h, x.up.base, x.up.basePath, x.r.Host)
	h.Set(interpose.HeaderExchange, strconv.FormatUint(x.req.Exchange, 10))
}

// capture accumulates the upstream body up to the capture limit.
type capture struct {
	max       int64
	buf       bytes.Buffer
	total     int64
	truncated bool
	streaming bool
	start     time.Time
	chunks    []journal.Chunk
}

func (c *capture) add(p []byte) {
	if c.streaming && c.total < c.max {
		// Timings are kept for the captured part of the stream, which is
		// all that replay can re-emit.
		c.chunks = append(c.chunks, journal.Chunk{Offset: c.total, At: int64(time.Since(c.start))})
	}
	c.total += int64(len(p))
	room := c.max - int64(c.buf.Len())
	if room <= 0 {
		c.truncated = c.truncated || len(p) > 0
		return
	}
	if int64(len(p)) > room {
		c.buf.Write(p[:room])
		c.truncated = true
		return
	}
	c.buf.Write(p)
}

// drainInto reads the rest of body into c, returning the first non-EOF
// error.
func drainInto(body io.Reader, c *capture) error {
	buf := make([]byte, 32<<10)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			c.add(buf[:n])
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func isStreaming(method string, status int, h http.Header) bool {
	if method == http.MethodHead || status == http.StatusNoContent || status == http.StatusNotModified || status < 200 {
		return false
	}
	ct := strings.ToLower(h.Get("Content-Type"))
	return strings.HasPrefix(ct, "text/event-stream") || h.Get("Content-Length") == ""
}

func (x *exchange) newCapture(resp *interpose.Response) *capture {
	return &capture{max: x.s.maxBody, streaming: isStreaming(x.req.Method, resp.Status, resp.Header), start: time.Now()}
}

// recordUpstreamBody stores what the upstream returned.
func (x *exchange) recordUpstreamBody(resp *interpose.Response, c *capture) {
	if c.total == 0 && c.buf.Len() == 0 {
		return
	}
	x.resp.UpstreamBody = x.s.blob(resp.Header.Get("Content-Type"), c.buf.Bytes(), c.truncated)
	if c.streaming {
		x.resp.Chunks = c.chunks
	}
}

// bodyReadFailed classifies an error while reading the upstream body.
func (x *exchange) bodyReadFailed(err error) {
	x.resp.Delivery = journal.DeliveryProxyError
	if x.s.aborted() {
		x.resp.UpstreamError = abortedTrialEnded
		return
	}
	x.resp.UpstreamError = ClassifyError(err)
	x.s.note(x.req.Session, x.up.name, x.req.Exchange, "proxy.upstream_error",
		fmt.Sprintf("reading the response body from upstream %s failed (%s): %v", x.up.name, x.resp.UpstreamError, err))
}

// forwardAndDeliver forwards the request and streams the response to the
// client, optionally delaying it before the headers (response-phase
// latency) and optionally cutting it after a number of SSE events
// (events >= 0, stream_cut).
func (x *exchange) forwardAndDeliver(delay time.Duration, events int) {
	resp, release, err := x.forward()
	if err != nil {
		x.forwardFailed(err)
		return
	}
	// The response body is released on return unless a drain goroutine
	// takes it over (HTTP/2 stream_cut), which releases it itself.
	owned := true
	defer func() {
		if owned {
			release()
		}
	}()
	c := x.newCapture(resp)
	if delay > 0 && !x.sleep(delay, false) {
		// The trial ended during the delay; the upstream answered.
		_ = drainInto(resp.Body, c)
		x.recordUpstreamBody(resp, c)
		x.resp.Delivery = journal.DeliveryProxyError
		x.resp.UpstreamError = abortedTrialEnded
		x.finish()
		return
	}
	if x.r.Context().Err() != nil {
		// The client left before anything could be delivered; let the
		// upstream finish and record what it returned.
		err := drainInto(resp.Body, c)
		x.recordUpstreamBody(resp, c)
		x.resp.Delivery = journal.DeliveryClientGone
		if err != nil {
			x.resp.UpstreamError = ClassifyError(err)
		}
		x.finish()
		return
	}
	x.clientHeader(resp.Header)
	x.writeHeader(resp.Status)
	if c.streaming {
		x.flush()
	}
	var cut *sseCutter
	if events >= 0 {
		cut = &sseCutter{limit: events}
		if events == 0 {
			// Cut right after the headers.
			x.resp.Delivery = journal.DeliveryAltered
			x.resp.ClientBody = x.s.blob(resp.Header.Get("Content-Type"), []byte{}, false)
			owned = false
			x.abortClient(false, func() { x.drainAfterCut(resp, c, release) })
			return
		}
	}
	var delivered bytes.Buffer
	buf := make([]byte, 32<<10)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			c.add(chunk)
			out, done := chunk, false
			if cut != nil {
				out, done = cut.take(chunk)
				delivered.Write(out)
			}
			x.write(out)
			if c.streaming || done {
				x.flush()
			}
			if done {
				x.resp.Delivery = journal.DeliveryAltered
				x.resp.ClientBody = x.s.blob(resp.Header.Get("Content-Type"), delivered.Bytes(), false)
				owned = false
				x.abortClient(false, func() { x.drainAfterCut(resp, c, release) })
				return
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			x.recordUpstreamBody(resp, c)
			x.bodyReadFailed(rerr)
			// The client already has the status line: break the
			// connection so it cannot mistake a partial body for a
			// complete one.
			x.abortClient(false, nil)
			return
		}
	}
	x.flush()
	x.recordUpstreamBody(resp, c)
	if x.clientErr {
		x.resp.Delivery = journal.DeliveryClientGone
	} else {
		x.resp.Delivery = journal.DeliveryDelivered
	}
	x.finish()
}

// drainAfterCut reads the rest of a stream the client no longer receives,
// so the journal holds the complete upstream response.
func (x *exchange) drainAfterCut(resp *interpose.Response, c *capture, release func()) {
	if err := drainInto(resp.Body, c); err != nil {
		x.resp.UpstreamError = ClassifyError(err)
		if x.s.aborted() {
			x.resp.UpstreamError = abortedTrialEnded
		}
	}
	x.recordUpstreamBody(resp, c)
	release()
}

// uncertain forwards the request, reads the whole upstream response (so the
// upstream has committed and finished), then denies the client a
// definitive answer.
func (x *exchange) uncertain(a *model.FaultAction) {
	resp, release, err := x.forward()
	if err != nil {
		x.forwardFailed(err)
		return
	}
	c := x.newCapture(resp)
	rerr := drainInto(resp.Body, c)
	release()
	x.recordUpstreamBody(resp, c)
	if rerr != nil {
		x.s.note(x.req.Session, x.up.name, x.req.Exchange, "proxy.upstream_error",
			fmt.Sprintf("reading the response body from upstream %s failed (%s): %v", x.up.name, ClassifyError(rerr), rerr))
		x.resp.UpstreamError = ClassifyError(rerr)
	}
	switch a.Mode {
	case spec.UncertainReset:
		x.resp.Delivery = journal.DeliveryReset
		x.abortClient(true, nil)
	case spec.UncertainError:
		st := a.Status
		if st == 0 {
			st = http.StatusGatewayTimeout
		}
		x.synthesize(st, a.Headers, a.Body)
		x.finish()
	default:
		x.withhold(a.HoldFor)
	}
}

// alter forwards, buffers the upstream body (up to the capture limit) and
// delivers a corrupted, emptied, retyped or truncated version.
func (x *exchange) alter(a *model.FaultAction) {
	resp, release, err := x.forward()
	if err != nil {
		x.forwardFailed(err)
		return
	}
	c := x.newCapture(resp)
	ct := resp.Header.Get("Content-Type")
	if a.Type == spec.FaultMalformed && a.Mode == spec.MalformedWrongType {
		// The body is intact; only its declared type is wrong, so it can
		// stream without buffering.
		h := resp.Header.Clone()
		h.Set("Content-Type", wrongContentType(ct))
		resp.Header = h
		x.resp.Delivery = journal.DeliveryAltered
		defer release()
		x.streamAltered(resp, c)
		return
	}
	rerr := drainInto(resp.Body, c)
	release()
	x.recordUpstreamBody(resp, c)
	if rerr != nil {
		x.bodyReadFailed(rerr)
		x.finish()
		x.s.note(x.req.Session, x.up.name, x.req.Exchange, "proxy.fault_skipped",
			fmt.Sprintf("%s fault not applied: the upstream body could not be read", a.Type))
		return
	}
	if x.r.Context().Err() != nil {
		x.resp.Delivery = journal.DeliveryClientGone
		x.finish()
		return
	}
	body := c.buf.Bytes()
	x.clientHeader(resp.Header)
	h := x.w.Header()
	switch {
	case a.Type == spec.FaultTruncate:
		want := a.Bytes
		if want < 0 {
			want = c.total / 2
		}
		if want > int64(len(body)) {
			want = int64(len(body))
		}
		prefix := body[:want]
		// The original length is announced, so the client detects the cut
		// as a premature end of the body rather than a short success.
		h.Set("Content-Length", strconv.FormatInt(c.total, 10))
		x.writeHeader(resp.Status)
		x.write(prefix)
		if want >= c.total {
			x.flush()
			x.resp.Delivery = journal.DeliveryDelivered
			x.finish()
			return
		}
		x.resp.Delivery = journal.DeliveryAltered
		x.resp.ClientBody = x.s.blob(ct, nonNil(prefix), false)
		x.abortClient(false, nil)
		return
	case a.Mode == spec.MalformedEmpty:
		h.Set("Content-Length", "0")
		x.writeHeader(resp.Status)
		x.flush()
		x.resp.ClientBody = x.s.blob(ct, []byte{}, false)
	default: // invalid-json
		half := len(body) / 2
		// A prefix followed by a NUL byte can never be valid JSON (raw
		// control characters are not allowed anywhere in a JSON text).
		bad := append(append([]byte(nil), body[:half]...), 0x00, '{')
		h.Set("Content-Length", strconv.Itoa(len(bad)))
		x.writeHeader(resp.Status)
		x.write(bad)
		x.flush()
		x.resp.ClientBody = x.s.blob(ct, bad, false)
	}
	x.resp.Delivery = journal.DeliveryAltered
	if x.clientErr {
		x.resp.Delivery = journal.DeliveryClientGone
	}
	x.finish()
}

// streamAltered streams resp with already-adjusted headers.
func (x *exchange) streamAltered(resp *interpose.Response, c *capture) {
	if x.r.Context().Err() != nil {
		_ = drainInto(resp.Body, c)
		x.recordUpstreamBody(resp, c)
		x.resp.Delivery = journal.DeliveryClientGone
		x.finish()
		return
	}
	x.clientHeader(resp.Header)
	x.writeHeader(resp.Status)
	buf := make([]byte, 32<<10)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			c.add(buf[:n])
			x.write(buf[:n])
			if c.streaming {
				x.flush()
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			x.recordUpstreamBody(resp, c)
			x.bodyReadFailed(rerr)
			x.abortClient(false, nil)
			return
		}
	}
	x.flush()
	x.recordUpstreamBody(resp, c)
	if x.clientErr {
		x.resp.Delivery = journal.DeliveryClientGone
	}
	x.finish()
}

func wrongContentType(ct string) string {
	if strings.HasPrefix(strings.ToLower(ct), "text/html") {
		return "application/octet-stream"
	}
	return "text/html; charset=utf-8"
}
