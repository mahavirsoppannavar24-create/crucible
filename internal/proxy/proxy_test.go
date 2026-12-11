package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/redact"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

var (
	_ core.ProxyFactory         = NewSet
	_ core.LiveForwarderFactory = NewForwarder
)

func get(t *testing.T, c *http.Client, u string, hdr ...string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, u, nil)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, b
}

func TestListenerAttributionAndSequencing(t *testing.T) {
	ops := []spec.Operation{{Name: "list", Upstream: "calendar", Method: "GET", Path: "/json", Effect: spec.EffectRead}}
	h := newHarness(t, harnessOpts{sessions: []string{"booker#0", "booker#1"}, ops: ops})
	b0, b1 := h.base("booker#0"), h.base("booker#1")
	if b0 == b1 || !strings.HasSuffix(b0, "/base") || !strings.HasPrefix(b0, "http://127.0.0.1:") {
		t.Fatalf("base URLs %s %s", b0, b1)
	}
	if _, err := h.set.BaseURL("nobody#0", "calendar"); !errs.Is(err, errs.KindNotFound) {
		t.Fatalf("unknown session: %v", err)
	}
	c := h1Client(5 * time.Second)
	order := []string{b0, b1, b0, b0, b1}
	for i, b := range order {
		resp, _ := get(t, c, b+"/json?page=2")
		if exchangeID(t, resp) != uint64(i+1) {
			t.Fatalf("exchange ids must increase from 1 in arrival order")
		}
	}
	wantSess := []string{"booker#0", "booker#1", "booker#0", "booker#0", "booker#1"}
	wantSeq := []int{0, 0, 1, 2, 1}
	for i := range order {
		rq, _, rs := h.exchangeEvents(uint64(i + 1))
		if rq.Session != wantSess[i] || rq.Request.SessionSeq != wantSeq[i] || rq.Request.Attribution != "listener" ||
			rq.Request.Path != "/json" || rq.Request.RawQuery != "page=2" || rq.Upstream != "calendar" || rq.Request.Proto != "HTTP/1.1" {
			t.Fatalf("exchange %d request: session=%s %+v", i+1, rq.Session, rq.Request)
		}
		if rs.Response.Delivery != journal.DeliveryDelivered || rs.Response.UpstreamStatus != 200 || rs.Response.ClientStatus != 200 {
			t.Fatalf("response %+v", rs.Response)
		}
		if string(h.blob(rs.Response.UpstreamBody)) != `{"items":[1,2,3],"name":"abcdefghijklmnopqrstuvwxyz"}` {
			t.Fatal("upstream body blob")
		}
		if rs.Response.UpstreamHeader.Get("X-Upstream") != "yes" || len(rs.Response.Chunks) != 0 {
			t.Fatalf("upstream header/chunks: %+v", rs.Response)
		}
	}
	// Strict seq order: request < response for every exchange, and events
	// of one exchange are contiguous here because requests were sequential.
	var last uint64
	for _, e := range h.j.Recorder.Events() {
		if e.Seq <= last {
			t.Fatal("journal seq not increasing")
		}
		last = e.Seq
	}
}

func TestOperationClassification(t *testing.T) {
	ops := []spec.Operation{
		{Name: "create", Upstream: "calendar", Method: "POST", Path: "/v1/calendars/*/events", Effect: spec.EffectCreate},
	}
	var seen []string
	var mu sync.Mutex
	pl := &scriptPlanner{pick: func(r *interpose.Request) *model.FaultAction {
		mu.Lock()
		seen = append(seen, r.Operation+"|"+r.URL.Path)
		mu.Unlock()
		return nil
	}}
	h := newHarness(t, harnessOpts{ops: ops, planner: pl})
	resp, err := h1Client(5*time.Second).Post(h.base("booker#0")+"/v1/calendars/c%2F1/events", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(seen) != 1 || seen[0] != "|/v1/calendars/c/1/events" {
		// An encoded slash is part of the segment; the decoded path has an
		// extra segment and must not match the one-segment glob.
		t.Fatalf("classification: %v", seen)
	}
	resp, err = h1Client(5*time.Second).Post(h.base("booker#0")+"/v1/calendars/c1/events", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if seen[1] != "create|/v1/calendars/c1/events" {
		t.Fatalf("classification: %v", seen)
	}
	// The escaped form reached the upstream unchanged.
	h.up.lastMu.Lock()
	defer h.up.lastMu.Unlock()
	if h.up.last.URL.EscapedPath() != "/base/v1/calendars/c1/events" {
		t.Fatalf("upstream path %s", h.up.last.URL.EscapedPath())
	}
}

func TestHeaderAttribution(t *testing.T) {
	h := newHarness(t, harnessOpts{attribution: spec.AttributionHeader, sessions: []string{"a#0", "b#0"}})
	base := h.base("a#0")
	if base != h.base("b#0") {
		t.Fatal("header attribution shares one listener per upstream")
	}
	h.set.RegisterTrace("b#0", "4BF92F3577B34DA6A3CE929D0E0E4736")
	c := h2cClient(5 * time.Second)
	_, body := get(t, c, base+"/headers", "Crucible-Session", "a#0")
	var seen map[string]any
	_ = json.Unmarshal(body, &seen)
	if _, ok := seen["crucible-session"]; ok {
		t.Fatal("Crucible-Session must be stripped before forwarding")
	}
	get(t, c, base+"/headers", "traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	get(t, c, base+"/headers")
	get(t, c, base+"/headers", "Crucible-Session", "ghost#9")
	want := []struct{ sess, attr string }{{"a#0", "header"}, {"b#0", "trace"}, {"", "unattributed"}, {"", "unattributed"}}
	for i, w := range want {
		rq, _, _ := h.exchangeEvents(uint64(i + 1))
		if rq.Session != w.sess || rq.Request.Attribution != w.attr || rq.Request.Proto != "HTTP/2.0" {
			t.Fatalf("exchange %d: %q %+v", i+1, rq.Session, rq.Request)
		}
		if rq.Request.Header.Get("Crucible-Session") != "" {
			t.Fatal("Crucible-Session must not be part of the recorded request")
		}
	}
	if len(h.notes("proxy.unknown_session")) != 1 {
		t.Fatal("unknown session header not noted")
	}
}

func TestHeaderAttributionFixedListen(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	h := newHarness(t, harnessOpts{attribution: spec.AttributionHeader, listen: addr})
	if h.base("booker#0") != "http://"+addr+"/base" {
		t.Fatalf("fixed listen not honoured: %s", h.base("booker#0"))
	}
}

func TestBasePathAndLocationRewrite(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	c := h1Client(5 * time.Second)
	u, _ := url.Parse(h.base("booker#0"))
	// Outside the base path: refused, not forwarded, noted.
	resp, _ := get(t, c, "http://"+u.Host+"/basement/json")
	if resp.StatusCode != 404 || h.up.requests.Load() != 0 || len(h.notes("proxy.outside_base_path")) != 1 {
		t.Fatalf("outside base: %d", resp.StatusCode)
	}
	resp, err := c.Post(h.base("booker#0")+"/created", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if loc := resp.Header.Get("Location"); loc != h.base("booker#0")+"/events/evt_1?x=1" {
		t.Fatalf("Location not rewritten: %s", loc)
	}
	rq, _, rs := h.exchangeEvents(exchangeID(t, resp))
	if rq.Request.Path != "/created" || !strings.HasPrefix(rs.Response.UpstreamHeader.Get("Location"), h.up.srv.URL) {
		t.Fatalf("journal must keep the upstream's own Location: %+v", rs.Response.UpstreamHeader)
	}
	resp, _ = get(t, c, h.base("booker#0")+"/redirect-out")
	if resp.Header.Get("Location") != "https://elsewhere.example.test/base/x" {
		t.Fatal("foreign Location must be left alone")
	}
	resp, _ = get(t, c, h.base("booker#0")+"/redirect-root")
	if resp.Header.Get("Location") != h.up.srv.URL+"/other" {
		t.Fatal("Location outside the base path must be left alone")
	}
	if resp.StatusCode != http.StatusFound {
		t.Fatal("redirects are never followed by the proxy")
	}
}

func TestForwardingHeaders(t *testing.T) {
	for _, preserve := range []bool{false, true} {
		t.Run(fmt.Sprint("preserve=", preserve), func(t *testing.T) {
			h := newHarness(t, harnessOpts{preserveAE: preserve, headers: http.Header{"X-Api-Key": {"injected-secret"}}})
			_, body := get(t, h1Client(5*time.Second), h.base("booker#0")+"/headers",
				"Accept-Encoding", "gzip", "Connection", "close, X-Hop", "X-Hop", "1", "Proxy-Authorization", "Basic x", "X-Keep", "k",
				"User-Agent", "")
			var seen map[string]string
			if err := json.Unmarshal(body, &seen); err != nil {
				t.Fatal(err)
			}
			if _, ok := seen["accept-encoding"]; ok != preserve {
				t.Fatalf("Accept-Encoding present=%v want %v", ok, preserve)
			}
			up, _ := url.Parse(h.up.srv.URL)
			if seen["host"] != up.Host || seen["x-api-key"] != "injected-secret" || seen["x-keep"] != "k" {
				t.Fatalf("forwarded headers: %v", seen)
			}
			for _, hop := range []string{"x-hop", "proxy-authorization", "connection"} {
				if _, ok := seen[hop]; ok {
					t.Fatalf("hop-by-hop header %s forwarded", hop)
				}
			}
			if _, ok := seen["user-agent"]; ok {
				t.Fatal("the proxy must not invent a User-Agent")
			}
			rq, _, _ := h.exchangeEvents(1)
			if rq.Request.Header.Get("X-Api-Key") != "" {
				t.Fatal("injected headers must never be journaled")
			}
		})
	}
}

func TestRequestBodyLimit(t *testing.T) {
	h := newHarness(t, harnessOpts{maxBody: 64})
	c := h1Client(5 * time.Second)
	resp, err := c.Post(h.base("booker#0")+"/echo", "text/plain", bytes.NewReader(bytes.Repeat([]byte("x"), 65)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge || h.up.requests.Load() != 0 || len(h.notes("proxy.body_too_large")) != 1 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	// Chunked (unknown length) over the limit is refused as well.
	pr, pw := io.Pipe()
	go func() { pw.Write(bytes.Repeat([]byte("y"), 100)); pw.Close() }()
	resp, err = c.Post(h.base("booker#0")+"/echo", "text/plain", pr)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked status %d", resp.StatusCode)
	}
	// At the limit it is forwarded, and the refused requests consumed no
	// exchange id or session position.
	resp, err = c.Post(h.base("booker#0")+"/echo", "text/plain", bytes.NewReader(bytes.Repeat([]byte("z"), 64)))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 201 || len(b) != 64 || exchangeID(t, resp) != 1 {
		t.Fatalf("at limit: %d %d", resp.StatusCode, len(b))
	}
	rq, _, _ := h.exchangeEvents(1)
	if rq.Request.SessionSeq != 0 || len(h.blob(rq.Request.Body)) != 64 {
		t.Fatalf("request %+v", rq.Request)
	}
}

func TestResponseCaptureLimit(t *testing.T) {
	h := newHarness(t, harnessOpts{maxBody: 10})
	_, body := get(t, h1Client(5*time.Second), h.base("booker#0")+"/json")
	if !json.Valid(body) {
		t.Fatal("the client must receive the full body regardless of the capture limit")
	}
	_, _, rs := h.exchangeEvents(1)
	if b := rs.Response.UpstreamBody; b == nil || !b.Truncated || b.Size != 10 {
		t.Fatalf("capture: %+v", b)
	}
}

func TestSSEChunkTiming(t *testing.T) {
	for _, p := range protos {
		t.Run(p.name, func(t *testing.T) {
			h := newHarness(t, harnessOpts{})
			resp, err := p.client(5 * time.Second).Get(h.base("booker#0") + "/sse?n=4")
			if err != nil {
				t.Fatal(err)
			}
			// Events arrive incrementally: the first is readable long
			// before the stream ends.
			start := time.Now()
			buf := make([]byte, 64)
			n, _ := resp.Body.Read(buf)
			first := time.Since(start)
			rest, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if !strings.Contains(string(buf[:n]), `{"i":0}`) || first > 60*time.Millisecond {
				t.Fatalf("first event after %v: %q", first, buf[:n])
			}
			if strings.Count(string(buf[:n])+string(rest), "data:") != 4 {
				t.Fatal("incomplete stream")
			}
			_, _, rs := h.exchangeEvents(exchangeID(t, resp))
			ch := rs.Response.Chunks
			if len(ch) < 4 {
				t.Fatalf("chunks: %+v", ch)
			}
			for i := 1; i < len(ch); i++ {
				if ch[i].Offset <= ch[i-1].Offset || ch[i].At < ch[i-1].At {
					t.Fatalf("chunks not monotone: %+v", ch)
				}
			}
			if span := time.Duration(ch[len(ch)-1].At - ch[0].At); span < 50*time.Millisecond {
				t.Fatalf("chunk timings do not reflect pacing: %v", span)
			}
			if rs.Response.Delivery != journal.DeliveryDelivered || strings.Count(string(h.blob(rs.Response.UpstreamBody)), "data:") != 4 {
				t.Fatalf("response %+v", rs.Response)
			}
		})
	}
}

// The client gives up mid-forward; the upstream request is not cancelled,
// completes, and its result is journaled with delivery client_gone.
func TestClientGoneUpstreamContinues(t *testing.T) {
	for _, p := range protos {
		t.Run(p.name, func(t *testing.T) {
			log := &scriptLog{}
			h := newHarness(t, harnessOpts{scheduler: &scriptSched{log: log}})
			_, err := p.client(100 * time.Millisecond).Get(h.base("booker#0") + "/slow?ms=400")
			if err == nil {
				t.Fatal("client should have timed out")
			}
			if h.up.completed.Load() != 0 {
				t.Fatal("upstream finished too early for this test to mean anything")
			}
			_, _, rs := h.exchangeEvents(1)
			if h.up.completed.Load() != 1 {
				t.Fatal("upstream request was cancelled")
			}
			if !rs.Response.Forwarded || rs.Response.UpstreamStatus != 201 || rs.Response.Delivery != journal.DeliveryClientGone ||
				rs.Response.ClientStatus != 0 || string(h.blob(rs.Response.UpstreamBody)) != `{"id":"evt_slow"}` {
				t.Fatalf("response %+v", rs.Response)
			}
			if log.doneCount(1) != 1 {
				t.Fatal("Done not called exactly once")
			}
		})
	}
}

func TestTransportErrorIsProxyError(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := "http://" + ln.Addr().String()
	ln.Close()
	h := newHarness(t, harnessOpts{upstreamURL: dead})
	resp, body := get(t, h1Client(5*time.Second), h.base("booker#0")+"/x")
	if resp.StatusCode != http.StatusBadGateway || !strings.Contains(string(body), "connection_refused") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	_, _, rs := h.exchangeEvents(exchangeID(t, resp))
	if rs.Response.Forwarded || rs.Response.Delivery != journal.DeliveryProxyError || rs.Response.UpstreamError != interpose.ErrClassRefused || rs.Response.ClientStatus != 502 {
		t.Fatalf("response %+v", rs.Response)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(h.notes("proxy.upstream_error")) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := h.notes("proxy.upstream_error"); len(n) != 1 || !strings.Contains(n[0].Message, "connection_refused") {
		t.Fatalf("transport error detail not noted: %+v", n)
	}
}

type divergingForwarder struct{}

// divergenceDetail stands in for replay.DivergenceError.
type divergenceDetail struct{ d journal.Divergence }

func (e divergenceDetail) Error() string                        { return e.d.Message }
func (e divergenceDetail) DivergenceRecord() journal.Divergence { return e.d }

func (divergingForwarder) Forward(context.Context, *interpose.Request) (*interpose.Response, error) {
	d := divergenceDetail{journal.Divergence{
		Kind: journal.DivergenceUnexpected, RecordedExchange: 3, Message: "POST /v1/events does not match recorded exchange 3",
		Diffs: []journal.FieldDiff{{Field: "json:/slot", Recorded: `"09:00"`, Live: `"10:00"`}},
	}}
	return nil, &errs.Error{Kind: errs.KindDivergence, Op: "replay.match", Msg: "POST /v1/events does not match recorded exchange 3",
		Hint: "re-record the trial", Err: d}
}

func TestDivergence(t *testing.T) {
	var got []error
	var mu sync.Mutex
	log := &scriptLog{}
	h := newHarness(t, harnessOpts{forwarder: divergingForwarder{}, scheduler: &scriptSched{log: log},
		onDiverge: func(err error) { mu.Lock(); got = append(got, err); mu.Unlock() }})
	resp, err := h2cClient(5*time.Second).Post(h.base("booker#0")+"/v1/events", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 502 || resp.Header.Get(interpose.HeaderDivergence) != "1" {
		t.Fatalf("%d %v", resp.StatusCode, resp.Header)
	}
	var doc struct {
		Error struct {
			Kind, Message, Hint, Divergence string
			RecordedExchange                uint64
			Diffs                           []struct{ Field, Recorded, Live string }
		}
	}
	if json.Unmarshal(b, &doc) != nil || doc.Error.Kind != "divergence" || !strings.Contains(doc.Error.Message, "recorded exchange 3") || doc.Error.Hint == "" {
		t.Fatalf("body %s", b)
	}
	if doc.Error.Divergence != string(journal.DivergenceUnexpected) || doc.Error.RecordedExchange != 3 ||
		len(doc.Error.Diffs) != 1 || doc.Error.Diffs[0].Field != "json:/slot" || doc.Error.Diffs[0].Live != `"10:00"` {
		t.Fatalf("divergence detail missing from body %s", b)
	}
	_, _, rs := h.exchangeEvents(1)
	if rs.Response.Delivery != journal.DeliveryDivergence || rs.Response.Forwarded || rs.Response.ClientStatus != 502 {
		t.Fatalf("response %+v", rs.Response)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || !errs.Is(got[0], errs.KindDivergence) || log.doneCount(1) != 1 {
		t.Fatalf("OnDivergence calls: %v", got)
	}
}

func TestCloseAbortsHeldAndInFlight(t *testing.T) {
	log := &scriptLog{}
	sch := &scriptSched{log: log, block: true, release: make(chan struct{})}
	h := newHarness(t, harnessOpts{scheduler: sch, sessions: []string{"a#0", "b#0"}})
	type result struct {
		status int
		err    error
	}
	results := make(chan result, 2)
	go func() {
		resp, err := h1Client(10 * time.Second).Get(h.base("a#0") + "/json")
		if err == nil {
			resp.Body.Close()
			results <- result{resp.StatusCode, nil}
			return
		}
		results <- result{0, err}
	}()
	// Wait until held.
	deadline := time.Now().Add(5 * time.Second)
	for h.set.InFlight() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if h.set.InFlight() != 1 {
		t.Fatal("request not in flight")
	}
	qctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	if err := h.set.Quiesce(qctx); !errs.Is(err, errs.KindTimeout) {
		t.Fatalf("quiesce with a held request: %v", err)
	}
	cancel()
	ctx, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if err := h.set.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r := <-results
	if r.err == nil && r.status != 502 {
		t.Fatalf("held request after close: %+v", r)
	}
	_, _, rs := h.exchangeEvents(1)
	if rs.Response.Delivery != journal.DeliveryProxyError || rs.Response.UpstreamError != abortedTrialEnded || rs.Response.Forwarded {
		t.Fatalf("response %+v", rs.Response)
	}
	if log.doneCount(1) != 1 || h.set.InFlight() != 0 || h.up.requests.Load() != 0 {
		t.Fatal("bookkeeping after close")
	}
	// Closed sets refuse new connections.
	if _, err := h1Client(time.Second).Get(h.base("b#0") + "/json"); err == nil {
		t.Fatal("listener still accepting after Close")
	}
	if err := h.set.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestCloseAbortsInFlightForward(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	done := make(chan error, 1)
	go func() {
		_, err := h1Client(10 * time.Second).Get(h.base("booker#0") + "/slow?ms=3000")
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for h.up.requests.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.set.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("Close waited for the upstream instead of aborting")
	}
	<-done
	_, _, rs := h.exchangeEvents(1)
	// The upstream had the request when the trial ended: forwarded, no
	// status, outcome unknown.
	if rs.Response.Delivery != journal.DeliveryProxyError || rs.Response.UpstreamError != abortedTrialEnded ||
		!rs.Response.Forwarded || rs.Response.UpstreamStatus != 0 {
		t.Fatalf("response %+v", rs.Response)
	}
}

// recordedSentError stands in for a replayed transport error that carries
// the recording's forwarded flag.
type recordedSentError struct{ sent bool }

func (e recordedSentError) Error() string {
	return "replay: recorded upstream transport error (timeout)"
}
func (e recordedSentError) TransportErrorClass() string { return interpose.ErrClassTimeout }
func (e recordedSentError) RequestSent() bool           { return e.sent }

type erroringForwarder struct{ err error }

func (f erroringForwarder) Forward(context.Context, *interpose.Request) (*interpose.Response, error) {
	return nil, f.err
}

// Any forwarder error can say whether the request reached the upstream;
// replay uses this to reproduce the recorded forwarded flag.
func TestForwarderErrorSentFlag(t *testing.T) {
	for _, sent := range []bool{true, false} {
		h := newHarness(t, harnessOpts{forwarder: erroringForwarder{recordedSentError{sent}}})
		resp, _ := get(t, h1Client(5*time.Second), h.base("booker#0")+"/events")
		_, _, rs := h.exchangeEvents(exchangeID(t, resp))
		if r := rs.Response; r.Forwarded != sent || r.UpstreamError != interpose.ErrClassTimeout || r.Delivery != journal.DeliveryProxyError {
			t.Fatalf("sent=%v: response %+v", sent, r)
		}
	}
}

// The upstream commits a write but answers after the upstream timeout. The
// journal must not claim the request never had an effect: it is forwarded,
// with no upstream status and the transport error class, while the client
// gets a 502 (outcome uncertain from the agent's side as well).
func TestUpstreamTimeoutAfterSendIsForwarded(t *testing.T) {
	var committed atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		committed.Add(1)
		time.Sleep(400 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()
	for _, p := range protos {
		t.Run(p.name, func(t *testing.T) {
			before := committed.Load()
			h := newHarness(t, harnessOpts{upstreamURL: srv.URL + "/base", timeout: "100ms"})
			resp, err := p.client(5*time.Second).Post(h.base("booker#0")+"/events", "application/json", strings.NewReader(`{"slot":"09:00"}`))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadGateway {
				t.Fatalf("client status %d", resp.StatusCode)
			}
			_, _, rs := h.exchangeEvents(exchangeID(t, resp))
			r := rs.Response
			if !r.Forwarded || r.UpstreamStatus != 0 || r.UpstreamError != interpose.ErrClassTimeout ||
				r.Delivery != journal.DeliveryProxyError || r.ClientStatus != 502 {
				t.Fatalf("response %+v", r)
			}
			if committed.Load() != before+1 {
				t.Fatal("the upstream did not receive the write; the test does not exercise a sent request")
			}
		})
	}
}

func TestQuiesce(t *testing.T) {
	h := newHarness(t, harnessOpts{})
	if err := h.set.Quiesce(context.Background()); err != nil || h.set.InFlight() != 0 {
		t.Fatal("idle set must quiesce immediately")
	}
	go func() { _, _ = h1Client(5 * time.Second).Get(h.base("booker#0") + "/slow?ms=200") }()
	deadline := time.Now().Add(5 * time.Second)
	for h.set.InFlight() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.set.Quiesce(ctx); err != nil {
		t.Fatal(err)
	}
	if h.set.InFlight() != 0 || h.up.completed.Load() != 1 {
		t.Fatal("quiesce returned early")
	}
}

// Concurrent sessions: ids are unique and dense, per-session sequences are
// gapless, and Done is called exactly once per exchange.
func TestConcurrentExchanges(t *testing.T) {
	log := &scriptLog{}
	sessions := []string{"a#0", "a#1", "b#0", "b#1"}
	h := newHarness(t, harnessOpts{sessions: sessions, scheduler: &scriptSched{log: log},
		planner: &scriptPlanner{pick: func(r *interpose.Request) *model.FaultAction {
			if r.Exchange%3 == 0 {
				return &model.FaultAction{Rule: "err", Type: spec.FaultError, Status: 500}
			}
			return nil
		}}})
	const per = 15
	var wg sync.WaitGroup
	for _, s := range sessions {
		for _, p := range protos {
			wg.Add(1)
			go func(base string, p proto) {
				defer wg.Done()
				c := p.client(5 * time.Second)
				for i := 0; i < per; i++ {
					resp, err := c.Post(base+"/echo", "application/json", strings.NewReader(fmt.Sprintf(`{"i":%d}`, i)))
					if err != nil {
						t.Error(err)
						return
					}
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			}(h.base(s), p)
		}
	}
	wg.Wait()
	total := len(sessions) * len(protos) * per
	ids := map[uint64]bool{}
	seqs := map[string][]int{}
	responses := 0
	for _, e := range h.j.Recorder.Events() {
		switch e.Kind {
		case journal.KindHTTPRequest:
			ids[e.Exchange] = true
			seqs[e.Session] = append(seqs[e.Session], e.Request.SessionSeq)
		case journal.KindHTTPResponse:
			responses++
		}
	}
	if len(ids) != total || responses != total {
		t.Fatalf("ids=%d responses=%d want %d", len(ids), responses, total)
	}
	for id := uint64(1); id <= uint64(total); id++ {
		if !ids[id] {
			t.Fatalf("exchange id %d missing", id)
		}
		if log.doneCount(id) != 1 {
			t.Fatalf("Done(%d) called %d times", id, log.doneCount(id))
		}
	}
	for s, q := range seqs {
		for i, v := range q {
			if v != i {
				t.Fatalf("session %s sequence %v", s, q)
			}
		}
	}
}

// A secret injected from the environment and echoed back by the upstream
// never appears in any journaled byte.
func TestSecretsNeverJournaled(t *testing.T) {
	const tok = "sk_test_51NzQ8sEcReTvAlUe"
	env := &spec.Environment{Spec: spec.EnvironmentSpec{Upstreams: []spec.Upstream{{Name: "calendar", URL: "http://x", Headers: map[string]string{"X-Service-Token": "${env:SVC_TOKEN}"}}},
		Databases: []spec.Database{{Name: "db", DSN: "postgres://app:${env:DB_PASS}@127.0.0.1/app"}}}}
	provider := secret.Env{Lookup: func(k string) (string, bool) {
		return map[string]string{"SVC_TOKEN": tok, "DB_PASS": "pg-pass-0001"}[k], true
	}}
	red, err := redact.New(context.Background(), env, nil, provider, []byte("run-key"))
	if err != nil {
		t.Fatal(err)
	}
	hdrs, err := secret.ExpandMap(context.Background(), provider, env.Spec.Upstreams[0].Headers)
	if err != nil {
		t.Fatal(err)
	}
	binding := http.Header{}
	for k, v := range hdrs {
		binding.Set(k, v)
	}
	h := newHarness(t, harnessOpts{redactor: red, headers: binding})
	c := h1Client(5 * time.Second)
	// The upstream echoes the injected header, and the agent itself sends
	// the secret in a body, a query string, a header and a JSON key.
	get(t, c, h.base("booker#0")+"/headers?token="+url.QueryEscape(tok)+"&q=pg-pass-0001", "Authorization", "Bearer "+tok)
	resp, err := c.Post(h.base("booker#0")+"/echo", "application/json", strings.NewReader(`{"password":"hunter2","note":"`+tok+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	h.exchangeEvents(2)
	var all bytes.Buffer
	all.Write(h.j.Buf.Bytes())
	for _, d := range h.j.Blobs.Digests() {
		b, _ := h.j.Blobs.Get(context.Background(), d)
		all.Write(b)
	}
	for _, leak := range []string{tok, "pg-pass-0001", "hunter2"} {
		if bytes.Contains(all.Bytes(), []byte(leak)) {
			t.Fatalf("secret %q reached the journal or blobs", leak)
		}
	}
	if !bytes.Contains(all.Bytes(), []byte("[REDACTED:")) {
		t.Fatal("expected redaction tags in the journal")
	}
	// The echo really carried the secret back (the test is meaningful).
	h.up.lastMu.Lock()
	defer h.up.lastMu.Unlock()
	if !bytes.Contains(h.up.lastBody, []byte(tok)) {
		t.Fatal("upstream did not receive the agent's body")
	}
}

// Credentials in the request path (webhook secrets, bot tokens) are
// journaled as redaction tags, whatever escaping the client used, while the
// upstream still receives the real path.
func TestPathSecretsRedacted(t *testing.T) {
	const hook = "whsec_9f8e7d6c5b4a/x y" // contains characters a client escapes
	const awsKey = "AKIAIOSFODNN7EXAMPLE"
	env := &spec.Environment{Spec: spec.EnvironmentSpec{Target: spec.Target{Subprocess: &spec.SubprocessTarget{
		Command: []string{"agent"}, Env: map[string]string{"HOOK_SECRET": "${env:HOOK_SECRET}"}}}}}
	provider := secret.Env{Lookup: func(k string) (string, bool) { return map[string]string{"HOOK_SECRET": hook}[k], true }}
	red, err := redact.New(context.Background(), env, nil, provider, []byte("run-key"))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, harnessOpts{redactor: red})
	c := h1Client(5 * time.Second)
	for _, p := range []string{
		"/hooks/" + url.PathEscape(hook) + "/fire",
		"/keys/" + awsKey + "/rotate",
	} {
		resp, err := c.Get(h.base("booker#0") + p)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	// Outside the base path: refused with a note, which must not leak either.
	resp, err := c.Get(strings.TrimSuffix(h.base("booker#0"), "/base") + "/elsewhere/" + url.PathEscape(hook))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	rq1, _, _ := h.exchangeEvents(1)
	rq2, _, _ := h.exchangeEvents(2)
	if want := "/hooks/" + red.(*redact.Redactor).Tag("secret.HOOK_SECRET", hook) + "/fire"; rq1.Request.Path != want {
		t.Fatalf("journaled path %q, want %q", rq1.Request.Path, want)
	}
	if !strings.HasPrefix(rq2.Request.Path, "/keys/[REDACTED:aws-access-key-id:") {
		t.Fatalf("journaled path %q", rq2.Request.Path)
	}
	if len(h.notes("proxy.outside_base_path")) != 1 {
		t.Fatalf("notes: %s", h.dump())
	}
	journaled := h.j.Buf.String()
	for _, leak := range []string{"whsec_9f8e7d6c5b4a", url.PathEscape(hook), awsKey} {
		if strings.Contains(journaled, leak) {
			t.Fatalf("path secret %q reached the journal:\n%s", leak, journaled)
		}
	}
	h.up.lastMu.Lock()
	defer h.up.lastMu.Unlock()
	if got := h.up.last.URL.Path; got != "/base/keys/"+awsKey+"/rotate" {
		t.Fatalf("upstream received %q; redaction must not alter forwarded requests", got)
	}
}

func TestNewSetValidation(t *testing.T) {
	_, err := NewSet(context.Background(), interpose.SetConfig{})
	if err == nil {
		t.Fatal("missing journal accepted")
	}
	h := newHarness(t, harnessOpts{})
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	up := &spec.Upstream{Name: "calendar", URL: "http://127.0.0.1:1", Listen: ln.Addr().String()}
	fw, _ := NewForwarder(up)
	_, err = NewSet(context.Background(), interpose.SetConfig{
		Upstreams: []interpose.UpstreamBinding{{Spec: up, Forwarder: fw}},
		Proxy:     spec.ProxySpec{Attribution: spec.AttributionHeader},
		Journal:   h.j.Recorder, Blobs: h.j.Blobs, Redactor: h.set.cfg.Redactor,
	})
	if !errs.Is(err, errs.KindUnavailable) {
		t.Fatalf("listen conflict: %v", err)
	}
}

func TestRetryAfterRounding(t *testing.T) {
	for d, want := range map[time.Duration]string{time.Second: "1", 1001 * time.Millisecond: "2", 0: "1", 90 * time.Second: "90"} {
		if got := retryAfter(&model.FaultAction{RetryAfter: d}); got != want {
			t.Fatalf("%v: %s", d, got)
		}
	}
}

func TestPanicsInPlannerAreContained(t *testing.T) {
	log := &scriptLog{}
	h := newHarness(t, harnessOpts{scheduler: &scriptSched{log: log}, planner: &scriptPlanner{pick: func(*interpose.Request) *model.FaultAction { panic("planner bug") }}})
	_, err := h1Client(5 * time.Second).Get(h.base("booker#0") + "/json")
	if err == nil {
		t.Fatal("expected the connection to be dropped")
	}
	_, _, rs := h.exchangeEvents(1)
	deadline := time.Now().Add(5 * time.Second)
	for len(h.notes("proxy.internal")) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rs.Response.Delivery != journal.DeliveryProxyError || log.doneCount(1) != 1 || len(h.notes("proxy.internal")) != 1 {
		t.Fatalf("response %+v", rs.Response)
	}
	if !errors.Is(err, io.EOF) && !strings.Contains(err.Error(), "EOF") {
		t.Logf("client error: %v", err)
	}
}
