package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// testUpstream is an upstream service for proxy tests, mounted under /base.
type testUpstream struct {
	srv       *httptest.Server
	requests  atomic.Int64
	completed atomic.Int64
	lastMu    sync.Mutex
	last      *http.Request
	lastBody  []byte
}

func newUpstream(t *testing.T) *testUpstream {
	u := &testUpstream{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /base/json", func(w http.ResponseWriter, r *http.Request) {
		body := `{"items":[1,2,3],"name":"abcdefghijklmnopqrstuvwxyz"}`
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("X-Upstream", "yes")
		_, _ = io.WriteString(w, body)
	})
	mux.HandleFunc("POST /base/echo", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", r.Header.Get("Content-Type"))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /base/headers", func(w http.ResponseWriter, r *http.Request) {
		h := map[string]any{"host": r.Host, "proto": r.Proto}
		for k, v := range r.Header {
			h[strings.ToLower(k)] = strings.Join(v, ", ")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(h)
	})
	mux.HandleFunc("GET /base/sse", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		if n == 0 {
			n = 5
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for i := 0; i < n; i++ {
			fmt.Fprintf(w, "event: delta\ndata: {\"i\":%d}\n\n", i)
			http.NewResponseController(w).Flush()
			time.Sleep(25 * time.Millisecond)
		}
	})
	mux.HandleFunc("GET /base/slow", func(w http.ResponseWriter, r *http.Request) {
		ms, _ := strconv.Atoi(r.URL.Query().Get("ms"))
		time.Sleep(time.Duration(ms) * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"evt_slow"}`)
		u.completed.Add(1)
	})
	mux.HandleFunc("POST /base/created", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", u.srv.URL+"/base/events/evt_1?x=1")
		w.Header().Set("Content-Location", "/base/events/evt_1")
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("GET /base/redirect-out", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://elsewhere.example.test/base/x")
		w.WriteHeader(http.StatusFound)
	})
	mux.HandleFunc("GET /base/redirect-root", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", u.srv.URL+"/other")
		w.WriteHeader(http.StatusFound)
	})
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.requests.Add(1)
		b, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(strings.NewReader(string(b)))
		u.lastMu.Lock()
		u.last, u.lastBody = r.Clone(context.Background()), b
		u.lastMu.Unlock()
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(u.srv.Close)
	return u
}

// scriptLog records pipeline callbacks in order.
type scriptLog struct {
	mu    sync.Mutex
	calls []string
	done  map[uint64]int
}

func (l *scriptLog) add(s string) {
	l.mu.Lock()
	l.calls = append(l.calls, s)
	l.mu.Unlock()
}

func (l *scriptLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

func (l *scriptLog) doneCount(id uint64) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.done[id]
}

// scriptSched is an in-test scheduler: it controls every request, logs
// calls, and either releases immediately or blocks until released or the
// context ends.
type scriptSched struct {
	log     *scriptLog
	block   bool
	release chan struct{}
}

func (s *scriptSched) SessionStarted(string)            {}
func (s *scriptSched) SessionFinished(string)           {}
func (s *scriptSched) Controls(*interpose.Request) bool { return true }
func (s *scriptSched) Info() *model.ScheduleInfo        { return nil }
func (s *scriptSched) Hold(ctx context.Context, r *interpose.Request) error {
	s.log.add(fmt.Sprintf("hold:%d", r.Exchange))
	if !s.block {
		return nil
	}
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *scriptSched) Planned(r *interpose.Request) {
	s.log.add(fmt.Sprintf("planned:%d", r.Exchange))
}
func (s *scriptSched) Done(r *interpose.Request) {
	s.log.mu.Lock()
	if s.log.done == nil {
		s.log.done = map[uint64]int{}
	}
	s.log.done[r.Exchange]++
	s.log.calls = append(s.log.calls, fmt.Sprintf("done:%d", r.Exchange))
	s.log.mu.Unlock()
}

// scriptPlanner returns a copy of its action for every request (or the
// result of pick when set) and logs calls.
type scriptPlanner struct {
	log    *scriptLog
	action *model.FaultAction
	pick   func(*interpose.Request) *model.FaultAction
}

func (p *scriptPlanner) Plan(_ context.Context, r *interpose.Request) (*model.FaultAction, error) {
	if p.log != nil {
		p.log.add(fmt.Sprintf("plan:%d", r.Exchange))
	}
	if p.pick != nil {
		return p.pick(r), nil
	}
	if p.action == nil {
		return nil, nil
	}
	a := *p.action
	return &a, nil
}

type harnessOpts struct {
	upstreamURL string
	sessions    []string
	attribution spec.Attribution
	maxBody     int64
	timeout     string
	preserveAE  bool
	headers     http.Header
	ops         []spec.Operation
	planner     interpose.FaultPlanner
	scheduler   interpose.Scheduler
	redactor    journal.Redactor
	forwarder   interpose.Forwarder
	onDiverge   func(error)
	listen      string
}

type harness struct {
	t   *testing.T
	j   *testkit.Journal
	set *Set
	up  *testUpstream
}

func newHarness(t *testing.T, o harnessOpts) *harness {
	t.Helper()
	h := &harness{t: t, j: testkit.NewJournal()}
	if o.upstreamURL == "" {
		h.up = newUpstream(t)
		o.upstreamURL = h.up.srv.URL + "/base"
	}
	if o.sessions == nil {
		o.sessions = []string{"booker#0"}
	}
	if o.redactor == nil {
		o.redactor = testkit.NopRedactor{}
	}
	if o.timeout == "" {
		o.timeout = "10s"
	}
	up := &spec.Upstream{Name: "calendar", URL: o.upstreamURL, Kind: spec.UpstreamHTTP, Timeout: spec.Duration(o.timeout),
		PreserveAcceptEncoding: o.preserveAE, Listen: o.listen}
	fw := o.forwarder
	if fw == nil {
		var err error
		fw, err = NewForwarder(up)
		if err != nil {
			t.Fatal(err)
		}
	}
	set, err := NewSet(context.Background(), interpose.SetConfig{
		Upstreams:    []interpose.UpstreamBinding{{Spec: up, Headers: o.headers, Forwarder: fw}},
		Sessions:     o.sessions,
		Proxy:        spec.ProxySpec{Attribution: o.attribution, MaxBodyBytes: o.maxBody},
		Operations:   o.ops,
		Journal:      h.j.Recorder,
		Blobs:        h.j.Blobs,
		Redactor:     o.redactor,
		Faults:       o.planner,
		Scheduler:    o.scheduler,
		OnDivergence: o.onDiverge,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.set = set.(*Set)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = h.set.Close(ctx)
	})
	return h
}

func (h *harness) base(session string) string {
	h.t.Helper()
	u, err := h.set.BaseURL(session, "calendar")
	if err != nil {
		h.t.Fatal(err)
	}
	return u
}

// clients: a fresh connection per request so that a reset or close is
// never confused with a stale pooled connection (and net/http never
// retries on our behalf).
func h1Client(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: &http.Transport{DisableKeepAlives: true, Proxy: nil},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func h2cClient(timeout time.Duration) *http.Client {
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	return &http.Client{Timeout: timeout, Transport: &http.Transport{Protocols: p, Proxy: nil},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

type proto struct {
	name   string
	client func(time.Duration) *http.Client
	major  int
}

var protos = []proto{{"http1", h1Client, 1}, {"h2c", h2cClient, 2}}

// exchangeEvents returns the request, fault and response events of an
// exchange; it waits (up to 5s) for the response to be journaled.
func (h *harness) exchangeEvents(id uint64) (req, fault, resp *journal.Event) {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		req, fault, resp = nil, nil, nil
		for _, e := range h.j.Recorder.Events() {
			if e.Exchange != id {
				continue
			}
			e := e
			switch e.Kind {
			case journal.KindHTTPRequest:
				req = &e
			case journal.KindFault:
				fault = &e
			case journal.KindHTTPResponse:
				resp = &e
			}
		}
		if resp != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if req == nil || resp == nil {
		h.t.Fatalf("exchange %d: request=%v response=%v; events: %s", id, req != nil, resp != nil, h.dump())
	}
	if req.Seq >= resp.Seq || (fault != nil && (fault.Seq <= req.Seq || fault.Seq >= resp.Seq)) {
		h.t.Fatalf("exchange %d events out of order: %s", id, h.dump())
	}
	return req, fault, resp
}

func (h *harness) blob(b *journal.Body) []byte {
	h.t.Helper()
	if b == nil {
		return nil
	}
	data, err := h.j.Blobs.Get(context.Background(), b.Digest)
	if err != nil {
		h.t.Fatal(err)
	}
	return data
}

func (h *harness) notes(code string) []journal.Note {
	var out []journal.Note
	for _, e := range h.j.Recorder.Events() {
		if e.Kind == journal.KindNote && (code == "" || e.Note.Code == code) {
			out = append(out, *e.Note)
		}
	}
	return out
}

func (h *harness) dump() string {
	var b strings.Builder
	for _, e := range h.j.Recorder.Events() {
		x, _ := json.Marshal(e)
		b.Write(x)
		b.WriteByte('\n')
	}
	return b.String()
}

func exchangeID(t *testing.T, resp *http.Response) uint64 {
	t.Helper()
	v := resp.Header.Get(interpose.HeaderExchange)
	id, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		t.Fatalf("missing %s header: %q", interpose.HeaderExchange, v)
	}
	return id
}

// drain reads a response to its end and closes it. A client that closes a
// body it has not read abandons the exchange (over HTTP/2 it resets the
// stream), and the proxy then truthfully records the response as
// client_gone. Tests that assert on a delivered response read it first.
func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}
