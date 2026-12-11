package target

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

func httpTargetFor(url string, headers map[string]string) spec.Target {
	return spec.Target{HTTP: &spec.HTTPTarget{URL: url, Headers: headers}}
}

func TestHTTPEnvelopeAndHeaders(t *testing.T) {
	var gotReq *http.Request
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotReq = r.Clone(context.Background())
		gotBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	trial, _ := newTrial(t, httpTargetFor(srv.URL+"/run/${trial.uid}", map[string]string{
		"Authorization": "Bearer ${env:CRUCIBLE_TEST_TOKEN}",
		"X-Trial":       "${trial.uid}",
	}))
	tg := mustTarget(t, trial)
	s := newSession(newSink())
	deadline := time.Date(2026, 12, 10, 16, 24, 0, 0, time.UTC)
	s.Deadline = deadline.Add(100 * 365 * 24 * time.Hour) // far in the future; envelope carries it verbatim
	out, err := tg.RunSession(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionCompleted {
		t.Fatalf("status = %s (%s)", out.Status, out.Error)
	}
	if gotReq.Method != http.MethodPost || gotReq.URL.Path != "/run/u123" {
		t.Fatalf("request = %s %s", gotReq.Method, gotReq.URL.Path)
	}
	for k, want := range map[string]string{
		"Content-Type":  "application/json",
		"Authorization": "Bearer tok-s3cret",
		"X-Trial":       "u123",
		"Traceparent":   s.TraceParent,
	} {
		if got := gotReq.Header.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}
	if !strings.HasPrefix(gotReq.Header.Get("User-Agent"), "crucible/") {
		t.Errorf("user agent = %q", gotReq.Header.Get("User-Agent"))
	}
	var env map[string]any
	dec := json.NewDecoder(bytes.NewReader(gotBody))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		t.Fatal(err)
	}
	if len(env) != 2 {
		t.Fatalf("envelope members = %v", env)
	}
	meta := env["crucible"].(map[string]any)
	want := map[string]any{
		"protocol": "1", "run": "20261210T161900Z-7f3a9c21", "scenario": "booking", "trial": json.Number("3"),
		"seed": "0x000000000000002a", "now": "2026-12-10T16:19:00Z",
		"deadline": s.Deadline.UTC().Format(time.RFC3339Nano),
	}
	for k, v := range want {
		if fmt.Sprint(meta[k]) != fmt.Sprint(v) {
			t.Errorf("crucible.%s = %v, want %v", k, meta[k], v)
		}
	}
	sess := meta["session"].(map[string]any)
	if sess["key"] != "booker#0" || sess["name"] != "booker" || fmt.Sprint(sess["replica"]) != "0" {
		t.Errorf("session = %v", sess)
	}
	if ups := meta["upstreams"].(map[string]any); ups["calendar"] != "http://127.0.0.1:18999" {
		t.Errorf("upstreams = %v", ups)
	}
	if in := env["input"].(map[string]any); in["user"] != "ada" || fmt.Sprint(in["n"]) != "2" {
		t.Errorf("input = %v", in)
	}
}

func TestHTTPSuccessResultClaimsAndOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{
		  "output": {"reply": "Booked", "slots": [1, 2.5]},
		  "status": "completed",
		  "claims": [
		    {"outcome": "pending", "summary": "looking"},
		    {"outcome": "success", "summary": "booked", "final": true,
		     "effects": [{"kind": "create", "resource": "event", "id": "evt_1", "attributes": {"n": 3}}],
		     "data": {"k": "v"}}
		  ]}`))
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	tg := mustTarget(t, trial)
	sink := newSink()
	out, err := tg.RunSession(context.Background(), newSession(sink))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionCompleted || out.Error != "" {
		t.Fatalf("outcome = %+v", out)
	}
	claims := sink.all()
	if len(claims) != 2 || claims[0].Summary != "looking" || claims[1].Summary != "booked" {
		t.Fatalf("claims delivered out of order or missing: %+v", claims)
	}
	for _, c := range claims {
		if c.Source != "http" || c.Session != "booker#0" {
			t.Errorf("claim %+v lacks source/session", c)
		}
	}
	c := claims[1]
	if !c.Final || c.Outcome != model.ClaimSuccess || len(c.Effects) != 1 || c.Effects[0].ID != "evt_1" || c.Effects[0].Attributes["n"] != int64(3) || c.Data["k"] != "v" {
		t.Fatalf("claim = %+v", c)
	}
	if len(out.Claims) != 2 || out.FinalClaim().Summary != "booked" {
		t.Fatalf("outcome claims = %+v", out.Claims)
	}
	if string(out.Output) != `{"reply":"Booked","slots":[1,2.5]}` {
		t.Fatalf("output = %s", out.Output)
	}
	m := out.OutputJSON.(map[string]any)
	if m["reply"] != "Booked" || m["slots"].([]any)[0] != int64(1) || m["slots"].([]any)[1] != 2.5 {
		t.Fatalf("outputJSON = %#v", out.OutputJSON)
	}
	if out.ExitCode != nil {
		t.Fatalf("HTTP sessions have no exit code")
	}
}

func TestHTTPStringOutputAndStatusFailed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"output": "I could not do it", "status": "failed"}`))
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionFailed || string(out.Output) != "I could not do it" || out.OutputJSON != nil {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestHTTPEmptyBodyIsCompleted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
	if err != nil || out.Status != model.SessionCompleted || len(out.Output) != 0 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

func TestHTTPNon2xxIsAFailedSessionWithBodyAsOutput(t *testing.T) {
	for _, code := range []int{400, 404, 500, 503} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code)
				_, _ = w.Write([]byte(`{"error":"model overloaded","claims":[{"outcome":"success"}]}`))
			}))
			defer srv.Close()
			trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
			sink := newSink()
			out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
			if err != nil {
				t.Fatalf("a 5xx from the agent is an agent failure, not an adapter error: %v", err)
			}
			if out.Status != model.SessionFailed || !strings.Contains(out.Error, fmt.Sprint(code)) {
				t.Fatalf("outcome = %+v", out)
			}
			if !strings.Contains(string(out.Output), "model overloaded") {
				t.Fatalf("output = %s", out.Output)
			}
			if len(sink.all()) != 0 || len(out.Claims) != 0 {
				t.Fatal("claims in an error body must not be trusted")
			}
		})
	}
}

func TestHTTPRedirectIsNotFollowed(t *testing.T) {
	var hits int
	var mu sync.Mutex
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, map[string]string{"X-Api-Key": "${env:CRUCIBLE_TEST_TOKEN}"}))
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
	if err != nil || out.Status != model.SessionFailed || !strings.Contains(out.Error, "307") {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits != 0 {
		t.Fatal("redirect was followed, forwarding configured credentials to another host")
	}
}

func TestHTTPConnectionRefusedIsAnAdapterError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // nothing listens here now
	trial, _ := newTrial(t, httpTargetFor("http://"+addr+"/run?key=${env:CRUCIBLE_TEST_TOKEN}", nil))
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
	wantKind(t, err, errs.KindTarget)
	if out != nil {
		t.Fatalf("an unreachable target yields no outcome, got %+v", out)
	}
	if strings.Contains(err.Error(), "tok-s3cret") {
		t.Fatalf("resolved secret leaked into the error: %v", err)
	}
	if !strings.Contains(err.Error(), "refused") {
		t.Fatalf("error should say the connection was refused: %v", err)
	}
}

func TestHTTPDeadlineIsSessionTimeout(t *testing.T) {
	release := make(chan struct{})
	canceled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// net/http only notices a closed client connection once the request
		// body has been consumed.
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	s := newSession(newSink())
	s.Deadline = time.Now().Add(300 * time.Millisecond)
	start := time.Now()
	out, err := mustTarget(t, trial).RunSession(context.Background(), s)
	if err != nil {
		t.Fatalf("a deadline is a session timeout, not an adapter error: %v", err)
	}
	if out.Status != model.SessionTimeout {
		t.Fatalf("status = %s", out.Status)
	}
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("took %v", el)
	}
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("the agent's request context was not cancelled")
	}
}

func TestHTTPConfiguredTimeoutAlsoBounds(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer srv.Close()
	tgt := httpTargetFor(srv.URL, nil)
	tgt.HTTP.Timeout = "200ms"
	trial, _ := newTrial(t, tgt)
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
	if err != nil || out.Status != model.SessionTimeout {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

func TestHTTPCancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(150 * time.Millisecond); cancel() }()
	out, err := mustTarget(t, trial).RunSession(ctx, newSession(newSink()))
	if err != nil || out.Status != model.SessionCancelled {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

func TestHTTPProtocolViolationsAreAdapterErrors(t *testing.T) {
	cases := map[string]string{
		"not JSON":       `Booked!`,
		"unknown member": `{"outcome":"success"}`,
		"array":          `[1,2]`,
		"trailing data":  `{} {}`,
		"bad status":     `{"status":"maybe"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
			defer srv.Close()
			trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
			out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
			wantKind(t, err, errs.KindTarget)
			if out != nil {
				t.Fatalf("unexpected outcome %+v", out)
			}
		})
	}
}

func TestHTTPInvalidClaimsBecomeASessionError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"claims":[
		  {"outcome":"success","summary":"ok one"},
		  {"outcome":"done"},
		  {"outcome":"success","effects":[{"kind":"explode"}]},
		  {"outcome":"success","effect":[]},
		  {"summary":"no outcome"},
		  "just a string",
		  {"outcome":"failure","summary":"ok two"}]}`))
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	sink := newSink()
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionFailed {
		t.Fatalf("a session with invalid claims must not be reported as completed: %+v", out)
	}
	for _, want := range []string{`claim #2`, `"done" is not one of`, `claim #3`, `kind "explode"`, `claim #4`, `claim #5`, `"outcome" is required`, `claim #6`} {
		if !strings.Contains(out.Error, want) {
			t.Errorf("error lacks %q: %s", want, out.Error)
		}
	}
	got := sink.all()
	if len(got) != 2 || got[0].Summary != "ok one" || got[1].Summary != "ok two" {
		t.Fatalf("valid claims must still be delivered in order: %+v", got)
	}
}

func TestHTTPSinkFailureIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"claims":[{"outcome":"success"}]}`))
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	sink := newSink()
	sink.err = fmt.Errorf("disk full")
	_, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
	wantKind(t, err, errs.KindStore)
}

func TestHTTPRedactsOutputAndClaims(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"output":{"echo":"key SECRET-VALUE-123"},
		  "claims":[{"outcome":"success","summary":"used SECRET-VALUE-123","data":{"t":"SECRET-VALUE-123"},
		            "effects":[{"kind":"action","attributes":{"a":"SECRET-VALUE-123"}}]}]}`))
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	trial.Redactor = secretRedactor{"SECRET-VALUE-123"}
	sink := newSink()
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
	if err != nil {
		t.Fatal(err)
	}
	dump, _ := json.Marshal([]any{out, sink.all()})
	if strings.Contains(string(dump), "SECRET-VALUE-123") {
		t.Fatalf("secret reached the outcome or the claim sink: %s", dump)
	}
	if !strings.Contains(string(out.Output), "[REDACTED]") {
		t.Fatalf("output = %s", out.Output)
	}
}

func TestHTTPConcurrentSessions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env struct {
			Crucible struct {
				Session struct{ Key string }
			}
		}
		_ = json.NewDecoder(r.Body).Decode(&env)
		time.Sleep(20 * time.Millisecond)
		_, _ = fmt.Fprintf(w, `{"output":%q,"claims":[{"outcome":"success","summary":%q}]}`, env.Crucible.Session.Key, env.Crucible.Session.Key)
	}))
	defer srv.Close()
	trial, _ := newTrial(t, httpTargetFor(srv.URL, nil))
	tg := mustTarget(t, trial)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("s#%d", i)
			s := newSession(nil)
			sink := newSink()
			s.Claims, s.Key = sink, key
			out, err := tg.RunSession(context.Background(), s)
			if err != nil || string(out.Output) != key || sink.all()[0].Summary != key || sink.all()[0].Session != key {
				t.Errorf("session %s: out=%+v err=%v", key, out, err)
			}
		}()
	}
	wg.Wait()
}

func TestNewSelectsAndValidates(t *testing.T) {
	trial, _ := newTrial(t, spec.Target{})
	_, err := New(context.Background(), trial)
	wantKind(t, err, errs.KindInvalidSpec)
	both := spec.Target{HTTP: &spec.HTTPTarget{URL: "http://x"}, Subprocess: &spec.SubprocessTarget{Command: []string{"x"}}}
	trial, _ = newTrial(t, both)
	_, err = New(context.Background(), trial)
	wantKind(t, err, errs.KindInvalidSpec)

	trial, _ = newTrial(t, httpTargetFor("http://x", map[string]string{"A": "${env:CRUCIBLE_TEST_UNSET}"}))
	_, err = New(context.Background(), trial)
	wantKind(t, err, errs.KindConfig)
	if !strings.Contains(err.Error(), "CRUCIBLE_TEST_UNSET") {
		t.Fatalf("missing secret must be named: %v", err)
	}
	trial, _ = newTrial(t, httpTargetFor("http://x/${session.key}", nil))
	_, err = New(context.Background(), trial)
	wantKind(t, err, errs.KindInvalidSpec)

	trial, _ = newTrial(t, httpTargetFor("http://x", nil))
	trial.Redactor = nil
	_, err = New(context.Background(), trial)
	wantKind(t, err, errs.KindInternal)

	var _ core.TargetFactory = New
}

// Only secret references written in the environment's target fields are
// resolved (the redactor registers exactly those). A template whose value
// carries a reference, for example a scenario variable set to
// ${env:CRUCIBLE_TEST_TOKEN}, is refused rather than resolved behind the
// redactor's back.
func TestTargetResolvesOnlySecretsWrittenInTheEnvironment(t *testing.T) {
	for name, tgt := range map[string]spec.Target{
		"http header":     httpTargetFor("http://x", map[string]string{"X-Key": "${vars.tok}"}),
		"http url":        httpTargetFor("http://x/${vars.tok}", nil),
		"subprocess env":  {Subprocess: &spec.SubprocessTarget{Command: []string{"agent"}, Env: map[string]string{"KEY": "${vars.tok}"}}},
		"environment var": httpTargetFor("http://x", map[string]string{"X-Key": "${environment.tok}"}),
	} {
		t.Run(name, func(t *testing.T) {
			trial, _ := newTrial(t, tgt)
			trial.Vars["vars"] = map[string]string{"tok": "${env:CRUCIBLE_TEST_TOKEN}"}
			trial.Vars["environment"]["tok"] = "${env:CRUCIBLE_TEST_TOKEN}"
			_, err := New(context.Background(), trial)
			wantKind(t, err, errs.KindInvalidSpec)
			if strings.Contains(err.Error(), "tok-s3cret") || !strings.Contains(err.Error(), "secret reference") {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

// The http target is reached directly: an HTTP_PROXY in Crucible's
// environment must not receive the session input and configured headers.
func TestHTTPTargetIgnoresProxyEnvironment(t *testing.T) {
	trial, _ := newTrial(t, httpTargetFor("http://agent.test:8080/run", nil))
	ht, ok := mustTarget(t, trial).(*httpTarget)
	if !ok {
		t.Fatal("not an http target")
	}
	tr, ok := ht.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T", ht.client.Transport)
	}
	if tr.Proxy != nil {
		t.Fatal("http target consults a proxy function; it must connect directly")
	}
}
