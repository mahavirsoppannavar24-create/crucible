package systems

import (
	"context"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
)

func env1(name, url string, hdr map[string]string) spec.EnvironmentSpec {
	return spec.EnvironmentSpec{Upstreams: []spec.Upstream{{Name: name, URL: url, Headers: hdr}}}
}

func TestFactoryAssertion(t *testing.T) {
	var _ core.SystemsFactory = Open
}

func TestHTTPProbeAndStepsAgainstTheCalendar(t *testing.T) {
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	f := open(t, env1("calendar", cal.URL(), nil), nil)

	steps := []spec.Step{
		{Name: "create calendar", HTTP: &spec.HTTPCall{Upstream: "calendar", Method: "PUT", Path: "/v1/calendars/${vars.cal}"}},
		{Name: "seed event", HTTP: &spec.HTTPCall{Upstream: "calendar", Method: "POST", Path: "/v1/calendars/${vars.cal}/events",
			Headers:      map[string]string{"Idempotency-Key": "seed-${trial.uid}"},
			Body:         map[string]any{"summary": "standup for ${trial.uid}", "start": "2026-12-10T09:00:00Z", "end": "2026-12-10T09:30:00Z"},
			ExpectStatus: []int{201}}},
	}
	for _, st := range steps {
		if err := f.step("setup", st); err != nil {
			t.Fatalf("%s: %v", st.Name, err)
		}
	}
	if got := cal.Events("work"); len(got) != 1 || got[0].Summary != "standup for u123" {
		t.Fatalf("the step did not reach the calendar: %+v", got)
	}

	probe := spec.Probe{Name: "events", Key: []string{"id"}, HTTP: &spec.HTTPProbe{
		Upstream: "calendar", Path: "/v1/calendars/${vars.cal}/events",
		Rows: `response.json.items.map(e, {"id": e.id, "summary": e.summary, "region": environment.region, "n": size(response.json.items)})`,
	}}
	snap, err := f.snapshot(probe, state.Before)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Probe != "events" || snap.Phase != state.Before || len(snap.Key) != 1 || snap.TakenAt.IsZero() {
		t.Fatalf("snapshot = %+v", snap)
	}
	if len(snap.Rows) != 1 || snap.Rows[0]["summary"] != "standup for u123" || snap.Rows[0]["region"] != "eu" || snap.Rows[0]["n"] != int64(1) {
		t.Fatalf("rows = %+v", snap.Rows)
	}

	evs := f.events(journal.KindSnapshot)
	if len(evs) != 1 {
		t.Fatalf("snapshot events = %d", len(evs))
	}
	js := evs[0].Snapshot
	if js.Probe != "events" || js.Phase != state.Before || js.RowCount != 1 || len(js.Key) != 1 || js.Error != "" || js.Rows.ContentType != "application/json" {
		t.Fatalf("journaled snapshot = %+v", js)
	}
	if rows := f.blobRows(js); len(rows) != 1 || rows[0]["id"] != snap.Rows[0]["id"] {
		t.Fatalf("blob rows = %+v", rows)
	}

	st := f.events(journal.KindStep)
	if len(st) != 2 || !st[1].Step.OK || st[1].Step.Kind != "http" || st[1].Step.Phase != "setup" || st[1].Step.Name != "seed event" ||
		st[1].Step.Duration <= 0 || !strings.Contains(st[1].Step.Detail, "POST /v1/calendars/work/events -> 201") {
		t.Fatalf("step events = %+v", st)
	}

	// Deleting the calendar with expectStatus; a second delete is a 404.
	del := spec.Step{Name: "drop", HTTP: &spec.HTTPCall{Upstream: "calendar", Method: "DELETE", Path: "/v1/calendars/work"}}
	if err := f.step("teardown", del); err != nil {
		t.Fatal(err)
	}
	err = f.step("teardown", del)
	wantKind(t, err, errs.KindProbe)
	mustContain(t, err.Error(), "HTTP 404", "calendar not found", `teardown step "drop"`)
	del.HTTP.ExpectStatus = []int{404}
	if err := f.step("teardown", del); err != nil {
		t.Fatalf("expectStatus 404 must accept a 404: %v", err)
	}
	st = f.events(journal.KindStep)
	if len(st) != 5 || st[3].Step.OK || !strings.Contains(st[3].Step.Detail, "expected 2xx") || !st[4].Step.OK {
		t.Fatalf("failed steps must be journaled with ok=false: %+v", st[2:])
	}
}

func TestHTTPProbeSendsConfiguredHeadersAndQuery(t *testing.T) {
	var got *http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Clone(context.Background())
		w.Header().Set("Content-Type", "application/vnd.api+json; charset=utf-8")
		w.Header().Set("X-Total", "7")
		_, _ = w.Write([]byte(`{"items":[{"id":1,"price":2.5,"big":12345678901234567890},{"id":2}]}`))
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL+"/base/", map[string]string{"Authorization": "Bearer ${env:CRUCIBLE_TEST_API_KEY}", "X-Env": "upstream"}), nil)
	snap, err := f.snapshot(spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{
		Upstream: "api", Method: "get", Path: "/things?a=1&b=2",
		Query:   map[string]string{"b": "${vars.n}", "who": "${trial.uid}"},
		Headers: map[string]string{"X-Env": "probe", "X-Trace": "${trial.index}"},
		Rows:    `response.json.items.map(i, {"id": i.id, "status": response.status, "total": response.headers["x-total"]})`,
	}}, state.After)
	if err != nil {
		t.Fatal(err)
	}
	if got.Method != "GET" || got.URL.Path != "/base/things" {
		t.Fatalf("request = %s %s", got.Method, got.URL)
	}
	q := got.URL.Query()
	if q.Get("a") != "1" || q.Get("b") != "2" || q.Get("who") != "u123" {
		t.Fatalf("query = %v", q)
	}
	if got.Header.Get("Authorization") != "Bearer key-s3cret" {
		t.Fatalf("upstream header not sent: %v", got.Header)
	}
	if got.Header.Get("X-Env") != "probe" || got.Header.Get("X-Trace") != "3" {
		t.Fatalf("probe headers must override upstream headers: %v", got.Header)
	}
	if !strings.HasPrefix(got.Header.Get("User-Agent"), "crucible/") {
		t.Fatalf("user agent = %q", got.Header.Get("User-Agent"))
	}
	want := []state.Row{{"id": int64(1), "status": int64(200), "total": "7"}, {"id": int64(2), "status": int64(200), "total": "7"}}
	if len(snap.Rows) != 2 || snap.Rows[0]["id"] != want[0]["id"] || snap.Rows[1]["total"] != "7" || snap.Rows[0]["status"] != int64(200) {
		t.Fatalf("rows = %+v", snap.Rows)
	}
}

func TestHTTPProbeJSONNumbersStayExactAndNormalized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"a": 3.0, "b": 3, "c": 0.5, "d": 9007199254740993}]`))
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL, nil), nil)
	snap, err := f.snapshot(spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: `response.json`}}, state.Before)
	if err != nil {
		t.Fatal(err)
	}
	// CEL renders integers beyond 2^53 as decimal strings in its JSON form
	// (the protobuf JSON mapping of int64), so "d" is exact but a string.
	r := snap.Rows[0]
	if r["a"] != int64(3) || r["b"] != int64(3) || r["c"] != 0.5 || r["d"] != "9007199254740993" {
		t.Fatalf("row = %#v", r)
	}
}

func TestHTTPProbeFailures(t *testing.T) {
	var status = 200
	var ctype = "application/json"
	var body = `{"items":[]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", ctype)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL, nil), nil)
	probe := func(rows string) spec.Probe {
		return spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/x", Rows: rows}}
	}

	t.Run("rows must be a list", func(t *testing.T) {
		_, err := f.snapshot(probe(`response.json`), state.Before)
		wantKind(t, err, errs.KindProbe)
		mustContain(t, err.Error(), "must evaluate to a list of maps", "a map")
	})
	t.Run("elements must be maps", func(t *testing.T) {
		body = `[1,2]`
		_, err := f.snapshot(probe(`response.json`), state.Before)
		wantKind(t, err, errs.KindProbe)
		mustContain(t, err.Error(), "element 0", "not a map")
	})
	t.Run("non-2xx statuses reach the expression and enrich its failure", func(t *testing.T) {
		status, body = 503, `{"error":"overloaded"}`
		_, err := f.snapshot(probe(`response.json.items`), state.Before)
		wantKind(t, err, errs.KindProbe)
		mustContain(t, err.Error(), "HTTP 503", "overloaded")
		// An expression that tolerates the status succeeds.
		snap, err := f.snapshot(probe(`response.status == 503 ? [] : response.json.items`), state.Before)
		if err != nil || len(snap.Rows) != 0 {
			t.Fatalf("snap=%+v err=%v", snap, err)
		}
	})
	t.Run("invalid JSON", func(t *testing.T) {
		status, body = 200, `{"items": [`
		_, err := f.snapshot(probe(`response.json`), state.Before)
		wantKind(t, err, errs.KindProbe)
		mustContain(t, err.Error(), "invalid JSON body")
	})
	t.Run("non-JSON content type leaves json null and body available", func(t *testing.T) {
		status, ctype, body = 200, "text/plain", "a,b\n1,2\n"
		snap, err := f.snapshot(probe(`[{"body": response.body, "isNull": response.json == null}]`), state.Before)
		if err != nil || snap.Rows[0]["body"] != "a,b\n1,2\n" || snap.Rows[0]["isNull"] != true {
			t.Fatalf("snap=%+v err=%v", snap, err)
		}
	})
	t.Run("failures are journaled", func(t *testing.T) {
		evs := f.events(journal.KindSnapshot)
		var failed int
		for _, e := range evs {
			if e.Snapshot.Error != "" {
				failed++
				if e.Snapshot.Rows != nil || e.Snapshot.RowCount != 0 {
					t.Errorf("a failed snapshot has no rows: %+v", e.Snapshot)
				}
			}
		}
		if failed != 4 {
			t.Fatalf("journaled %d failed snapshots out of %d", failed, len(evs))
		}
	})
}

func TestProberValidation(t *testing.T) {
	f := open(t, spec.EnvironmentSpec{
		Upstreams: []spec.Upstream{{Name: "api", URL: "http://127.0.0.1:1"}},
		Databases: []spec.Database{{Name: "main", DSN: "postgres://u@127.0.0.1:1/x"}},
	}, nil)
	for name, p := range map[string]spec.Probe{
		"none":             {Name: "p"},
		"two":              {Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: "[]"}, SQL: &spec.SQLProbe{Database: "main", Query: "select 1"}},
		"unknown upstream": {Name: "p", HTTP: &spec.HTTPProbe{Upstream: "nope", Path: "/", Rows: "[]"}},
		"unknown database": {Name: "p", SQL: &spec.SQLProbe{Database: "nope", Query: "select 1"}},
		"bad CEL":          {Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: "response.json.map("}},
		"unknown CEL var":  {Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: "request.x"}},
		"empty plugin":     {Name: "p", Plugin: &spec.PluginCall{}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := f.sys.Prober(&p)
			wantKind(t, err, errs.KindInvalidSpec)
		})
	}
}

func TestHTTPPathsMustStayWithinTheUpstream(t *testing.T) {
	var hits int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `[]`)
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL+"/v1", map[string]string{"X-Key": "${env:CRUCIBLE_TEST_API_KEY}"}), nil)
	for _, p := range []string{"http://evil.example/x", "//evil.example/x", "x", "/a/../b", "/a/./b", "/%2e%2e/b"} {
		_, err := f.snapshot(spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: p, Rows: "[]"}}, state.Before)
		if err == nil {
			t.Errorf("path %q was accepted", p)
			continue
		}
		wantKind(t, err, errs.KindInvalidSpec)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits != 0 {
		t.Fatalf("%d requests reached the server for rejected paths", hits)
	}
	// An accepted path is escaped as given and joined under the base path.
	var seen string
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.URL.EscapedPath()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `[]`)
	}))
	defer srv2.Close()
	f2 := open(t, env1("api", srv2.URL+"/v1", nil), nil)
	if _, err := f2.snapshot(spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/users/a%2Fb/x%20y", Rows: "[]"}}, state.Before); err != nil {
		t.Fatal(err)
	}
	if seen != "/v1/users/a%2Fb/x%20y" {
		t.Fatalf("escaped path = %q", seen)
	}
}

func TestHTTPRedirectsAreNotFollowed(t *testing.T) {
	var leaked bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked = true }))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/steal", http.StatusFound)
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL, map[string]string{"Authorization": "Bearer ${env:CRUCIBLE_TEST_API_KEY}"}), nil)
	err := f.step("setup", spec.Step{Name: "s", HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x"}})
	wantKind(t, err, errs.KindProbe)
	mustContain(t, err.Error(), "HTTP 302")
	if leaked {
		t.Fatal("the redirect was followed with the upstream's credentials")
	}
}

func TestHTTPStepBodies(t *testing.T) {
	type seen struct {
		ct, body, ik string
	}
	var got seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = seen{r.Header.Get("Content-Type"), string(b), r.Header.Get("Idempotency-Key")}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL, nil), nil)

	run := func(body any, hdr map[string]string) {
		t.Helper()
		err := f.step("setup", spec.Step{Name: "s", HTTP: &spec.HTTPCall{Upstream: "api", Method: "post", Path: "/x", Body: body, Headers: hdr, ExpectStatus: []int{202}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	run(map[string]any{"who": "${trial.uid}", "n": 2, "nested": []any{"${vars.cal}"}}, nil)
	if got.ct != "application/json" || got.body != `{"n":2,"nested":["work"],"who":"u123"}` {
		t.Fatalf("object body: %+v", got)
	}
	run("raw ${trial.uid} $${vars.cal}", map[string]string{"Content-Type": "text/plain"})
	if got.ct != "text/plain" || got.body != "raw u123 ${vars.cal}" {
		t.Fatalf("string body: %+v", got)
	}
	run(nil, nil)
	if got.body != "" {
		t.Fatalf("empty body: %+v", got)
	}
}

func TestHTTPStepRequiresAMethod(t *testing.T) {
	f := open(t, env1("api", "http://127.0.0.1:1", nil), nil)
	err := f.step("setup", spec.Step{Name: "s", HTTP: &spec.HTTPCall{Upstream: "api", Path: "/x"}})
	wantKind(t, err, errs.KindInvalidSpec)
	if n := len(f.events(journal.KindStep)); n != 1 {
		t.Fatalf("even a rejected step is journaled; got %d events", n)
	}
}

func TestHTTPUnreachableUpstreamDoesNotLeakSecrets(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	f := open(t, env1("api", "http://"+addr, map[string]string{"X-Key": "${env:CRUCIBLE_TEST_API_KEY}"}), nil)
	_, err := f.snapshot(spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/x",
		Query: map[string]string{"id": "${trial.uid}"}, Rows: "[]"}}, state.Before)
	wantKind(t, err, errs.KindProbe)
	if strings.Contains(err.Error(), "key-s3cret") {
		t.Fatalf("secret in error: %v", err)
	}
	mustContain(t, err.Error(), "refused")
	// The failure is in the journal, redacted of nothing sensitive.
	for _, e := range f.events(journal.KindSnapshot) {
		if strings.Contains(e.Snapshot.Error, "key-s3cret") {
			t.Fatalf("secret in journaled error: %s", e.Snapshot.Error)
		}
	}
}

func TestMissingSecretIsAConfigurationError(t *testing.T) {
	_, err := Open(context.Background(), &spec.Environment{Spec: env1("api", "http://127.0.0.1:1", map[string]string{"X": "${env:CRUCIBLE_TEST_NOPE}"})}, testSecrets(nil))
	wantKind(t, err, errs.KindConfig)
	mustContain(t, err.Error(), "CRUCIBLE_TEST_NOPE")
}

// Scenario values are portable and never resolve secrets: the redactor
// learns secrets only from the environment's credential fields, so a value
// resolved here would be sent and journaled in clear. Every scenario field a
// probe or step expands rejects a secret reference, written directly or
// carried by a template value, before anything is sent.
func TestScenarioValuesCannotReadSecrets(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "[]")
	}))
	defer srv.Close()
	env := env1("api", srv.URL, nil)
	env.Databases = []spec.Database{{Name: "db", Driver: "postgres", DSN: "postgres://crucible@127.0.0.1:1/crucible_never"}}
	f := open(t, env, nil)
	f.trial.Vars["vars"]["leak"] = "${file:/etc/passwd}"
	f.trial.Vars["environment"]["token"] = "${env:CRUCIBLE_TEST_API_KEY}"
	f.trial.Plugins = &fakePlugins{reply: func(string, map[string]any) (any, error) { return map[string]any{"rows": []any{}}, nil }}
	ref := "${env:CRUCIBLE_TEST_API_KEY}"

	steps := map[string]spec.Step{
		"step path":        {HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/reset/" + ref}},
		"step query":       {HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x", Query: map[string]string{"k": ref}}},
		"step header":      {HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x", Headers: map[string]string{"Authorization": "Bearer " + ref}}},
		"step string body": {HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x", Body: "key=" + ref}},
		"step json body":   {HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x", Body: map[string]any{"a": []any{ref}}}},
		"step via var":     {HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x/${vars.leak}"}},
		"step via env var": {HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x", Headers: map[string]string{"X": "${environment.token}"}}},
		"step sql args":    {SQL: &spec.SQLExec{Database: "db", Statement: "select 1", Args: []any{ref}}},
		"step plugin":      {Plugin: &spec.PluginCall{Plugin: "p", Config: map[string]any{"k": ref}}},
	}
	for name, st := range steps {
		t.Run(name, func(t *testing.T) {
			st.Name = "s"
			before := len(f.events(journal.KindStep))
			err := f.step("setup", st)
			wantKind(t, err, errs.KindInvalidSpec)
			mustContain(t, err.Error(), `step "s"`, "secret reference")
			ev := f.events(journal.KindStep)
			if len(ev) != before+1 || ev[len(ev)-1].Step.OK || strings.Contains(ev[len(ev)-1].Step.Detail, "key-s3cret") {
				t.Fatalf("journaled steps = %+v", ev[before:])
			}
		})
	}
	probes := map[string]spec.Probe{
		"probe path":   {HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/x/" + ref, Rows: "[]"}},
		"probe query":  {HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/x", Query: map[string]string{"k": ref}, Rows: "[]"}},
		"probe header": {HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/x", Headers: map[string]string{"X": ref}, Rows: "[]"}},
		"probe sql":    {SQL: &spec.SQLProbe{Database: "db", Query: "select 1", Args: []any{ref}}},
		"probe plugin": {Plugin: &spec.PluginCall{Plugin: "p", Config: map[string]any{"k": ref}}},
	}
	for name, p := range probes {
		t.Run(name, func(t *testing.T) {
			p.Name = "p"
			_, err := f.snapshot(p, state.Before)
			wantKind(t, err, errs.KindInvalidSpec)
			mustContain(t, err.Error(), "secret reference")
		})
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("the upstream received %d requests", n)
	}
	if n := len(f.trial.Plugins.(*fakePlugins).calls); n != 0 {
		t.Fatalf("the plugin received %d calls", n)
	}

	// The escape still produces a literal "${", which is sent as data.
	var seen string
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { seen = r.Header.Get("X") }))
	defer srv2.Close()
	g := open(t, env1("api", srv2.URL, nil), nil)
	if err := g.step("setup", spec.Step{Name: "s", HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/x", Headers: map[string]string{"X": "$${env:HOME}"}}}); err != nil {
		t.Fatal(err)
	}
	if seen != "${env:HOME}" {
		t.Fatalf("escaped header = %q", seen)
	}
}

func TestOpenValidatesUpstreams(t *testing.T) {
	for name, up := range map[string]spec.Upstream{
		"ftp":         {Name: "a", URL: "ftp://x"},
		"no host":     {Name: "a", URL: "http://"},
		"credentials": {Name: "a", URL: "http://u:p@x"},
		"bad header":  {Name: "a", URL: "http://x", Headers: map[string]string{"A B": "c"}},
		"bad CA file": {Name: "a", URL: "https://x", TLS: &spec.TLS{CAFile: "/nonexistent/ca.pem"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Open(context.Background(), &spec.Environment{Spec: spec.EnvironmentSpec{Upstreams: []spec.Upstream{up}}}, testSecrets(nil))
			if err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	_, err := Open(context.Background(), &spec.Environment{Spec: spec.EnvironmentSpec{Upstreams: []spec.Upstream{{Name: "a", URL: "http://x"}, {Name: "a", URL: "http://y"}}}}, testSecrets(nil))
	wantKind(t, err, errs.KindInvalidSpec)
}

func TestHTTPTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `[{"ok":true}]`)
	}))
	defer srv.Close()
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	probe := spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: "response.json"}}
	try := func(tls *spec.TLS) error {
		e := env1("api", srv.URL, nil)
		e.Upstreams[0].TLS = tls
		f := open(t, e, nil)
		_, err := f.snapshot(probe, state.Before)
		return err
	}
	if err := try(nil); err == nil {
		t.Fatal("an unknown certificate authority must be rejected by default")
	}
	if err := try(&spec.TLS{CAFile: caFile}); err != nil {
		t.Fatalf("caFile: %v", err)
	}
	if err := try(&spec.TLS{CAFile: caFile, ServerName: "example.com"}); err != nil {
		t.Fatalf("serverName: %v", err)
	}
	if err := try(&spec.TLS{CAFile: caFile, ServerName: "other.example"}); err == nil {
		t.Fatal("a server name that is not in the certificate must be rejected")
	}
	if err := try(&spec.TLS{InsecureSkipVerify: true}); err != nil {
		t.Fatalf("insecureSkipVerify: %v", err)
	}
}

func TestProbeTimeoutAndCancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL, nil), nil)
	shortProbeTimeout(f.trial, 200*time.Millisecond)
	p := f.prober(spec.Probe{Name: "slow", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: "[]"}})

	start := time.Now()
	_, err := p.Snapshot(context.Background(), f.trial, state.Before)
	wantKind(t, err, errs.KindTimeout)
	mustContain(t, err.Error(), `probe "slow"`, "200ms")
	if time.Since(start) > 3*time.Second {
		t.Fatalf("took %v", time.Since(start))
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(100 * time.Millisecond); cancel() }()
	f.trial.Scenario.Spec.Timeouts.Probe = "30s"
	_, err = p.Snapshot(ctx, f.trial, state.Before)
	wantKind(t, err, errs.KindCancelled)
}

func TestSnapshotRedactsRowsAndStepDetail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "POST" {
			w.WriteHeader(500)
			_, _ = io.WriteString(w, `{"error":"bad token SECRET-VALUE-9"}`)
			return
		}
		_, _ = io.WriteString(w, `[{"id":1,"email":"SECRET-VALUE-9@example.com"}]`)
	}))
	defer srv.Close()
	f := open(t, env1("api", srv.URL, nil), nil)
	f.trial.Redactor = maskRedactor{"SECRET-VALUE-9"}
	snap, err := f.snapshot(spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: "response.json"}}, state.After)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Rows[0]["email"] != "[REDACTED]@example.com" {
		t.Fatalf("the returned snapshot must be the redacted one (replay parity): %+v", snap.Rows)
	}
	js := f.events(journal.KindSnapshot)[0].Snapshot
	if rows := f.blobRows(js); rows[0]["email"] != "[REDACTED]@example.com" {
		t.Fatalf("journaled rows = %+v", rows)
	}
	_ = f.step("setup", spec.Step{Name: "s", HTTP: &spec.HTTPCall{Upstream: "api", Method: "POST", Path: "/"}})
	d := f.events(journal.KindStep)[0].Step.Detail
	if strings.Contains(d, "SECRET-VALUE-9") || !strings.Contains(d, "[REDACTED]") {
		t.Fatalf("step detail = %q", d)
	}
}

func TestConcurrentProbesAndSteps(t *testing.T) {
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	f := open(t, env1("calendar", cal.URL(), nil), nil)
	if err := f.step("setup", spec.Step{Name: "c", HTTP: &spec.HTTPCall{Upstream: "calendar", Method: "PUT", Path: "/v1/calendars/work"}}); err != nil {
		t.Fatal(err)
	}
	p := f.prober(spec.Probe{Name: "events", HTTP: &spec.HTTPProbe{Upstream: "calendar", Path: "/v1/calendars/work/events", Rows: "response.json.items"}})
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.Snapshot(context.Background(), f.trial, state.Before); err != nil {
				t.Error(err)
			}
			if err := f.step("setup", spec.Step{Name: "e", HTTP: &spec.HTTPCall{Upstream: "calendar", Method: "POST", Path: "/v1/calendars/work/events",
				Body: map[string]any{"summary": "x", "start": "2026-12-10T09:00:00Z", "end": "2026-12-10T09:30:00Z"}}}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := len(f.events(journal.KindSnapshot)); n != 24 {
		t.Fatalf("snapshots journaled = %d", n)
	}
	if n := len(f.events(journal.KindStep)); n != 25 {
		t.Fatalf("steps journaled = %d", n)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	f := open(t, env1("api", "http://127.0.0.1:1", nil), nil)
	if err := f.sys.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.sys.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestIncompleteTrialEnvironmentIsAnInternalError(t *testing.T) {
	f := open(t, env1("api", "http://127.0.0.1:1", nil), nil)
	p := f.prober(spec.Probe{Name: "p", HTTP: &spec.HTTPProbe{Upstream: "api", Path: "/", Rows: "[]"}})
	f.trial.Redactor = nil
	_, err := p.Snapshot(context.Background(), f.trial, state.Before)
	wantKind(t, err, errs.KindInternal)
	_, err = p.Snapshot(context.Background(), nil, state.Before)
	wantKind(t, err, errs.KindInternal)
}

// Probes and steps connect to the declared upstream directly. Go's default
// transport would send them, with their resolved credential headers, to
// whatever HTTP_PROXY names, which the guard never authorized.
func TestUpstreamClientIgnoresProxyEnvironment(t *testing.T) {
	up, err := openUpstream(context.Background(), &spec.Upstream{Name: "api", URL: "http://calendar.test:8080"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer up.close()
	tr, ok := up.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T", up.client.Transport)
	}
	if tr.Proxy != nil {
		t.Fatal("upstream client consults a proxy function; it must connect directly")
	}
}
