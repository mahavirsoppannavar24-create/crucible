package systems

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// testSecrets resolves the references the tests use.
func testSecrets(extra map[string]string) secret.Provider {
	return secret.Env{Lookup: func(n string) (string, bool) {
		if v, ok := extra[n]; ok {
			return v, true
		}
		if n == "CRUCIBLE_TEST_API_KEY" {
			return "key-s3cret", true
		}
		return "", false
	}}
}

type fixture struct {
	t     *testing.T
	sys   core.Systems
	trial *core.TrialEnv
	j     *testkit.Journal
}

func open(t *testing.T, env spec.EnvironmentSpec, secrets map[string]string) *fixture {
	t.Helper()
	sys, err := Open(context.Background(), &spec.Environment{Spec: env}, testSecrets(secrets))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = sys.Close() })
	j := testkit.NewJournal()
	return &fixture{t: t, sys: sys, j: j, trial: &core.TrialEnv{
		Run:      "20261210T161900Z-7f3a9c21",
		Mode:     model.ModeLive,
		Scenario: &spec.Scenario{Metadata: spec.Metadata{Name: "booking"}},
		Env:      &spec.Environment{Spec: env},
		Index:    3,
		Attempt:  1,
		Vars: tmpl.Vars{
			"trial":       {"uid": "u123", "index": "3"},
			"vars":        {"cal": "work", "n": "2"},
			"environment": {"region": "eu"},
		},
		Journal:  j.Recorder,
		Blobs:    j.Blobs,
		Redactor: testkit.NopRedactor{},
		Started:  testkit.Epoch,
	}}
}

func (f *fixture) prober(p spec.Probe) core.Prober {
	f.t.Helper()
	pr, err := f.sys.Prober(&p)
	if err != nil {
		f.t.Fatalf("Prober(%s): %v", p.Name, err)
	}
	return pr
}

func (f *fixture) snapshot(p spec.Probe, phase state.Phase) (state.Snapshot, error) {
	f.t.Helper()
	return f.prober(p).Snapshot(context.Background(), f.trial, phase)
}

func (f *fixture) step(phase string, st spec.Step) error {
	f.t.Helper()
	return f.sys.Steps().Run(context.Background(), f.trial, phase, &st)
}

func (f *fixture) events(kind journal.Kind) []journal.Event {
	var out []journal.Event
	for _, e := range f.j.Recorder.Events() {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

// blobRows reads back the rows of a journaled snapshot.
func (f *fixture) blobRows(s *journal.Snapshot) []state.Row {
	f.t.Helper()
	if s.Rows == nil {
		f.t.Fatalf("snapshot %s has no rows blob", s.Probe)
	}
	data, err := f.j.Blobs.Get(context.Background(), s.Rows.Digest)
	if err != nil {
		f.t.Fatal(err)
	}
	var rows []state.Row
	if err := json.Unmarshal(data, &rows); err != nil {
		f.t.Fatal(err)
	}
	return rows
}

func wantKind(t *testing.T, err error, want errs.Kind) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected an error of kind %s, got nil", want)
	}
	if got := errs.KindOf(err); got != want {
		t.Fatalf("error kind = %s, want %s: %v", got, want, err)
	}
}

func mustContain(t *testing.T, s string, subs ...string) {
	t.Helper()
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			t.Errorf("%q does not contain %q", s, sub)
		}
	}
}

// maskRedactor replaces a literal in row values and text.
type maskRedactor struct{ word string }

func (r maskRedactor) mask(s string) string             { return strings.ReplaceAll(s, r.word, "[REDACTED]") }
func (r maskRedactor) Header(h http.Header) http.Header { return h.Clone() }
func (r maskRedactor) Body(_ string, b []byte) ([]byte, bool) {
	o := []byte(r.mask(string(b)))
	return o, string(o) != string(b)
}
func (r maskRedactor) Text(s string) string { return r.mask(s) }
func (r maskRedactor) Rows(rows []state.Row) []state.Row {
	out := make([]state.Row, len(rows))
	for i, row := range rows {
		c := state.Row{}
		for k, v := range row {
			if s, ok := v.(string); ok {
				v = r.mask(s)
			}
			c[k] = v
		}
		out[i] = c
	}
	return out
}

// fakePlugins is a scripted core.PluginHost for the plugin prober and step
// tests.
type fakePlugins struct {
	mu    sync.Mutex
	calls []fakeCall
	reply func(method string, params map[string]any) (any, error)
}

type fakeCall struct {
	Plugin, Method string
	Params         map[string]any
}

func (p *fakePlugins) Call(ctx context.Context, name, method string, params any, out any) error {
	b, _ := json.Marshal(params)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	p.mu.Lock()
	p.calls = append(p.calls, fakeCall{name, method, m})
	p.mu.Unlock()
	res, err := p.reply(method, m)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	rb, _ := json.Marshal(res)
	return json.Unmarshal(rb, out)
}
func (p *fakePlugins) Notify(string, string, func([]byte)) {}
func (p *fakePlugins) Close(context.Context) error         { return nil }

func shortProbeTimeout(trial *core.TrialEnv, d time.Duration) {
	trial.Scenario.Spec.Timeouts.Probe = spec.Duration(fmt.Sprint(d))
}
