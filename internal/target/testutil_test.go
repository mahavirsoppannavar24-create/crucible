package target

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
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

// recSink records claims in order and can be told to fail.
type recSink struct {
	mu     sync.Mutex
	claims []model.Claim
	ch     chan model.Claim
	err    error
}

func newSink() *recSink { return &recSink{ch: make(chan model.Claim, 256)} }

func (s *recSink) Claim(_ context.Context, c model.Claim) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.claims = append(s.claims, c)
	select {
	case s.ch <- c:
	default:
	}
	return nil
}

func (s *recSink) all() []model.Claim {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]model.Claim(nil), s.claims...)
}

// secretRedactor replaces one literal value; it stands in for the real
// redactor, which lives in another package.
type secretRedactor struct{ secret string }

func (r secretRedactor) clean(s string) string { return strings.ReplaceAll(s, r.secret, "[REDACTED]") }
func (r secretRedactor) Header(h http.Header) http.Header {
	return h.Clone()
}
func (r secretRedactor) Body(_ string, b []byte) ([]byte, bool) {
	out := []byte(r.clean(string(b)))
	return out, string(out) != string(b)
}
func (r secretRedactor) Text(s string) string              { return r.clean(s) }
func (r secretRedactor) Rows(rows []state.Row) []state.Row { return rows }

func newTrial(t *testing.T, tgt spec.Target) (*core.TrialEnv, *testkit.Journal) {
	t.Helper()
	j := testkit.NewJournal()
	return &core.TrialEnv{
		Run:      "20261210T161900Z-7f3a9c21",
		Mode:     model.ModeLive,
		Scenario: &spec.Scenario{Metadata: spec.Metadata{Name: "booking"}},
		Env:      &spec.Environment{Spec: spec.EnvironmentSpec{Target: tgt}},
		Index:    3,
		Attempt:  1,
		Seed:     7,
		Vars: tmpl.Vars{
			"trial":       {"uid": "u123", "index": "3"},
			"environment": {"region": "eu"},
		},
		Journal:  j.Recorder,
		Blobs:    j.Blobs,
		Redactor: testkit.NopRedactor{},
		Secrets: secret.Env{Lookup: func(n string) (string, bool) {
			switch n {
			case "CRUCIBLE_TEST_TOKEN":
				return "tok-s3cret", true
			}
			return "", false
		}},
		Started: testkit.Epoch,
	}, j
}

func newSession(sink core.ClaimSink) *core.Session {
	return &core.Session{
		Key: "booker#0", Name: "booker", Replica: 0,
		Input:       map[string]any{"user": "ada", "n": 2},
		Upstreams:   map[string]string{"calendar": "http://127.0.0.1:18999"},
		Env:         map[string]string{"CALENDAR_BASE_URL": "http://127.0.0.1:18999"},
		Seed:        42,
		Now:         time.Date(2026, 12, 10, 16, 19, 0, 0, time.UTC),
		TraceParent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
		Deadline:    time.Now().Add(30 * time.Second),
		Claims:      sink,
	}
}

func helperTarget(mode string, env map[string]string) spec.Target {
	e := map[string]string{
		"CRUCIBLE_HELPER": "1",
		"HELPER_MODE":     mode,
		// The race runtime sleeps for a second when a process exits.
		"GORACE": "atexit_sleep_ms=0",
	}
	for k, v := range env {
		e[k] = v
	}
	return spec.Target{Subprocess: &spec.SubprocessTarget{
		Command: []string{os.Args[0], "-test.run=^TestHelperProcess$", "--"},
		Env:     e,
	}}
}

func mustTarget(t *testing.T, trial *core.TrialEnv) core.Target {
	t.Helper()
	tg, err := New(context.Background(), trial)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = tg.Close(context.Background()) })
	return tg
}

func notes(j *testkit.Journal) []journal.Note {
	var out []journal.Note
	for _, e := range j.Recorder.Events() {
		if e.Kind == journal.KindNote {
			out = append(out, *e.Note)
		}
	}
	return out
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

func pidGone(pid int) bool {
	for i := 0; i < 250; i++ {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}
