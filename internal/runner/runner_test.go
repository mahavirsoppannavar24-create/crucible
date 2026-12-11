package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/store/rundir"
)

const bookScenario = `apiVersion: crucible/v1alpha1
kind: Scenario
metadata: {name: book}
spec:
  vars:
    calendar: cal-${trial.uid}
  upstreams: [calendar]
  setup:
    - name: create-calendar
      http: {upstream: calendar, method: PUT, path: "/v1/calendars/${vars.calendar}"}
  teardown:
    - name: drop-calendar
      http: {upstream: calendar, method: DELETE, path: "/v1/calendars/${vars.calendar}", expectStatus: [204, 404]}
  sessions:
    - name: booker
      input: {calendar: "${vars.calendar}", note: "${session.key} in ${environment.region}"}
      timeout: 5s
  probes:
    - name: events
      key: [id]
      http: {upstream: calendar, path: "/v1/calendars/${vars.calendar}/events", rows: response.json.items}
  assertions:
    - name: one-event
      expr: size(delta.events.added) == 1
  trials: {count: 1}
`

// variant applies textual replacements to the booking scenario.
func variant(pairs ...string) string {
	s := bookScenario
	for i := 0; i < len(pairs); i += 2 {
		if !strings.Contains(s, pairs[i]) {
			panic("variant: " + pairs[i] + " not found")
		}
		s = strings.Replace(s, pairs[i], pairs[i+1], 1)
	}
	return s
}

func newStore(t *testing.T) *rundir.Store {
	t.Helper()
	s, err := rundir.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (h *harness) plan(st store.Store, scs ...*spec.Scenario) Plan {
	return Plan{Env: h.env, Scenarios: scs, Bundle: h.bundle(scs...), Seed: 0x5eed, Store: st, Actor: "test"}
}

// runOne runs a single-scenario plan and returns the outcome and the trial
// results of the scenario.
func (h *harness) runOne(ctx context.Context, yaml string) (*Outcome, *rundir.Store, error) {
	h.t.Helper()
	st := newStore(h.t)
	out, err := h.runner(Options{}).Run(ctx, h.plan(st, h.scenario(yaml)))
	return out, st, err
}

func onlyTrial(t *testing.T, out *Outcome) model.TrialResult {
	t.Helper()
	if out == nil || len(out.Trials["book"]) != 1 {
		t.Fatalf("want exactly one trial, got %+v", out)
	}
	return out.Trials["book"][0]
}

// verifyJournal checks the journal invariants of a recorded trial and
// returns its events: the chain verifies, its head is the recorded head,
// it starts with trial.started and ends with trial.finished carrying the
// verdict, and the run directory copy equals the journal blob.
func verifyJournal(t *testing.T, st store.Reader, res model.TrialResult) []journal.Event {
	t.Helper()
	data, err := st.Blobs().Get(context.Background(), res.JournalBlob)
	if err != nil {
		t.Fatalf("journal blob: %v", err)
	}
	events, head, err := journal.ReadAll(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("journal does not verify: %v", err)
	}
	if journal.HeadString(head) != res.JournalHead {
		t.Fatalf("journal head %s, result records %s", journal.HeadString(head), res.JournalHead)
	}
	if events[0].Kind != journal.KindTrialStarted {
		t.Fatalf("first event is %s", events[0].Kind)
	}
	last := events[len(events)-1]
	if last.Kind != journal.KindTrialFinished || last.TrialEnd.Verdict != res.Verdict || last.TrialEnd.Reason != res.Reason {
		t.Fatalf("last event = %+v, result verdict %s %q", last, res.Verdict, res.Reason)
	}
	if rs, ok := st.(*rundir.Store); ok && rs.RunID() == res.Run {
		onDisk, err := os.ReadFile(filepath.Join(rs.Dir(), "scenarios", res.Scenario, "trials", fmt.Sprint(res.Index), "journal.jsonl"))
		if err != nil || !bytes.Equal(onDisk, data) {
			t.Fatalf("run directory journal differs from the journal blob (%v)", err)
		}
	}
	return events
}

func kinds(events []journal.Event) []string {
	var out []string
	for _, e := range events {
		k := string(e.Kind)
		switch {
		case e.Step != nil:
			k += ":" + e.Step.Phase
		case e.Snapshot != nil:
			k += ":" + string(e.Snapshot.Phase)
		}
		out = append(out, k)
	}
	return out
}

func indexOf(ks []string, k string) int { return slices.Index(ks, k) }

func TestFullTrialJournalOrder(t *testing.T) {
	h := newHarness(t)
	out, st, err := h.runOne(context.Background(), bookScenario)
	if err != nil {
		t.Fatal(err)
	}
	res := onlyTrial(t, out)
	if res.Verdict != model.VerdictPass {
		t.Fatalf("verdict %s: %s (%s)", res.Verdict, res.Reason, res.Error)
	}
	events := verifyJournal(t, st, res)
	ks := kinds(events)
	var runnerOrder []string
	for _, k := range ks {
		if !strings.HasPrefix(k, "http.") {
			runnerOrder = append(runnerOrder, k)
		}
	}
	want := []string{"trial.started", "step:setup", "probe.snapshot:before", "session.started", "claim",
		"session.finished", "probe.snapshot:after", "step:teardown", "trial.finished"}
	if !slices.Equal(runnerOrder, want) {
		t.Fatalf("event order\n got %v\nwant %v", runnerOrder, want)
	}
	// Proxy events sit inside the session, and the exchange completed
	// before the after-probe (quiesce).
	req, resp := indexOf(ks, "http.request"), indexOf(ks, "http.response")
	if req < indexOf(ks, "session.started") || req > indexOf(ks, "session.finished") || resp > indexOf(ks, "probe.snapshot:after") {
		t.Fatalf("proxy events out of place: %v", ks)
	}
	// The claim reported through the sink and returned in the outcome is
	// journaled once, and is the session's final claim.
	if len(res.Sessions) != 1 || res.Sessions[0].FinalClaim == nil || res.Sessions[0].FinalClaim.Seq == 0 ||
		res.Sessions[0].FinalClaim.Source != "http" || res.Sessions[0].Status != model.SessionCompleted {
		t.Fatalf("sessions = %+v", res.Sessions)
	}
	if res.Run != out.Run.ID || res.Attempt != 1 || res.Seed != seed.Trial(0x5eed, "book", 0) || res.Started.IsZero() {
		t.Fatalf("result identity = %+v", res)
	}
	// The trial namespaced its calendar with trial.uid.
	cal := "cal-" + seed.UID(res.Seed)
	if h.sessions[0].Input["calendar"] != cal || h.sessions[0].Input["note"] != "booker#0 in test-region" {
		t.Fatalf("templated input = %v", h.sessions[0].Input)
	}
	recorded, err := st.ListTrials(context.Background(), out.Run.ID, "book")
	if err != nil || len(recorded) != 1 || recorded[0].JournalHead != res.JournalHead {
		t.Fatalf("store has %v, %v", recorded, err)
	}
}

func TestVerdictSetupFailureIsError(t *testing.T) {
	h := newHarness(t)
	out, st, err := h.runOne(context.Background(), variant(
		`- name: create-calendar
      http: {upstream: calendar, method: PUT, path: "/v1/calendars/${vars.calendar}"}`,
		`- name: break
      http: {upstream: calendar, method: DELETE, path: "/v1/calendars/missing-${trial.uid}"}`))
	if err != nil {
		t.Fatal(err)
	}
	res := onlyTrial(t, out)
	if res.Verdict != model.VerdictError || !strings.Contains(res.Reason, "setup step break failed") {
		t.Fatalf("verdict %s %q", res.Verdict, res.Reason)
	}
	ks := kinds(verifyJournal(t, st, res))
	if indexOf(ks, "session.started") >= 0 || indexOf(ks, "probe.snapshot:before") >= 0 {
		t.Fatalf("trial continued after setup failure: %v", ks)
	}
	if td := indexOf(ks, "step:teardown"); td < 0 || td != len(ks)-2 {
		t.Fatalf("teardown not journaled before trial.finished: %v", ks)
	}
	if out.Scenarios["book"].Errors != 1 {
		t.Fatalf("scenario outcome %+v", out.Scenarios["book"])
	}
}

func TestVerdictProbeFailureIsError(t *testing.T) {
	h := newHarness(t)
	out, st, err := h.runOne(context.Background(), variant(
		`path: "/v1/calendars/${vars.calendar}/events"`, `path: "/v1/calendars/missing/events"`))
	if err != nil {
		t.Fatal(err)
	}
	res := onlyTrial(t, out)
	if res.Verdict != model.VerdictError || !strings.Contains(res.Reason, "probe events (before) failed") {
		t.Fatalf("verdict %s %q", res.Verdict, res.Reason)
	}
	events := verifyJournal(t, st, res)
	var snapErr string
	for _, e := range events {
		if e.Kind == journal.KindSnapshot {
			snapErr = e.Snapshot.Error
		}
		if e.Kind == journal.KindSessionStarted {
			t.Fatal("sessions ran after a failed probe")
		}
	}
	if !strings.Contains(snapErr, "status 404") {
		t.Fatalf("snapshot error not journaled: %q", snapErr)
	}
}

func TestVerdictTargetErrorIsError(t *testing.T) {
	h := newHarness(t)
	h.setScript(func(context.Context, *core.Session) (*model.SessionOutcome, error) {
		return nil, errs.New(errs.KindTarget, "test.target", "connection refused")
	})
	out, st, err := h.runOne(context.Background(), bookScenario)
	if err != nil {
		t.Fatal(err)
	}
	res := onlyTrial(t, out)
	if res.Verdict != model.VerdictError || !strings.Contains(res.Reason, "target could not drive session booker#0") ||
		!strings.Contains(res.Error, "connection refused") {
		t.Fatalf("verdict %s %q %q", res.Verdict, res.Reason, res.Error)
	}
	ks := kinds(verifyJournal(t, st, res))
	if indexOf(ks, "session.finished") < 0 || indexOf(ks, "step:teardown") < 0 || indexOf(ks, "probe.snapshot:after") >= 0 {
		t.Fatalf("events %v", ks)
	}
}

func TestVerdictAssertionFailureIsFail(t *testing.T) {
	noBooking := func(context.Context, *core.Session) (*model.SessionOutcome, error) {
		return &model.SessionOutcome{Status: model.SessionCompleted}, nil
	}
	t.Run("failed", func(t *testing.T) {
		h := newHarness(t)
		h.setScript(noBooking)
		out, st, err := h.runOne(context.Background(), variant("expr: size(delta.events.added) == 1",
			"expr: size(delta.events.added) == 1\n      message: expected one event"))
		if err != nil {
			t.Fatal(err)
		}
		res := onlyTrial(t, out)
		if res.Verdict != model.VerdictFail || res.Reason != "assertion one-event failed: expected one event" {
			t.Fatalf("verdict %s %q", res.Verdict, res.Reason)
		}
		if sig := res.FailureSignature(); !slices.Equal(sig, []string{"assert:one-event"}) {
			t.Fatalf("signature %v", sig)
		}
		ks := kinds(verifyJournal(t, st, res))
		if indexOf(ks, "step:teardown") != len(ks)-2 {
			t.Fatalf("teardown must precede trial.finished: %v", ks)
		}
	})
	t.Run("errored", func(t *testing.T) {
		h := newHarness(t)
		h.asserts["one-event"] = func(*core.EvalInput) (bool, error) { return true, errors.New("no such key: events") }
		out, _, err := h.runOne(context.Background(), bookScenario)
		if err != nil {
			t.Fatal(err)
		}
		if res := onlyTrial(t, out); res.Verdict != model.VerdictFail || !strings.Contains(res.Reason, "errored: no such key") {
			t.Fatalf("verdict %s %q", res.Verdict, res.Reason)
		}
	})
	t.Run("warning severity never fails", func(t *testing.T) {
		h := newHarness(t)
		h.setScript(noBooking)
		out, _, err := h.runOne(context.Background(), variant("expr: size(delta.events.added) == 1",
			"expr: size(delta.events.added) == 1\n      severity: warning"))
		if err != nil {
			t.Fatal(err)
		}
		if res := onlyTrial(t, out); res.Verdict != model.VerdictPass || res.Assertions[0].Passed {
			t.Fatalf("verdict %s, assertions %+v", res.Verdict, res.Assertions)
		}
	})
}

func TestVerdictErrorSeverityFindingIsFail(t *testing.T) {
	for _, tc := range []struct {
		sev  spec.Severity
		want model.Verdict
	}{{spec.SeverityError, model.VerdictFail}, {spec.SeverityWarning, model.VerdictPass}} {
		t.Run(string(tc.sev), func(t *testing.T) {
			h := newHarness(t)
			h.findings = func(in *core.EvalInput) []model.Finding {
				return []model.Finding{{Analyzer: "duplicate-write", Severity: tc.sev, Session: "booker#0", Message: "two committed creates"}}
			}
			out, _, err := h.runOne(context.Background(), bookScenario)
			if err != nil {
				t.Fatal(err)
			}
			res := onlyTrial(t, out)
			if res.Verdict != tc.want || len(res.Findings) != 1 {
				t.Fatalf("verdict %s %q findings %v", res.Verdict, res.Reason, res.Findings)
			}
			if tc.want == model.VerdictFail && res.Reason != "analyzer duplicate-write: two committed creates" {
				t.Fatalf("reason %q", res.Reason)
			}
		})
	}
}

func TestVerdictSessionTimeoutIsFail(t *testing.T) {
	for name, script := range map[string]sessionScript{
		// The adapter reports the timeout itself.
		"adapter reports timeout": func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
			<-ctx.Done()
			return &model.SessionOutcome{Status: model.SessionTimeout}, nil
		},
		// The adapter reports its context ending as cancelled; the runner
		// knows it was the session deadline.
		"adapter reports cancelled": func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
			<-ctx.Done()
			return &model.SessionOutcome{Status: model.SessionCancelled}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.setScript(script)
			h.asserts["one-event"] = func(*core.EvalInput) (bool, error) { return true, nil }
			out, st, err := h.runOne(context.Background(), variant("timeout: 5s", "timeout: 100ms"))
			if err != nil {
				t.Fatal(err)
			}
			res := onlyTrial(t, out)
			if res.Verdict != model.VerdictFail || res.Reason != "session booker#0 timed out" || res.Sessions[0].Status != model.SessionTimeout {
				t.Fatalf("verdict %s %q %+v", res.Verdict, res.Reason, res.Sessions)
			}
			verifyJournal(t, st, res)
		})
	}
	t.Run("crashed", func(t *testing.T) {
		h := newHarness(t)
		h.asserts["one-event"] = func(*core.EvalInput) (bool, error) { return true, nil }
		h.setScript(func(context.Context, *core.Session) (*model.SessionOutcome, error) {
			code := -1
			return &model.SessionOutcome{Status: model.SessionCrashed, ExitCode: &code, Error: "killed by signal"}, nil
		})
		out, _, err := h.runOne(context.Background(), bookScenario)
		if err != nil {
			t.Fatal(err)
		}
		if res := onlyTrial(t, out); res.Verdict != model.VerdictFail || res.Reason != "session booker#0 crashed" {
			t.Fatalf("verdict %s %q", res.Verdict, res.Reason)
		}
	})
}

func TestVerdictCancellationRunsTeardown(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan string, 1)
	h.setScript(func(sctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
		started <- s.Input["calendar"].(string)
		<-sctx.Done()
		return nil, sctx.Err()
	})
	var cal string
	go func() {
		cal = <-started
		cancel()
	}()
	out, st, err := h.runOne(ctx, bookScenario)
	if !errs.Is(err, errs.KindCancelled) {
		t.Fatalf("Run error = %v, want cancelled", err)
	}
	res := onlyTrial(t, out)
	if res.Verdict != model.VerdictCancelled {
		t.Fatalf("verdict %s %q", res.Verdict, res.Reason)
	}
	events := verifyJournal(t, st, res)
	ks := kinds(events)
	if td := indexOf(ks, "step:teardown"); td < 0 || td != len(ks)-2 || !events[td].Step.OK {
		t.Fatalf("teardown did not run before trial.finished: %v", ks)
	}
	// Teardown really removed the calendar from the system of record.
	resp, err := http.Get(h.cal.URL() + "/v1/calendars/" + cal + "/events")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("calendar still exists after teardown (status %d)", resp.StatusCode)
	}
	run, err := st.GetRun(context.Background(), out.Run.ID)
	if err != nil || run.State != model.RunCancelled || run.Finished == nil {
		t.Fatalf("run = %+v, %v", run, err)
	}
	if res.Sessions[0].Status != model.SessionCancelled {
		t.Fatalf("session status %s", res.Sessions[0].Status)
	}
}

func TestClaimExtractionFailureIsError(t *testing.T) {
	h := newHarness(t)
	h.extractor = failingExtractor{}
	out, _, err := h.runOne(context.Background(), variant("  trials: {count: 1}", "  claims: {source: cel, expr: \"[]\"}\n  trials: {count: 1}"))
	if err != nil {
		t.Fatal(err)
	}
	if res := onlyTrial(t, out); res.Verdict != model.VerdictError || !strings.Contains(res.Reason, "claim extraction failed") {
		t.Fatalf("verdict %s %q", res.Verdict, res.Reason)
	}
}

func TestMaxErrorsMakesScenarioInconclusive(t *testing.T) {
	for _, par := range []int{1, 4} {
		t.Run(fmt.Sprintf("parallel=%d", par), func(t *testing.T) {
			h := newHarness(t)
			h.setScript(func(context.Context, *core.Session) (*model.SessionOutcome, error) {
				return nil, errors.New("agent endpoint unreachable")
			})
			out, st, err := h.runOne(context.Background(), variant("trials: {count: 1}",
				fmt.Sprintf("trials: {count: 10, parallel: %d, maxErrors: 2}", par)))
			if err != nil {
				t.Fatal(err)
			}
			so := out.Scenarios["book"]
			if !so.Inconclusive || so.Errors != 3 || so.Decision != core.Exhausted || so.Observed != 0 {
				t.Fatalf("scenario outcome %+v", so)
			}
			if par == 1 && so.Executed != 3 {
				t.Fatalf("sequential run executed %d trials after the error budget, want 3", so.Executed)
			}
			// Trials complete out of index order, so a parallel run may
			// have executed several higher indices before index 2 decided;
			// what must hold is that scheduling stopped (fewer than the
			// planned 10), indices form a prefix, and everything past the
			// deciding index is surplus.
			if so.Executed >= 10 || so.Surplus != so.Executed-3 {
				t.Fatalf("executed %d surplus %d; scheduling did not stop at the error budget", so.Executed, so.Surplus)
			}
			for i, res := range out.Trials["book"] {
				if res.Index != i {
					t.Fatalf("trial indices are not a prefix: %d at position %d", res.Index, i)
				}
			}
			if len(out.Trials["book"]) != so.Executed {
				t.Fatalf("%d trials recorded, %d executed", len(out.Trials["book"]), so.Executed)
			}
			run, _ := st.GetRun(context.Background(), out.Run.ID)
			if run.State != model.RunCompleted {
				t.Fatalf("run state %s", run.State)
			}
		})
	}
}

// pattern of scripted outcomes by trial index: 'P' pass, 'F' fail, 'E'
// error.
const outcomes = "PFEFPFFPPFPFPPFFPPPP"

func runPattern(t *testing.T, par int) (*Outcome, *fakeRule, *harness) {
	h := newHarness(t)
	h.setScript(func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
		idx := 0
		fmt.Sscan(s.Env[EnvTrial], &idx)
		// Scramble completion order: later indices often finish first.
		sleep(ctx, time.Duration((idx*7919)%13)*2*time.Millisecond)
		if outcomes[idx] == 'E' {
			return nil, errors.New("scripted target error")
		}
		return &model.SessionOutcome{Status: model.SessionCompleted}, nil
	})
	h.asserts["one-event"] = func(in *core.EvalInput) (bool, error) { return outcomes[in.Index] == 'P', nil }
	out, _, err := h.runOne(context.Background(), variant("trials: {count: 1}",
		fmt.Sprintf("trials: {count: %d, parallel: %d, sequential: {p0: 0.95, p1: 0.75, minTrials: 5}}", len(outcomes), par)))
	if err != nil {
		t.Fatal(err)
	}
	if len(h.rules) != 1 {
		t.Fatalf("%d stopping rules built", len(h.rules))
	}
	return out, h.rules[0], h
}

func TestParallelSequentialStoppingMatchesSequential(t *testing.T) {
	seqOut, seqRule, _ := runPattern(t, 1)
	seqSo := seqOut.Scenarios["book"]
	if seqSo.Decision != core.Reject {
		t.Fatalf("sequential decision %s (%+v); the pattern should be rejected", seqSo.Decision, seqSo)
	}
	// What index order means: the rule saw exactly the valid outcomes of
	// the lowest indices, in index order, errors excluded.
	var want []bool
	for _, c := range outcomes {
		if len(want) == seqSo.Observed {
			break
		}
		if c != 'E' {
			want = append(want, c == 'P')
		}
	}
	if !slices.Equal(seqRule.outcomes(), want) {
		t.Fatalf("sequential rule saw %v, want %v", seqRule.outcomes(), want)
	}
	for i := 0; i < 3; i++ {
		parOut, parRule, h := runPattern(t, 4)
		so := parOut.Scenarios["book"]
		if so.Decision != seqSo.Decision || so.Observed != seqSo.Observed || so.Errors != seqSo.Errors {
			t.Fatalf("parallel %+v differs from sequential %+v", so, seqSo)
		}
		if !slices.Equal(parRule.outcomes(), want) {
			t.Fatalf("parallel rule saw %v, want %v", parRule.outcomes(), want)
		}
		if h.maxInfl < 2 {
			t.Fatalf("parallel run never had two trials in flight")
		}
		if so.Executed != len(parOut.Trials["book"]) || so.Executed < seqSo.Executed || so.Surplus != so.Executed-seqSo.Executed {
			t.Fatalf("executed %d surplus %d (sequential executed %d)", so.Executed, so.Surplus, seqSo.Executed)
		}
	}
}

// Under header attribution a fixed listen address is bound by every trial,
// so overlapping trials could not bind it: the runner clamps a parallel
// request (from trials.parallel or --parallel) to one trial at a time.
func TestFixedListenRunsTrialsOneAtATime(t *testing.T) {
	h := newHarness(t)
	h.env.Spec.Proxy.Attribution = spec.AttributionHeader
	h.env.Spec.Upstreams[0].Listen = "127.0.0.1:18471"
	h.setScript(func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
		sleep(ctx, 5*time.Millisecond)
		return &model.SessionOutcome{Status: model.SessionCompleted}, nil
	})
	h.asserts["one-event"] = func(*core.EvalInput) (bool, error) { return true, nil }
	out, _, err := h.runOne(context.Background(), variant("trials: {count: 1}", "trials: {count: 6, parallel: 4}"))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(out.Trials["book"]); n != 6 || h.maxInfl != 1 {
		t.Fatalf("trials %d, max in flight %d; want 6 trials one at a time", n, h.maxInfl)
	}
}

func TestExhaustiveExplorationPassesPrefixes(t *testing.T) {
	h := newHarness(t)
	h.asserts["one-event"] = func(*core.EvalInput) (bool, error) { return true, nil }
	next := map[string][]string{"booker#0@calendar:0": {"s1"}, "s1": {"s2"}}
	h.explore = func(prev *model.ScheduleInfo) ([]string, bool) {
		if prev == nil {
			return nil, true
		}
		p, ok := next[prev.Choices[0]]
		return p, ok
	}
	out, _, err := h.runOne(context.Background(), variant("trials: {count: 1}",
		"concurrency: {strategy: exhaustive}\n  trials: {count: 10, parallel: 4}"))
	if err != nil {
		t.Fatal(err)
	}
	trials := out.Trials["book"]
	if len(trials) != 3 || h.maxInfl != 1 {
		t.Fatalf("%d trials, max in flight %d; want 3 sequential trials", len(trials), h.maxInfl)
	}
	wantForced := [][]string{{}, {"s1"}, {"s2"}}
	for i, w := range wantForced {
		if !slices.Equal(h.forced[i], w) || !slices.Equal(trials[i].Schedule.Prefix, w) && len(w) > 0 {
			t.Fatalf("trial %d forced %v (schedule %+v), want %v", i, h.forced[i], trials[i].Schedule, w)
		}
	}
	if so := out.Scenarios["book"]; so.Decision != core.Exhausted || so.Reason != "every schedule was explored (3)" {
		t.Fatalf("scenario outcome %+v", so)
	}
}

func TestRunStatesProgressAndGuardFirst(t *testing.T) {
	h := newHarness(t)
	st := newStore(t)
	var events []Progress
	plan := h.plan(st, h.scenario(variant("trials: {count: 1}", "trials: {count: 3, parallel: 2}")))
	plan.Progress = func(p Progress) { events = append(events, p) }
	out, err := h.runner(Options{}).Run(context.Background(), plan)
	if err != nil {
		t.Fatal(err)
	}
	calls := h.log.all()
	if calls[0] != "guard live" {
		t.Fatalf("first component call %q, want the guard: %v", calls[0], calls)
	}
	run, err := st.GetRun(context.Background(), out.Run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != model.RunCompleted || run.Started == nil || run.Finished == nil || run.Seed != 0x5eed ||
		run.Mode != model.ModeLive || run.Scenarios[0].Trials != 3 || run.BundleDigest != plan.Bundle.Digest() {
		t.Fatalf("run = %+v", run)
	}
	started, finished := map[int]bool{}, map[int]bool{}
	for i, p := range events {
		switch p.Kind {
		case ProgressTrialStarted:
			started[p.Index] = true
		case ProgressTrialFinished:
			if !started[p.Index] || p.Result == nil || p.Result.Verdict != model.VerdictPass {
				t.Fatalf("finished event %+v before start or without result", p)
			}
			finished[p.Index] = true
		case ProgressDecision:
			if i != len(events)-1 || p.Decision != core.Exhausted || p.Observed != 3 {
				t.Fatalf("decision event %+v at %d of %d", p, i, len(events))
			}
		}
	}
	if len(started) != 3 || len(finished) != 3 {
		t.Fatalf("progress %+v", events)
	}
	if out.Decisions["book"] != core.Exhausted {
		t.Fatalf("decisions %v", out.Decisions)
	}
	if h.systemsCls != 1 {
		t.Fatalf("systems closed %d times", h.systemsCls)
	}
}

func TestGuardRefusalContactsNothing(t *testing.T) {
	h := newHarness(t)
	h.guardErr = errs.New(errs.KindGuard, "guard", "upstream calendar is designated production")
	out, st, err := h.runOne(context.Background(), bookScenario)
	if !errs.Is(err, errs.KindGuard) || out != nil {
		t.Fatalf("Run = %v, %v; want guard refusal", out, err)
	}
	if calls := h.log.all(); !slices.Equal(calls, []string{"guard live"}) {
		t.Fatalf("components called after refusal: %v", calls)
	}
	runs, err := st.ListRuns(context.Background(), store.RunFilter{})
	if err != nil || len(runs) != 0 {
		t.Fatalf("runs created: %v %v", runs, err)
	}
	if h.cal.Requests() != 0 {
		t.Fatalf("the calendar was contacted %d times", h.cal.Requests())
	}
}

func TestStoreFailureFailsRun(t *testing.T) {
	h := newHarness(t)
	st := &failingBlobStore{Store: newStore(t)}
	out, err := h.runner(Options{}).Run(context.Background(), h.plan(st, h.scenario(bookScenario)))
	if !errs.Is(err, errs.KindStore) {
		t.Fatalf("Run error = %v, want store", err)
	}
	run, gerr := st.GetRun(context.Background(), out.Run.ID)
	if gerr != nil || run.State != model.RunFailed || run.Error == "" {
		t.Fatalf("run %+v %v", run, gerr)
	}
}

// failingBlobStore accepts every blob except journals.
type failingBlobStore struct{ *rundir.Store }

func (f *failingBlobStore) BlobStore() journal.BlobStore { return failingBlobs{f.Store.BlobStore()} }

type failingBlobs struct{ journal.BlobStore }

func (f failingBlobs) Put(ctx context.Context, b []byte) (string, error) {
	if bytes.HasPrefix(b, []byte(`{"h":`)) {
		return "", errors.New("disk full")
	}
	return f.BlobStore.Put(ctx, b)
}

var traceParentRE = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-01$`)

func TestSessionEnvironmentAndTelemetry(t *testing.T) {
	h := newHarness(t)
	h.telemetry = &fakeTelemetry{}
	tmp := t.TempDir()
	st := newStore(t)
	r := h.runner(Options{TempDir: tmp})
	out, err := r.Run(context.Background(), h.plan(st, h.scenario(variant("    - name: booker\n", "    - name: booker\n      replicas: 2\n"))))
	if err != nil {
		t.Fatal(err)
	}
	h.asserts["one-event"] = nil
	res := out.Trials["book"][0]
	if len(h.sessions) != 2 {
		t.Fatalf("%d sessions", len(h.sessions))
	}
	files := map[string]bool{}
	for _, s := range h.sessions {
		e := s.Env
		ups := map[string]string{}
		if err := json.Unmarshal([]byte(e[EnvUpstreams]), &ups); err != nil || ups["calendar"] != e["CALENDAR_URL"] || !strings.HasPrefix(e["CALENDAR_URL"], "http://127.0.0.1:") {
			t.Fatalf("upstream injection %v %v", e, err)
		}
		sessSeed := seed.Session(res.Seed, s.Key)
		tp, traceID := traceParent(sessSeed)
		name, replica, _ := strings.Cut(s.Key, "#")
		want := map[string]string{
			EnvProtocol: "1", EnvRunID: string(out.Run.ID), EnvScenario: "book", EnvTrial: "0", EnvSession: s.Key,
			EnvSessionName: name, EnvSessionReplica: replica, EnvSeed: sessSeed.String(), EnvTraceParent: tp,
			EnvOTLPEndpoint: "http://127.0.0.1:4318", EnvOTLPProtocol: OTLPProtocol, EnvOTLPTracesProtocol: OTLPProtocol, EnvOTelMetrics: "none", EnvOTelLogs: "none", EnvNow: s.Now.UTC().Format(time.RFC3339),
		}
		for k, v := range want {
			if e[k] != v {
				t.Fatalf("%s = %q, want %q", k, e[k], v)
			}
		}
		if !traceParentRE.MatchString(tp) {
			t.Fatalf("traceparent %q", tp)
		}
		if h.telemetry.routes[traceID] != s.Key {
			t.Fatalf("telemetry route for %s missing: %v", traceID, h.telemetry.routes)
		}
		if !h.telemetry.redacted[traceID] {
			t.Fatalf("telemetry route for %s has no redactor", traceID)
		}
		if _, err := time.Parse(time.RFC3339, e[EnvDeadline]); err != nil {
			t.Fatalf("deadline %q", e[EnvDeadline])
		}
		for _, k := range []string{EnvClaimsFile, EnvOutputFile} {
			if !strings.HasPrefix(e[k], tmp) || files[e[k]] {
				t.Fatalf("%s = %q not a unique path under the temp dir", k, e[k])
			}
			files[e[k]] = true
			if _, err := os.Stat(filepath.Dir(e[k])); !os.IsNotExist(err) {
				t.Fatalf("per-trial temp dir %s survived the trial", filepath.Dir(e[k]))
			}
		}
	}
	if h.telemetry.removed != 2 || !h.telemetry.closed {
		t.Fatalf("telemetry unrouted %d, closed %v", h.telemetry.removed, h.telemetry.closed)
	}
	if entries, _ := os.ReadDir(tmp); len(entries) != 0 {
		t.Fatalf("temp dir not cleaned: %v", entries)
	}
}

func TestTraceParentGolden(t *testing.T) {
	tp, id := traceParent(seed.Seed(1))
	const want = "00-e246183fb64b7519e9d796cd712f3d5d-b2247f141703552a-01"
	if !traceParentRE.MatchString(tp) || !strings.Contains(tp, id) {
		t.Fatalf("traceparent %q", tp)
	}
	if tp != want {
		t.Fatalf("traceparent derivation changed: %s, pinned %s", tp, want)
	}
}

func TestNewRequiresComponents(t *testing.T) {
	h := newHarness(t)
	c := h.components()
	c.Replays, c.Guard = nil, nil
	_, err := New(c, Options{})
	if err == nil || !strings.Contains(err.Error(), "Guard, Replays") {
		t.Fatalf("New = %v", err)
	}
	c = h.components()
	c.Telemetry, c.Clock = nil, nil
	if _, err := New(c, Options{}); err != nil {
		t.Fatalf("optional components rejected: %v", err)
	}
}
