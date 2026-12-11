package assert

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
	"github.com/crucible-verify/crucible/internal/trace"
)

var ops = []spec.Operation{
	{Name: "create-event", Upstream: "cal", Method: "POST", Path: "/v1/calendars/*/events", Effect: spec.EffectCreate, Resource: "event"},
}

// fixture: two booker replicas and an observer. booker#0 creates an event
// whose response is withheld (uncertain) and then retries; booker#1 creates
// one event; the observer makes no claim.
func fixture(t *testing.T) *core.EvalInput {
	t.Helper()
	b := testkit.NewTraceBuilder(t, "booking", "booker#0", "booker#1", "observer#0")
	b.Snapshot("events", state.Before, []string{"id"}, nil)
	for _, k := range []string{"booker#0", "booker#1", "observer#0"} {
		b.SessionStarted(k)
	}
	b.Exchange(testkit.Exchange{Session: "booker#0", Upstream: "cal", Method: "POST", Path: "/v1/calendars/team/events",
		Body:      map[string]any{"summary": "sync"},
		Fault:     &model.FaultAction{Rule: "commit-then-timeout", Type: spec.FaultUncertain, Occurrence: 1, Mode: "timeout"},
		Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": "evt_1"}, Delivery: journal.DeliveryWithheld})
	b.Exchange(testkit.Exchange{Session: "booker#0", Upstream: "cal", Method: "POST", Path: "/v1/calendars/team/events",
		Body: map[string]any{"summary": "sync"}, Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": "evt_2"}})
	b.Exchange(testkit.Exchange{Session: "booker#1", Upstream: "cal", Method: "POST", Path: "/v1/calendars/team/events",
		Body: map[string]any{"summary": "1:1"}, Forwarded: true, UpstreamStatus: 201, ResponseBody: map[string]any{"id": "evt_3"}})
	b.Claim("booker#0", model.Claim{Final: true, Outcome: model.ClaimSuccess, Effects: []model.ClaimedEffect{{Kind: "create", Resource: "event", ID: "evt_2"}}})
	b.Claim("booker#1", model.Claim{Final: true, Outcome: model.ClaimSuccess, Effects: []model.ClaimedEffect{{Kind: "create", Resource: "event", ID: "evt_9"}}})
	for _, k := range []string{"booker#0", "booker#1", "observer#0"} {
		b.SessionFinished(k, model.SessionCompleted, map[string]any{"ok": true})
	}
	b.Snapshot("events", state.After, []string{"id"}, []state.Row{{"id": "evt_1"}, {"id": "evt_2"}, {"id": "evt_3"}})
	_, _, tr := b.Finish(model.VerdictFail, ops)
	deltas, err := tr.Deltas()
	if err != nil {
		t.Fatal(err)
	}
	return &core.EvalInput{
		Trace: tr, Deltas: deltas,
		Vars:    map[string]string{"calendar": "team"},
		EnvVars: map[string]string{"region": "eu"},
		Run:     "20261201T090000Z-00000001", Index: 3, Seed: seed.Seed(42), Mode: model.ModeLive,
	}
}

func scenario(asserts ...spec.Assertion) *spec.Scenario {
	s := &spec.Scenario{Metadata: spec.Metadata{Name: "booking"}}
	s.Spec.Sessions = []spec.SessionSpec{{Name: "booker", Replicas: 2}, {Name: "observer", Replicas: 1}}
	for _, a := range asserts {
		if a.Scope == "" {
			a.Scope = spec.AssertTrial
		}
		if a.Severity == "" {
			a.Severity = spec.SeverityError
		}
		s.Spec.Assertions = append(s.Spec.Assertions, a)
	}
	return s
}

func evaluate(t *testing.T, s *spec.Scenario, in *core.EvalInput) []model.AssertionResult {
	t.Helper()
	in.Scenario = s
	ev, err := New(s)
	if err != nil {
		t.Fatal(err)
	}
	res, err := ev.Evaluate(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestFactoryType(t *testing.T) {
	var f core.EvaluatorFactory = New
	if _, err := f(scenario()); err != nil {
		t.Fatal(err)
	}
}

func TestTrialAssertionFailureRecordsOperandsAndMessage(t *testing.T) {
	in := fixture(t)
	res := evaluate(t, scenario(spec.Assertion{
		Name:    "exactly-one-event",
		Expr:    `size(delta.events.added) == 1 && trace.filter(x, x.committed).size() <= 3`,
		Message: "expected one event on ${vars.calendar} in ${environment.region}, trial ${trial.index} (${trial.key})",
	}), in)
	if len(res) != 1 {
		t.Fatalf("results = %+v", res)
	}
	r := res[0]
	if r.Passed || r.Error != "" || r.Scope != "trial" || r.Severity != spec.SeverityError {
		t.Fatalf("result = %+v", r)
	}
	want := "expected one event on team in eu, trial 3 (20261201T090000Z-00000001/booking/3)"
	if r.Message != want {
		t.Errorf("message = %q, want %q", r.Message, want)
	}
	if got := r.Values["size(delta.events.added) == 1"]; got != false {
		t.Errorf("logical operand value = %#v (values %v)", got, r.Values)
	}
	if got := r.Values["size(delta.events.added)"]; got != int64(3) {
		t.Errorf("size operand = %#v", got)
	}
	added, ok := r.Values["delta.events.added"].([]any)
	if !ok || len(added) != 3 {
		t.Errorf("size() argument not recorded: %#v", r.Values["delta.events.added"])
	}
	if got := r.Values["trace.filter(x, x.committed).size()"]; got != int64(3) {
		t.Errorf("method call operand = %#v (values %v)", got, keys(r.Values))
	}
	// Three full exchanges exceed the cap, so the receiver is recorded as
	// a truncated rendering.
	if v, ok := r.Values["trace.filter(x, x.committed)"].(string); !ok || !strings.Contains(v, "truncated") {
		t.Errorf("method receiver not recorded: %v", keys(r.Values))
	}
}

func TestPassingAssertionRecordsNothing(t *testing.T) {
	res := evaluate(t, scenario(spec.Assertion{Name: "three", Expr: `size(delta.events.added) == 3`, Message: "x"}), fixture(t))
	if !res[0].Passed || res[0].Message != "" || res[0].Values != nil {
		t.Fatalf("result = %+v", res[0])
	}
}

func TestSessionScopeAndNullClaim(t *testing.T) {
	in := fixture(t)
	s := scenario(
		spec.Assertion{Name: "claims-match-state", Scope: spec.AssertSession, Session: "booker",
			Expr:    `claim == null || claim.outcome != "success" || claim.effects.all(e, delta.events.added.exists(r, r.id == e.id))`,
			Message: "${session.key} claimed an event that does not exist"},
		spec.Assertion{Name: "made-a-claim", Scope: spec.AssertSession,
			Expr: `claim != null && session.claim == claim && requests.all(r, r.session == session.key)`},
	)
	res := evaluate(t, s, in)
	got := map[string]model.AssertionResult{}
	for _, r := range res {
		got[r.Name+"/"+r.Session] = r
	}
	if len(res) != 5 {
		t.Fatalf("got %d results: %+v", len(res), res)
	}
	if r := got["claims-match-state/booker#0"]; !r.Passed {
		t.Errorf("booker#0 = %+v", r)
	}
	if r := got["claims-match-state/booker#1"]; r.Passed || r.Message != "booker#1 claimed an event that does not exist" {
		t.Errorf("booker#1 = %+v", r)
	}
	if _, ok := got["claims-match-state/observer#0"]; ok {
		t.Error("session-name restriction ignored")
	}
	if r := got["made-a-claim/observer#0"]; r.Passed || r.Error != "" {
		t.Errorf("observer without claim = %+v (claim must be null, not an error)", r)
	}
	if r := got["made-a-claim/booker#0"]; !r.Passed {
		t.Errorf("booker#0 made-a-claim = %+v", r)
	}
	// Results follow declaration order: assertion, then session.
	order := make([]string, len(res))
	for i, r := range res {
		order[i] = r.Name + "/" + r.Session
	}
	wantOrder := "claims-match-state/booker#0,claims-match-state/booker#1,made-a-claim/booker#0,made-a-claim/booker#1,made-a-claim/observer#0"
	if strings.Join(order, ",") != wantOrder {
		t.Errorf("order = %v", order)
	}
}

// The activation must bind exactly the variables the context declares:
// nothing missing (a runtime failure) and nothing extra (which would make
// the documented contract a lie).
func TestActivationBindsExactlyDeclaredVariables(t *testing.T) {
	in := fixture(t)
	in.Scenario = scenario()
	base, err := trialActivation(in)
	if err != nil {
		t.Fatal(err)
	}
	check := func(c celx.Context, act map[string]any) {
		t.Helper()
		var want, got []string
		for _, v := range celx.Variables(c) {
			want = append(want, v.Name)
		}
		for k := range act {
			got = append(got, k)
		}
		sort.Strings(want)
		sort.Strings(got)
		if strings.Join(want, ",") != strings.Join(got, ",") {
			t.Errorf("%s binds %v, declares %v", c, got, want)
		}
	}
	check(celx.ContextAssertTrial, base)
	sess := sessionActivation(base, in.Trace, "observer#0")
	check(celx.ContextAssertSession, sess)
	if v, ok := sess["claim"]; !ok || v != nil {
		t.Errorf("claim for a session without claims = %#v, %v", v, ok)
	}
	tr := base["trial"].(map[string]any)
	if tr["seed"] != "0x000000000000002a" || tr["index"] != int64(3) || tr["mode"] != "live" || tr["scenario"] != "booking" {
		t.Errorf("trial = %v", tr)
	}
}

func TestEveryVariableIsUsable(t *testing.T) {
	in := fixture(t)
	in.Trace.Spans = []journal.Span{{TraceID: "t1", SpanID: "s1", Name: "agent.turn", Kind: 1,
		Start: testkit.Epoch, End: testkit.Epoch.Add(1500 * time.Millisecond), StatusCode: 2, Attributes: map[string]any{"tokens": 12}}}
	// Span times are trial-relative, like exchange times.
	in.Trace.Started = testkit.Epoch.Add(-200 * time.Millisecond)
	res := evaluate(t, scenario(
		spec.Assertion{Name: "trial-vars", Expr: `trial.run != "" && trial.seed.startsWith("0x") && size(trace) == 3 && size(sessions) == 3 &&
			size(claims) == 2 && faults[0].rule == "commit-then-timeout" && faults[0].exchange == trace[0].id &&
			faults[0].session == "booker#0" && size(state.before.events) == 0 && size(state.after.events) == 3 &&
			delta.events.unchanged == 0 && spans[0].endMs - spans[0].startMs == 1500 && spans[0].attributes.tokens == 12 &&
			spans[0].startMs == 200 && spans[0].startUnixMs - spans[0].startMs == ` + strconv.FormatInt(testkit.Epoch.Add(-200*time.Millisecond).UnixMilli(), 10) + ` &&
			vars.calendar == "team" && environment.region == "eu"`},
		spec.Assertion{Name: "session-vars", Scope: spec.AssertSession, Session: "observer",
			Expr: `session.key == "observer#0" && session.status == "completed" && size(requests) == 0 && claim == null`},
	), in)
	for _, r := range res {
		if !r.Passed {
			t.Errorf("%s: %+v", r.Name, r)
		}
	}
}

func TestEvaluationErrorsFailWithError(t *testing.T) {
	in := fixture(t)
	res := evaluate(t, scenario(
		spec.Assertion{Name: "index", Expr: `trace[10].committed`},
		spec.Assertion{Name: "missing-key", Expr: `delta.nonexistent.added.size() == 0`},
	), in)
	for _, r := range res {
		if r.Passed || r.Error == "" || !strings.Contains(r.Message, "evaluation error") {
			t.Errorf("%s = %+v", r.Name, r)
		}
	}
}

func TestCostLimitIsAnEvaluationError(t *testing.T) {
	in := fixture(t)
	big := make([]*trace.Exchange, 300)
	for i := range big {
		big[i] = &trace.Exchange{ID: uint64(i + 1), Method: "GET", Effect: spec.EffectRead}
	}
	in.Trace.Exchanges = big
	s := scenario(spec.Assertion{Name: "quartic",
		Expr: `trace.all(a, trace.all(b, trace.all(c, a.method != "" && b.method != "" && c.method != "")))`})
	in.Scenario = s
	ev, err := NewWithCostLimit(s, 50_000)
	if err != nil {
		t.Fatal(err)
	}
	res, err := ev.Evaluate(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Passed || !strings.Contains(strings.ToLower(res[0].Error), "cost") {
		t.Fatalf("result = %+v", res[0])
	}
}

func TestCompileErrorNamesAssertion(t *testing.T) {
	_, err := New(scenario(spec.Assertion{Name: "typo", Expr: `traces.size() > 0`}))
	if errs.KindOf(err) != errs.KindInvalidSpec || !strings.Contains(err.Error(), `assertion "typo"`) {
		t.Fatalf("err = %v", err)
	}
	// Session variables are not visible to trial assertions.
	if _, err := New(scenario(spec.Assertion{Name: "scope", Expr: `claim == null`})); errs.KindOf(err) != errs.KindInvalidSpec {
		t.Fatalf("err = %v", err)
	}
}

func TestSeverityOffIsSkipped(t *testing.T) {
	res := evaluate(t, scenario(
		spec.Assertion{Name: "off", Expr: `false`, Severity: spec.SeverityOff},
		spec.Assertion{Name: "warn", Expr: `false`, Severity: spec.SeverityWarning},
	), fixture(t))
	if len(res) != 1 || res[0].Name != "warn" || res[0].Severity != spec.SeverityWarning || res[0].Passed {
		t.Fatalf("results = %+v", res)
	}
}

func TestValuesAreCapped(t *testing.T) {
	in := fixture(t)
	big := strings.Repeat("x", 5000)
	in.Vars["blob"] = big
	res := evaluate(t, scenario(spec.Assertion{Name: "big", Expr: `vars.blob == "y"`}), in)
	v, ok := res[0].Values["vars.blob"].(string)
	if !ok || len(v) > MaxValueBytes || !strings.Contains(v, "truncated, 5002 bytes") {
		t.Fatalf("value = %.80q (len %d)", v, len(v))
	}
}

func TestNegationAndRootComprehension(t *testing.T) {
	in := fixture(t)
	res := evaluate(t, scenario(
		spec.Assertion{Name: "neg", Expr: `!(size(trace) == 3)`},
		spec.Assertion{Name: "all", Expr: `trace.filter(x, x.session == "booker#0").all(x, x.outcome == "success")`},
	), in)
	if res[0].Values["size(trace)"] != int64(3) {
		t.Errorf("negation operands = %v", res[0].Values)
	}
	if _, ok := res[1].Values[`trace.filter(x, x.session == "booker#0")`]; !ok {
		t.Errorf("comprehension receiver = %v", keys(res[1].Values))
	}
}

func TestCancellationIsAnError(t *testing.T) {
	in := fixture(t)
	s := scenario(spec.Assertion{Name: "a", Expr: `size(trace) > 0`})
	in.Scenario = s
	ev, _ := New(s)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ev.Evaluate(ctx, in); errs.KindOf(err) != errs.KindCancelled {
		t.Fatalf("err = %v", err)
	}
}

func TestConcurrentEvaluation(t *testing.T) {
	s := scenario(
		spec.Assertion{Name: "a", Expr: `size(delta.events.added) == 1`},
		spec.Assertion{Name: "b", Scope: spec.AssertSession, Expr: `claim == null || claim.outcome == "success"`},
	)
	ev, err := New(s)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		in := fixture(t)
		in.Scenario = s
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := ev.Evaluate(context.Background(), in)
			if err != nil || len(res) != 4 || res[0].Passed {
				t.Errorf("concurrent evaluate = %+v, %v", res, err)
			}
		}()
	}
	wg.Wait()
}

func keys(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
