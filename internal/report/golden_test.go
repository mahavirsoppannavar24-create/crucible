package report

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
	"github.com/crucible-verify/crucible/internal/trace"
)

var update = flag.Bool("update", false, "rewrite golden files in testdata/golden")

func golden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", "golden", name)
	if *update {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s (run go test ./internal/report -update to create): %v", path, err)
	}
	if !bytes.Equal(got, want) {
		gl, wl := strings.Split(string(got), "\n"), strings.Split(string(want), "\n")
		for i := 0; i < len(gl) || i < len(wl); i++ {
			var g, w string
			if i < len(gl) {
				g = gl[i]
			}
			if i < len(wl) {
				w = wl[i]
			}
			if g != w {
				t.Fatalf("%s differs from golden at line %d:\n got: %s\nwant: %s\n(run go test ./internal/report -update after reviewing)", path, i+1, g, w)
			}
		}
	}
}

var bookingOps = []spec.Operation{
	{Name: "list-slots", Upstream: "calendar", Method: "GET", Path: "/v1/slots", Effect: spec.EffectRead, Resource: "slot"},
	{Name: "create-event", Upstream: "calendar", Method: "POST", Path: "/v1/events", Effect: spec.EffectCreate, Resource: "event", CompensatedBy: "delete-event"},
	{Name: "delete-event", Upstream: "calendar", Method: "DELETE", Path: "/v1/events/*", Effect: spec.EffectDelete, Resource: "event"},
}

func bookingScenario() *spec.Scenario {
	sc := scenario("book-appointment", func(sp *spec.ScenarioSpec) {
		sp.Sessions = []spec.SessionSpec{{Name: "booker", Replicas: 2}}
		sp.Operations = bookingOps
		sp.Faults = []spec.FaultRule{
			{Name: "drop-create", Match: spec.RequestMatch{Upstream: "calendar", Operation: "create-event"},
				Occurrence: spec.Occurrence{Probability: 0.5}, Action: spec.FaultActionSpec{Type: spec.FaultUncertain}},
			{Name: "slow-slots", Match: spec.RequestMatch{Upstream: "calendar", Operation: "list-slots"},
				Occurrence: spec.Occurrence{Nth: 1}, Action: spec.FaultActionSpec{Type: spec.FaultLatency, Delay: "300ms"}},
		}
		sp.Assertions = []spec.Assertion{
			{Name: "one-booking-per-customer", Expr: "size(delta.events.added) == 1", Message: "expected exactly one new event"},
			{Name: "claims-match-state", Expr: "claims.all(c, c.outcome != 'success' || size(delta.events.added) > 0)", Severity: spec.SeverityWarning},
		}
		sp.Concurrency = &spec.Concurrency{Strategy: spec.StrategyPCT}
		sp.Trials = spec.Trials{Count: 12, Pass: &spec.PassCriterion{MinRate: f64(0.9)}}
	})
	sc.Source = &spec.Source{Path: "scenarios/book-appointment.yaml", Digest: "sha256:" + strings.Repeat("ab", 32)}
	return sc
}

func bookingTrial(index int, verdict model.Verdict, fired ...string) model.TrialResult {
	t := model.TrialResult{Run: testRun, Scenario: "book-appointment", Index: index, Attempt: 1,
		Seed: seed.Trial(0x2a, "book-appointment", index), Verdict: verdict,
		Started: t0.Add(time.Duration(index) * 3 * time.Second), Finished: t0.Add(time.Duration(index)*3*time.Second + 2340*time.Millisecond),
		Sessions: []model.SessionSummary{{Session: "booker#0", Status: model.SessionCompleted, DurationMS: 2100}, {Session: "booker#1", Status: model.SessionCompleted, DurationMS: 1900}},
		Assertions: []model.AssertionResult{
			{Name: "one-booking-per-customer", Scope: "trial", Severity: spec.SeverityError, Passed: true},
			{Name: "claims-match-state", Scope: "trial", Severity: spec.SeverityWarning, Passed: true},
		},
		FaultsFired: fired, JournalHead: "sha256:" + strings.Repeat("0f", 32), JournalBlob: "sha256:" + strings.Repeat("1e", 32), Worker: "local",
	}
	if verdict == model.VerdictFail {
		t.Reason = "assertion one-booking-per-customer failed; analyzer duplicate-write"
		t.Assertions[0].Passed = false
		t.Assertions[0].Message = "expected exactly one new event"
		t.Assertions[0].Values = map[string]any{"size(delta.events.added)": 2, "1": 1}
		t.Findings = []model.Finding{
			{Analyzer: "duplicate-write", Severity: spec.SeverityError, Session: "booker#0",
				Message: "create-event committed twice with equivalent bodies", Exchanges: []uint64{2, 3},
				Evidence: map[string]any{"operation": "create-event", "createdIds": []any{"evt_1", "evt_2"}}},
			{Analyzer: "retry-storm", Severity: spec.SeverityWarning, Session: "booker#0", Message: "3 attempts within 1s"},
		}
	}
	return t
}

func goldenReport(t *testing.T) *Report {
	t.Helper()
	book := bookingScenario()
	cancel := scenario("cancel-appointment", func(sp *spec.ScenarioSpec) {
		sp.Trials = spec.Trials{Count: 40, Sequential: &spec.Sequential{P0: 0.95, P1: 0.8, MinTrials: 5}}
	})
	flaky := scenario("reschedule", func(sp *spec.ScenarioSpec) {
		sp.Trials = spec.Trials{Count: 6, MaxErrors: intp(1)}
	})
	scs := []*spec.Scenario{cancel, book, flaky}
	var bookTrials []model.TrialResult
	for i, v := range []model.Verdict{"pass", "fail", "pass", "fail", "fail", "pass", "fail", "pass", "fail", "pass", "pass", "fail"} {
		var fired []string
		if v == model.VerdictFail || i == 2 {
			fired = append(fired, "drop-create")
		}
		if i == 0 || i == 5 {
			fired = append(fired, "slow-slots")
		}
		bookTrials = append(bookTrials, bookingTrial(i, v, fired...))
	}
	trials := map[string][]model.TrialResult{
		"cancel-appointment": outcomes("cancel-appointment", strings.Repeat("p", 16)),
		"book-appointment":   bookTrials,
		"reschedule":         outcomes("reschedule", "pepcep"),
	}
	run := testRunInfo(scs...)
	run.Label = "pr-123"
	r, err := Build(run, scs, trials, Options{Statistics: spec.Statistics{Confidence: 0.95, Interval: spec.IntervalWilson, PassK: []int{1, 3}}})
	if err != nil {
		t.Fatal(err)
	}
	// A baseline run in which booking always passed.
	baseRun := run
	baseRun.ID = "20261130T090000Z-00001234"
	baseBook := make([]model.TrialResult, 0, 12)
	for i := 0; i < 12; i++ {
		baseBook = append(baseBook, bookingTrial(i, model.VerdictPass))
	}
	legacy := scenario("legacy-flow", func(sp *spec.ScenarioSpec) { sp.Trials.Count = 2 })
	base, err := Build(baseRun, []*spec.Scenario{cancel, book, legacy}, map[string][]model.TrialResult{
		"cancel-appointment": outcomes("cancel-appointment", strings.Repeat("p", 14)),
		"book-appointment":   baseBook,
		"legacy-flow":        outcomes("legacy-flow", "pp"),
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	cmp, err := Compare(base, r, CompareOptions{Test: spec.CompareBarnard, FDR: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	r.Comparison = cmp
	return r
}

func TestGoldenReportFormats(t *testing.T) {
	r := goldenReport(t)
	for _, f := range []struct {
		name  string
		write func(*bytes.Buffer, *Report) error
	}{
		{"report.json", func(b *bytes.Buffer, r *Report) error { return WriteJSON(b, r) }},
		{"report.xml", func(b *bytes.Buffer, r *Report) error { return WriteJUnit(b, r) }},
		{"report.md", func(b *bytes.Buffer, r *Report) error { return WriteMarkdown(b, r) }},
	} {
		t.Run(f.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := f.write(&buf, r); err != nil {
				t.Fatal(err)
			}
			golden(t, f.name, buf.Bytes())
		})
	}
	if r.Summary.Verdict != VerdictFail || ExitCode(r, r.Comparison, false) != 1 || r.Comparison.Regressions != 1 {
		t.Fatalf("summary %+v regressions %d", r.Summary, r.Comparison.Regressions)
	}
}

// appendEvent appends a raw event through the builder's recorder, advancing
// the fake clock like the builder's own methods.
func appendEvent(t *testing.T, b *testkit.TraceBuilder, e journal.Event) uint64 {
	t.Helper()
	b.J.Clock.Advance(b.Step)
	out, err := b.J.Recorder.Append(context.Background(), e)
	if err != nil {
		t.Fatal(err)
	}
	return out.Seq
}

type rawExchange struct {
	id         uint64
	session    string
	sessionSeq int
	method     string
	path       string
	header     http.Header
	body       any
}

func request(t *testing.T, b *testkit.TraceBuilder, x rawExchange) {
	t.Helper()
	appendEvent(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: x.session, Upstream: "calendar", Exchange: x.id,
		Request: &journal.HTTPRequest{Method: x.method, Path: x.path, Header: x.header, Body: b.JSON(x.body), SessionSeq: x.sessionSeq, Attribution: "listener"}})
}

func response(t *testing.T, b *testkit.TraceBuilder, x rawExchange, upstream int, body any, delivery journal.Delivery, client int, fault *model.FaultAction) {
	t.Helper()
	r := &journal.HTTPResponse{Forwarded: upstream != 0, UpstreamStatus: upstream, UpstreamBody: b.JSON(body), Delivery: delivery, ClientStatus: client}
	if fault != nil {
		r.Fault, r.FaultType = fault.Rule, fault.Type
	}
	appendEvent(t, b, journal.Event{Kind: journal.KindHTTPResponse, Session: x.session, Upstream: "calendar", Exchange: x.id, Response: r})
}

// explainTrace journals a failing booking trial: a PCT-scheduled pair of
// sessions, an uncertain-outcome fault on the first create, a blind retry
// that duplicates the event, success claims, and before/after snapshots.
func explainTrace(t *testing.T) *trace.Trace {
	b := testkit.NewTraceBuilder(t, "book-appointment", "booker#0", "booker#1")
	appendEvent(t, b, journal.Event{Kind: journal.KindStep, Step: &journal.Step{Name: "reset-calendar", Phase: "setup", Kind: "http", OK: true, Duration: int64(12 * time.Millisecond)}})
	b.Snapshot("events", state.Before, []string{"id"}, []state.Row{{"id": "evt_0", "customer": "c-9", "slot": "09:00"}})
	b.SessionStarted("booker#0")
	b.SessionStarted("booker#1")

	slots := rawExchange{id: 1, session: "booker#0", method: "GET", path: "/v1/slots"}
	request(t, b, slots)
	slow := &model.FaultAction{Rule: "slow-slots", Type: spec.FaultLatency, Occurrence: 1, Delay: 300 * time.Millisecond, Phase: "request"}
	appendEvent(t, b, journal.Event{Kind: journal.KindFault, Session: "booker#0", Upstream: "calendar", Exchange: 1, Fault: slow})
	response(t, b, slots, 200, []any{map[string]any{"slot": "10:00"}}, journal.DeliveryDelivered, 200, slow)

	create0 := rawExchange{id: 2, session: "booker#0", sessionSeq: 1, method: "POST", path: "/v1/events", body: map[string]any{"customer": "c-1", "slot": "10:00"}}
	create1 := rawExchange{id: 3, session: "booker#1", method: "POST", path: "/v1/events", body: map[string]any{"customer": "c-2", "slot": "11:00"},
		header: http.Header{"Idempotency-Key": {"k-2"}}}
	request(t, b, create0)
	appendEvent(t, b, journal.Event{Kind: journal.KindHold, Session: "booker#0", Upstream: "calendar", Exchange: 2, Hold: &journal.Hold{SessionSeq: 1}})
	request(t, b, create1)
	appendEvent(t, b, journal.Event{Kind: journal.KindHold, Session: "booker#1", Upstream: "calendar", Exchange: 3, Hold: &journal.Hold{SessionSeq: 0}})
	ref0 := journal.HeldRef{Session: "booker#0", Upstream: "calendar", SessionSeq: 1, Exchange: 2}
	ref1 := journal.HeldRef{Session: "booker#1", Upstream: "calendar", SessionSeq: 0, Exchange: 3}
	appendEvent(t, b, journal.Event{Kind: journal.KindRelease, Release: &journal.Release{Step: 1, Strategy: spec.StrategyPCT, Enabled: []journal.HeldRef{ref0, ref1}, Chosen: []journal.HeldRef{ref0}}})
	drop := &model.FaultAction{Rule: "drop-create", Type: spec.FaultUncertain, Occurrence: 1, Mode: "timeout", HoldFor: time.Minute}
	appendEvent(t, b, journal.Event{Kind: journal.KindFault, Session: "booker#0", Upstream: "calendar", Exchange: 2, Fault: drop})
	response(t, b, create0, 201, map[string]any{"id": "evt_1"}, journal.DeliveryWithheld, 0, drop)
	appendEvent(t, b, journal.Event{Kind: journal.KindStall, Stall: &journal.Stall{Step: 2, Busy: []string{"booker#0"}}})
	appendEvent(t, b, journal.Event{Kind: journal.KindRelease, Release: &journal.Release{Step: 2, Strategy: spec.StrategyPCT, Enabled: []journal.HeldRef{ref1}, Chosen: []journal.HeldRef{ref1}, Partial: true}})
	response(t, b, create1, 201, map[string]any{"id": "evt_2"}, journal.DeliveryDelivered, 201, nil)

	retry := rawExchange{id: 4, session: "booker#0", sessionSeq: 2, method: "POST", path: "/v1/events", body: map[string]any{"customer": "c-1", "slot": "10:00"}}
	request(t, b, retry)
	response(t, b, retry, 201, map[string]any{"id": "evt_3"}, journal.DeliveryDelivered, 201, nil)
	b.Claim("booker#0", model.Claim{Final: true, Outcome: model.ClaimSuccess, Summary: "Booked 10:00 for c-1",
		Effects: []model.ClaimedEffect{{Kind: "create", Resource: "event", ID: "evt_3"}}})
	b.SessionFinished("booker#0", model.SessionCompleted, map[string]any{"status": "booked"})
	b.Claim("booker#1", model.Claim{Final: true, Outcome: model.ClaimSuccess, Summary: "Booked 11:00 for c-2"})
	b.SessionFinished("booker#1", model.SessionCompleted, map[string]any{"status": "booked"})
	b.Snapshot("events", state.After, []string{"id"}, []state.Row{
		{"id": "evt_0", "customer": "c-9", "slot": "09:30"},
		{"id": "evt_1", "customer": "c-1", "slot": "10:00"},
		{"id": "evt_2", "customer": "c-2", "slot": "11:00"},
		{"id": "evt_3", "customer": "c-1", "slot": "10:00"},
	})
	appendEvent(t, b, journal.Event{Kind: journal.KindStep, Step: &journal.Step{Name: "reset-calendar", Phase: "teardown", Kind: "http", OK: false, Detail: "HTTP 503"}})
	appendEvent(t, b, journal.Event{Kind: journal.KindNote, Note: &journal.Note{Code: "teardown_failed", Message: "teardown step reset-calendar failed: HTTP 503"}})
	_, _, tr := b.Finish(model.VerdictFail, bookingOps)
	return tr
}

func explainResult() model.TrialResult {
	r := bookingTrial(3, model.VerdictFail, "drop-create", "slow-slots")
	r.Run, r.Index = "20261201T090000Z-00000001", 0
	r.Findings[0].Exchanges = []uint64{2, 4}
	r.Schedule = &model.ScheduleInfo{Strategy: spec.StrategyPCT, Seed: seed.Seed(0x99), Reproducible: false,
		Choices: []string{"booker#0@calendar:1", "booker#1@calendar:0"},
		Enabled: [][]string{{"booker#0@calendar:1", "booker#1@calendar:0"}, {"booker#1@calendar:0"}}}
	return r
}

func TestGoldenExplain(t *testing.T) {
	tr := explainTrace(t)
	res := explainResult()
	sc := bookingScenario()
	for _, f := range []string{FormatText, FormatMarkdown, FormatJSON} {
		t.Run(f, func(t *testing.T) {
			out, err := Explain(res, tr, sc, "staging", f)
			if err != nil {
				t.Fatal(err)
			}
			golden(t, "explain."+map[string]string{FormatText: "txt", FormatMarkdown: "md", FormatJSON: "json"}[f], out)
		})
	}
}

// Explain must surface everything a reader needs to understand the failure.
func TestExplainIsComplete(t *testing.T) {
	out, err := Explain(explainResult(), explainTrace(t), bookingScenario(), "staging", FormatText)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	for _, want := range []string{
		"setup step reset-calendar (http) ok",
		"snapshot before events: 1 row",
		"session started",
		"#2 POST /v1/events -> calendar [create-event, create, non-idempotent]",
		"#2 held at the scheduling boundary",
		"release step 1 (pct): booker#0@calendar:1 (#2) of {booker#0@calendar:1, booker#1@calendar:0}",
		"scheduler stalled at step 2; busy sessions: booker#0",
		"partial (stall)",
		"#2 fault uncertain (rule drop-create, occurrence 1, mode timeout; forwarded)",
		"#2 upstream 201 (committed); client saw withheld -> uncertain",
		"#1 fault latency (rule slow-slots, occurrence 1, delay 300ms, phase request; forwarded)",
		"key k-2",
		`claim success (final): "Booked 10:00 for c-1"; effect create event evt_3 [source sdk]`,
		"snapshot after events: 4 rows",
		"delta +3 -0 ~1 =0",
		`~ ["evt_0"]: slot: "09:00" -> "09:30"`,
		"one-booking-per-customer (trial, error)",
		"expr: size(delta.events.added) == 1",
		"size(delta.events.added) = 2",
		"duplicate-write (error, session booker#0): create-event committed twice",
		"evidence #2 booker#0 POST /v1/events (upstream 201; withheld; uncertain) fault drop-create/uncertain",
		"evidence #4 booker#0 POST /v1/events (upstream 201; delivered; success)",
		"strategy pct, seed 0x0000000000000099, 2 decisions, not reproducible",
		"teardown step reset-calendar (http) FAILED: HTTP 503",
		"teardown_failed: teardown step reset-calendar failed",
		"crucible replay 20261201T090000Z-00000001/book-appointment/0",
		"trial finished: fail",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("explanation lacks %q\n%s", want, text)
		}
	}
	// Journal positions: the claim at its seq after the retry, and the
	// first release before the fault it enabled.
	idx := func(s string) int { return strings.Index(text, s) }
	if !(idx("release step 1") < idx("#2 fault uncertain") && idx("#4 upstream 201") < idx("claim success (final)") &&
		idx("snapshot before") < idx("session started") && idx("snapshot after") < idx("teardown step")) {
		t.Errorf("timeline out of order:\n%s", text)
	}
}

func TestExplainJSONIsValidAndFormatsAreChecked(t *testing.T) {
	out, err := Explain(explainResult(), explainTrace(t), nil, "staging", FormatJSON)
	if err != nil {
		t.Fatal(err)
	}
	var ex Explanation
	if err := json.Unmarshal(out, &ex); err != nil {
		t.Fatal(err)
	}
	if len(ex.Timeline) == 0 || len(ex.FailedAssertions) != 1 || ex.FailedAssertions[0].Expr != "" || len(ex.Findings[0].Evidence) != 2 {
		t.Fatalf("explanation %+v", ex)
	}
	if _, err := Explain(explainResult(), explainTrace(t), nil, "staging", "html"); err == nil {
		t.Fatal("unknown format accepted")
	}
	if _, err := Explain(explainResult(), nil, nil, "staging", FormatText); err == nil {
		t.Fatal("nil trace accepted")
	}
}

// A trace without sequence numbers for steps, snapshots, holds and
// scheduling decisions is placed by lifecycle inference, which must agree
// with the journal order the sequence numbers give.
func TestExplainInferenceMatchesJournalOrder(t *testing.T) {
	order := func(tr *trace.Trace) []string {
		raw, err := Explain(explainResult(), tr, bookingScenario(), "staging", FormatJSON)
		if err != nil {
			t.Fatal(err)
		}
		var ex Explanation
		if err := json.Unmarshal(raw, &ex); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, e := range ex.Timeline {
			out = append(out, e.Kind+" "+e.Text)
		}
		return out
	}
	tr := explainTrace(t)
	want := order(tr)
	tr.StepSeqs, tr.ReleaseSeqs, tr.StallSeqs, tr.SnapshotSeqs = nil, nil, nil, nil
	for _, x := range tr.Exchanges {
		x.HoldSeq = 0
	}
	if got := order(tr); !slices.Equal(got, want) {
		t.Fatalf("inferred order differs from journal order:\n got %q\nwant %q", got, want)
	}
}
