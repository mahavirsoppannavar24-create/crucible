package report

import (
	"bytes"
	"encoding/xml"
	"io"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/stats"
)

const testRun ids.RunID = "20261201T090000Z-0000abcd"

var t0 = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

// scenario returns a defaulted scenario; mutate adjusts the spec before
// defaults are applied.
func scenario(name string, mutate func(*spec.ScenarioSpec)) *spec.Scenario {
	sc := &spec.Scenario{APIVersion: spec.APIVersion, Kind: spec.KindScenario, Metadata: spec.Metadata{Name: name}}
	sc.Spec.Upstreams = []string{"calendar"}
	sc.Spec.Sessions = []spec.SessionSpec{{Name: "booker"}}
	if mutate != nil {
		mutate(&sc.Spec)
	}
	sc.ApplyDefaults(nil)
	return sc
}

func testRunInfo(scs ...*spec.Scenario) model.Run {
	started, finished := t0, t0.Add(90*time.Second)
	r := model.Run{ID: testRun, Seed: seed.Seed(0x2a), Mode: model.ModeLive, Environment: "ci", State: model.RunCompleted,
		Created: t0, Started: &started, Finished: &finished, Version: "test"}
	for _, sc := range scs {
		r.Scenarios = append(r.Scenarios, model.ScenarioRef{Name: sc.Metadata.Name, Trials: sc.Spec.Trials.Count})
	}
	return r
}

// outcomes turns "ppfe.d" into trial results: p pass, f fail (assertion
// one-booking), e error, d diverged, c cancelled; '.' is a missing index.
func outcomes(scenario, s string) []model.TrialResult {
	var out []model.TrialResult
	for i, ch := range s {
		t := model.TrialResult{Run: testRun, Scenario: scenario, Index: i, Attempt: 1, Seed: seed.Trial(0x2a, scenario, i),
			Started: t0.Add(time.Duration(i) * time.Second), Finished: t0.Add(time.Duration(i)*time.Second + 1500*time.Millisecond)}
		switch ch {
		case 'p':
			t.Verdict = model.VerdictPass
		case 'f':
			t.Verdict = model.VerdictFail
			t.Reason = "assertion one-booking failed"
			t.Assertions = []model.AssertionResult{{Name: "one-booking", Scope: "trial", Severity: spec.SeverityError, Message: "expected exactly one booking"}}
		case 'e':
			t.Verdict, t.Reason, t.Error = model.VerdictError, "target unreachable", "dial tcp 127.0.0.1:18251: connection refused"
		case 'd':
			t.Verdict, t.Reason, t.Divergences = model.VerdictDiverged, "replay diverged", 1
		case 'c':
			t.Verdict = model.VerdictCancelled
		case '.':
			continue
		}
		out = append(out, t)
	}
	return out
}

func build(t *testing.T, sc *spec.Scenario, trials []model.TrialResult) Scenario {
	t.Helper()
	r, err := Build(testRunInfo(sc), []*spec.Scenario{sc}, map[string][]model.TrialResult{sc.Metadata.Name: trials}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	return r.Scenarios[0]
}

func fixed(count int, mutate func(*spec.Trials)) *spec.Scenario {
	return scenario("s", func(sp *spec.ScenarioSpec) {
		sp.Trials.Count = count
		sp.Trials.Pass = &spec.PassCriterion{}
		if mutate != nil {
			mutate(&sp.Trials)
		}
	})
}

func sequential(count, minTrials int) *spec.Scenario {
	return scenario("s", func(sp *spec.ScenarioSpec) {
		sp.Trials.Count = count
		sp.Trials.Sequential = &spec.Sequential{P0: 0.95, P1: 0.80, Alpha: 0.05, Beta: 0.10, MinTrials: minTrials}
	})
}

func f64(v float64) *float64 { return &v }
func intp(v int) *int        { return &v }

func TestScenarioVerdictRules(t *testing.T) {
	cases := []struct {
		name     string
		sc       *spec.Scenario
		outcomes string
		verdict  Verdict
		reason   string
		valid    int
		decision core.Decision
	}{
		{"all pass", fixed(5, nil), "ppppp", VerdictPass, "pass rate 1 (5/5) >= minRate 1", 5, core.Exhausted},
		{"one failure fails minRate 1", fixed(5, nil), "ppfpp", VerdictFail, "pass rate 0.8 (4/5) < minRate 1", 5, core.Exhausted},
		{"observed meets minRate exactly", fixed(10, func(tr *spec.Trials) { tr.Pass.MinRate = f64(0.9) }), "ppppfppppp", VerdictPass, "pass rate 0.9 (9/10) >= minRate 0.9", 10, core.Exhausted},
		{"lower bound below minRate", fixed(10, func(tr *spec.Trials) {
			tr.Pass.MinRate, tr.Pass.Criterion = f64(0.8), spec.CriterionLowerBound
		}), "pppppppppp", VerdictFail, "lower bound 0.7225 of the 95% wilson interval (10/10) < minRate 0.8", 10, core.Exhausted},
		{"lower bound above minRate", fixed(10, func(tr *spec.Trials) {
			tr.Pass.MinRate, tr.Pass.Criterion = f64(0.7), spec.CriterionLowerBound
		}), "pppppppppp", VerdictPass, "lower bound 0.7225 of the 95% wilson interval (10/10) >= minRate 0.7", 10, core.Exhausted},
		{"diverged beats everything", fixed(5, nil), "pfdee", VerdictDiverged, "1 trial diverged from the recording", 2, core.Continue},
		{"no valid trial is an error", fixed(3, nil), "eec", VerdictError, "no valid trial (2 error, 1 cancelled, 3 recorded)", 0, core.Continue},
		{"no trials at all is an error", fixed(3, nil), "", VerdictError, "no valid trial (0 error, 0 cancelled, 0 recorded)", 0, core.Continue},
		{"errors over maxErrors", fixed(6, func(tr *spec.Trials) { tr.MaxErrors = intp(1) }), "pepepp", VerdictInconclusive, "2 error trials exceed maxErrors 1", 4, core.Continue},
		{"errors within maxErrors use the criterion", fixed(6, func(tr *spec.Trials) { tr.MaxErrors = intp(2) }), "pepepp", VerdictPass, "pass rate 1 (4/4) >= minRate 1", 4, core.Continue},
		{"sprt accepts", sequential(30, 5), "pppppppppppppppppppp", VerdictPass, "sequential test accepted p >= 0.95 after 14 trials (LLR -2.406 <= -2.251)", 14, core.Accept},
		{"sprt rejects", sequential(30, 5), "pffpfppppp", VerdictFail, "sequential test rejected p >= 0.95 after 5 trials (LLR 3.815 >= 2.89)", 5, core.Reject},
		{"sprt exhausted", sequential(8, 5), "pppfpppp", VerdictInconclusive, "sequential test reached no decision within 8 trials (LLR 0.1833)", 8, core.Exhausted},
		{"sprt undecided", sequential(30, 5), "ppppp", VerdictInconclusive, "sequential test undecided after 5 valid trials (LLR -0.8593); the trial budget was consumed by errors or the run stopped", 5, core.Continue},
		{"errors after the decision do not count", func() *spec.Scenario {
			sc := sequential(30, 5)
			sc.Spec.Trials.MaxErrors = intp(0)
			return sc
		}(), "fffffeee", VerdictFail, "sequential test rejected p >= 0.95 after 5 trials (LLR 6.931 >= 2.89)", 5, core.Reject},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := build(t, c.sc, outcomes("s", c.outcomes))
			if s.Verdict != c.verdict || s.Reason != c.reason || s.Valid != c.valid || s.Stopping.Decision != c.decision {
				t.Fatalf("got %s %q valid %d decision %s\nwant %s %q valid %d decision %s",
					s.Verdict, s.Reason, s.Valid, s.Stopping.Decision, c.verdict, c.reason, c.valid, c.decision)
			}
		})
	}
}

func TestSurplusTrialsAreListedButExcluded(t *testing.T) {
	// Rejected at trial 4 (5 outcomes); trials 5..9 were already running.
	s := build(t, sequential(30, 5), outcomes("s", "fffppfpppp"))
	if s.Verdict != VerdictFail || s.Stopping.TrialsUsed != 5 {
		t.Fatalf("verdict %s used %d", s.Verdict, s.Stopping.TrialsUsed)
	}
	if !slices.Equal(s.Stopping.Surplus, []int{5, 6, 7, 8, 9}) || len(s.Trials) != 10 {
		t.Fatalf("surplus %v trials %d", s.Stopping.Surplus, len(s.Trials))
	}
	if s.Valid != 5 || s.Passes != 2 || *s.PassRate != 0.4 {
		t.Fatalf("statistics include surplus: valid %d passes %d rate %v", s.Valid, s.Passes, *s.PassRate)
	}
	for _, tr := range s.Trials {
		want := StatsCounted
		if tr.Index >= 5 {
			want = StatsSurplus
		}
		if tr.Stats != want {
			t.Fatalf("trial %d stats %q, want %q", tr.Index, tr.Stats, want)
		}
	}
	// Signatures describe every failed trial, surplus included.
	if len(s.Signatures) != 1 || s.Signatures[0].Count != 4 {
		t.Fatalf("signatures %+v", s.Signatures)
	}
}

func TestTrialsAfterAGapAreExcluded(t *testing.T) {
	// Trials 3..5 are excluded from the statistics, so four of the six
	// planned outcomes are missing and the two counted passes decide
	// nothing.
	s := build(t, fixed(6, nil), outcomes("s", "pp.ppf"))
	if s.Valid != 2 || !slices.Equal(s.Stopping.AfterGap, []int{3, 4, 5}) || s.Verdict != VerdictInconclusive || s.Unfinished != 4 {
		t.Fatalf("valid %d after-gap %v verdict %s unfinished %d", s.Valid, s.Stopping.AfterGap, s.Verdict, s.Unfinished)
	}
}

// A fixed-count scenario whose run ended early (interrupt, CI timeout,
// cancelled distributed run) must not report a pass that rests on part of
// the planned sample. The verdict stands only when no outcome of the
// missing trials could change it.
func TestTruncatedFixedCountRun(t *testing.T) {
	cases := []struct {
		name       string
		sc         *spec.Scenario
		outcomes   string
		verdict    Verdict
		reason     string
		unfinished int
	}{
		{"two of thirty passed", fixed(30, nil), "pp", VerdictInconclusive,
			"pass rate 1 (2/2) so far, but 28 of 30 planned trials did not finish; their outcomes could change the verdict", 28},
		{"cancelled trials are unfinished", fixed(4, nil), "ppcc", VerdictInconclusive,
			"pass rate 1 (2/2) so far, but 2 of 4 planned trials did not finish; their outcomes could change the verdict", 2},
		{"a failure under minRate 1 is final", fixed(30, nil), "pf", VerdictFail,
			"pass rate 0.5 (1/2) < minRate 1 even if the 28 of 30 planned trials that did not finish had passed", 28},
		{"a failure under minRate 0.9 is not final", fixed(30, func(tr *spec.Trials) { tr.Pass.MinRate = f64(0.9) }), "pf", VerdictInconclusive,
			"pass rate 0.5 (1/2) so far, but 28 of 30 planned trials did not finish; their outcomes could change the verdict", 28},
		{"enough passes are final", fixed(30, func(tr *spec.Trials) { tr.Pass.MinRate = f64(0.5) }), strings.Repeat("p", 20), VerdictPass,
			"pass rate 1 (20/20) >= minRate 0.5 even if the 10 of 30 planned trials that did not finish had failed", 10},
		{"lower bound that no completion reaches", fixed(30, func(tr *spec.Trials) {
			tr.Pass.MinRate, tr.Pass.Criterion = f64(0.95), spec.CriterionLowerBound
		}), "ppf", VerdictFail,
			"lower bound 0.2077 of the 95% wilson interval (2/3) < minRate 0.95 even if the 27 of 30 planned trials that did not finish had passed", 27},
		// Error trials within maxErrors are outcomes the run accounted for,
		// not missing ones.
		{"errors within maxErrors are not a shortfall", fixed(5, nil), "ppepp", VerdictPass, "pass rate 1 (4/4) >= minRate 1", 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := build(t, c.sc, outcomes("s", c.outcomes))
			if s.Verdict != c.verdict || s.Reason != c.reason || s.Unfinished != c.unfinished {
				t.Fatalf("got %s %q unfinished %d\nwant %s %q unfinished %d", s.Verdict, s.Reason, s.Unfinished, c.verdict, c.reason, c.unfinished)
			}
		})
	}
	// The scenario-level JUnit testcase must not pass a truncated run.
	sc := fixed(30, nil)
	r, err := Build(testRunInfo(sc), []*spec.Scenario{sc}, map[string][]model.TrialResult{"s": outcomes("s", "pp")}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := WriteJUnit(&buf, r); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), `<skipped message="inconclusive: pass rate 1 (2/2) so far, but 28 of 30`) {
		t.Fatalf("statistical testcase is not inconclusive:\n%s", buf.String())
	}
	if ExitCode(r, nil, false) != errs.ExitInconclusive {
		t.Fatalf("exit %d", ExitCode(r, nil, false))
	}
}

// `crucible run --trials 3` on a sequential scenario whose minTrials (here
// the default, 5) exceeds the override: the runner clamps minTrials, and the
// report rebuilt from the archived scenario must do the same instead of
// failing with an invalid-spec error after every trial ran.
func TestSequentialTrialsOverrideBelowMinTrials(t *testing.T) {
	sc := scenario("s", func(sp *spec.ScenarioSpec) {
		sp.Trials.Count = 20
		sp.Trials.Sequential = &spec.Sequential{P0: 0.95, P1: 0.80}
	})
	if sc.Spec.Trials.Sequential.MinTrials != spec.DefaultSequentialMin {
		t.Fatalf("defaults: minTrials %d", sc.Spec.Trials.Sequential.MinTrials)
	}
	run := testRunInfo(sc)
	run.Scenarios[0].Trials = 3
	r, err := Build(run, []*spec.Scenario{sc}, map[string][]model.TrialResult{"s": outcomes("s", "fff")}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := r.Scenarios[0]
	if s.Planned != 3 || s.Stopping.SPRT.MaxTrials != 3 || s.Stopping.SPRT.MinTrials != 3 {
		t.Fatalf("planned %d sprt %+v", s.Planned, s.Stopping.SPRT)
	}
	if s.Verdict != VerdictFail || s.Stopping.Decision != core.Reject {
		t.Fatalf("verdict %s %q", s.Verdict, s.Reason)
	}
	if sc.Spec.Trials.Sequential.MinTrials != spec.DefaultSequentialMin {
		t.Fatal("the archived scenario was modified")
	}
}

// Two sessions with one held request each have two interleavings: a then b,
// and b then a.
var (
	scheduleAB = &model.ScheduleInfo{Strategy: spec.StrategyExhaustive, Reproducible: true,
		Choices: []string{"a@cal:0", "b@cal:0"}, Enabled: [][]string{{"a@cal:0", "b@cal:0"}, {"b@cal:0"}}}
	scheduleBA = &model.ScheduleInfo{Strategy: spec.StrategyExhaustive, Reproducible: true, Prefix: []string{"b@cal:0"},
		Choices: []string{"b@cal:0", "a@cal:0"}, Enabled: [][]string{{"a@cal:0", "b@cal:0"}, {"a@cal:0"}}}
)

func exhaustiveScenario(count, maxSchedules int) *spec.Scenario {
	return scenario("s", func(sp *spec.ScenarioSpec) {
		sp.Sessions = []spec.SessionSpec{{Name: "a"}, {Name: "b"}}
		sp.Concurrency = &spec.Concurrency{Strategy: spec.StrategyExhaustive, MaxSchedules: maxSchedules}
		sp.Trials.Count = count
	})
}

// withSchedules attaches schedules to trial results by index; a nil entry
// leaves the trial without a schedule.
func withSchedules(trials []model.TrialResult, schedules ...*model.ScheduleInfo) []model.TrialResult {
	for i := range trials {
		if i < len(schedules) && schedules[i] != nil {
			sch := *schedules[i]
			trials[i].Schedule = &sch
		}
	}
	return trials
}

func TestExhaustiveExplorationCompleteness(t *testing.T) {
	stalled := *scheduleBA
	stalled.Reproducible = false
	cases := []struct {
		name     string
		sc       *spec.Scenario
		trials   []model.TrialResult
		verdict  Verdict
		reason   string
		stop     string
		complete bool
		explored int
		budget   int
		unfinish int
		nonRepro []int
	}{
		{"every interleaving explored", exhaustiveScenario(20, 0), withSchedules(outcomes("s", "pp"), scheduleAB, scheduleBA),
			VerdictPass, "pass rate 1 (2/2) >= minRate 1 (all 2 schedules explored)", ExploreComplete, true, 2, 20, 0, nil},
		// The reviewer's case: a trial errors in setup, so it has no
		// schedule and the search cannot continue. Within maxErrors, but
		// the unexplored interleavings make a pass unknowable.
		{"setup error stops exploration", exhaustiveScenario(20, 0), withSchedules(outcomes("s", "pe"), scheduleAB, nil),
			VerdictInconclusive, "pass rate 1 (1/1) over the explored schedules, but exploration is incomplete (trial 1 recorded no schedule (verdict error), so exploration stopped after 1 of at most 20 schedules)",
			ExploreNoSchedule, false, 1, 20, 19, nil},
		{"a failing interleaving is final", exhaustiveScenario(20, 0), withSchedules(outcomes("s", "fe"), scheduleAB, nil),
			VerdictFail, "pass rate 0 (0/1) < minRate 1 whatever the unexplored schedules would show (trial 1 recorded no schedule (verdict error), so exploration stopped after 1 of at most 20 schedules)",
			ExploreNoSchedule, false, 1, 20, 19, nil},
		{"run ended", exhaustiveScenario(20, 0), withSchedules(outcomes("s", "pc"), scheduleAB),
			VerdictInconclusive, "pass rate 1 (1/1) over the explored schedules, but exploration is incomplete (the run ended after 1 of at most 20 schedules)",
			ExploreEnded, false, 1, 20, 19, nil},
		{"declared budget", exhaustiveScenario(20, 1), withSchedules(outcomes("s", "p"), scheduleAB),
			VerdictPass, "pass rate 1 (1/1) >= minRate 1 (schedule budget of 1 reached; other interleavings were not explored)",
			ExploreBudget, false, 1, 1, 0, nil},
		{"stalled schedule makes the search inexact", exhaustiveScenario(20, 0), withSchedules(outcomes("s", "pp"), scheduleAB, &stalled),
			VerdictInconclusive, "pass rate 1 (2/2) over the explored schedules, but exploration is incomplete (all 2 schedules explored; 1 schedule was decided after a scheduler stall, so interleavings may have been skipped (raise concurrency.stallTimeout))",
			ExploreComplete, false, 2, 20, 0, []int{1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := build(t, c.sc, c.trials)
			e := s.Exploration
			if e == nil {
				t.Fatal("no exploration block")
			}
			if s.Verdict != c.verdict || s.Reason != c.reason {
				t.Fatalf("got %s %q\nwant %s %q", s.Verdict, s.Reason, c.verdict, c.reason)
			}
			if e.Stop != c.stop || e.Complete != c.complete || e.Explored != c.explored || e.Budget != c.budget || s.Unfinished != c.unfinish ||
				!slices.Equal(s.NonReproducible, c.nonRepro) {
				t.Fatalf("exploration %+v unfinished %d non-reproducible %v", *e, s.Unfinished, s.NonReproducible)
			}
		})
	}
	// Non-exhaustive scenarios carry no exploration block.
	if s := build(t, fixed(2, nil), outcomes("s", "pp")); s.Exploration != nil {
		t.Fatalf("exploration on a fixed scenario: %+v", s.Exploration)
	}
}

// Exploration status reaches all three formats, and a trial whose schedule
// the seed cannot reproduce is not offered a --seed reproduction.
func TestExplorationAndReproducibilityInFormats(t *testing.T) {
	sc := exhaustiveScenario(20, 0)
	stalled := *scheduleBA
	stalled.Reproducible = false
	trials := withSchedules(outcomes("s", "pf"), scheduleAB, &stalled)
	r, err := Build(testRunInfo(sc), []*spec.Scenario{sc}, map[string][]model.TrialResult{"s": trials}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := r.Scenarios[0]
	if s.Verdict != VerdictFail || s.Trials[1].ScheduleReproducible == nil || *s.Trials[1].ScheduleReproducible || !*s.Trials[0].ScheduleReproducible {
		t.Fatalf("verdict %s %q trials %+v", s.Verdict, s.Reason, s.Trials)
	}
	var md, xmlOut, js bytes.Buffer
	if err := WriteMarkdown(&md, r); err != nil {
		t.Fatal(err)
	}
	if err := WriteJUnit(&xmlOut, r); err != nil {
		t.Fatal(err)
	}
	if err := WriteJSON(&js, r); err != nil {
		t.Fatal(err)
	}
	m := md.String()
	if strings.Contains(m, "--seed 0x") || !strings.Contains(m, "# --seed does not reproduce the schedule of trial 1 (scheduler stall); replay it") ||
		!strings.Contains(m, "explored 2 of at most 20 schedules (inexact)") {
		t.Fatalf("markdown:\n%s", m)
	}
	x := xmlOut.String()
	if !strings.Contains(x, `<property name="exploration.complete" value="false">`) ||
		!strings.Contains(x, "schedule: decided after a scheduler stall; the seed does not reproduce it, replay does") {
		t.Fatalf("junit:\n%s", x)
	}
	if !strings.Contains(js.String(), `"exploration": {`) || !strings.Contains(js.String(), `"nonReproducibleSchedules": [`) {
		t.Fatalf("json:\n%s", js.String())
	}
	back, err := ReadJSON(bytes.NewReader(js.Bytes()))
	if err != nil || back.Scenarios[0].Exploration == nil || back.Scenarios[0].Exploration.Stop != ExploreComplete {
		t.Fatalf("round trip: %v", err)
	}
}

func TestBuildIsIndependentOfResultOrder(t *testing.T) {
	sc := sequential(30, 5)
	trials := outcomes("s", "ppfppepppppfppppppppppp")
	want := build(t, sc, trials)
	rev := slices.Clone(trials)
	slices.Reverse(rev)
	got := build(t, sc, rev)
	var a, b bytes.Buffer
	if err := WriteJSON(&a, &Report{Scenarios: []Scenario{want}}); err != nil {
		t.Fatal(err)
	}
	if err := WriteJSON(&b, &Report{Scenarios: []Scenario{got}}); err != nil {
		t.Fatal(err)
	}
	if a.String() != b.String() {
		t.Fatalf("result order changed the report:\n%s\nvs\n%s", a.String(), b.String())
	}
}

func TestBuildRejectsInconsistentInput(t *testing.T) {
	sc := fixed(3, nil)
	dup := append(outcomes("s", "pp"), outcomes("s", "p")...)
	for name, trials := range map[string]map[string][]model.TrialResult{
		"duplicate index":  {"s": dup},
		"unknown scenario": {"s": outcomes("s", "p"), "other": outcomes("other", "p")},
		"misfiled trial":   {"s": outcomes("other", "p")},
	} {
		if _, err := Build(testRunInfo(sc), []*spec.Scenario{sc}, trials, Options{}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	bad := fixed(3, nil)
	bad.Spec.Trials.Sequential = &spec.Sequential{P0: 0.5, P1: 0.9, MinTrials: 1}
	if _, err := Build(testRunInfo(bad), []*spec.Scenario{bad}, nil, Options{}); !errs.Is(err, errs.KindInvalidSpec) {
		t.Errorf("invalid sequential spec: %v", err)
	}
	if _, err := Build(testRunInfo(sc), []*spec.Scenario{sc}, nil, Options{Statistics: spec.Statistics{PassK: []int{0}}}); !errs.Is(err, errs.KindUsage) {
		t.Errorf("passK 0: %v", err)
	}
}

func TestPassKAndInterval(t *testing.T) {
	sc := fixed(10, func(tr *spec.Trials) { tr.Pass.MinRate = f64(0.5) })
	r, err := Build(testRunInfo(sc), []*spec.Scenario{sc}, map[string][]model.TrialResult{"s": outcomes("s", "ppppfpppfp")},
		Options{Statistics: spec.Statistics{PassK: []int{1, 3, 11}}})
	if err != nil {
		t.Fatal(err)
	}
	s := r.Scenarios[0]
	want3, _ := stats.PassK(8, 10, 3)
	if len(s.PassK) != 3 || *s.PassK[0].Value != 0.8 || *s.PassK[1].Value != round(want3) || s.PassK[2].Value != nil {
		t.Fatalf("passK %+v", s.PassK)
	}
	iv, _ := stats.Wilson(8, 10, 0.95)
	if s.Interval.Low != round(iv.Low) || s.Interval.High != round(iv.High) || s.Interval.Method != spec.IntervalWilson {
		t.Fatalf("interval %+v, want %+v", s.Interval, iv)
	}
	if s.Flake != stats.Flaky {
		t.Fatalf("flake %q", s.Flake)
	}
}

func TestExitCodePrecedence(t *testing.T) {
	rep := func(vs ...Verdict) *Report {
		r := &Report{}
		for _, v := range vs {
			r.Scenarios = append(r.Scenarios, Scenario{Verdict: v})
		}
		return r
	}
	regression := &Comparison{Regressions: 1}
	clean := &Comparison{}
	cases := []struct {
		name  string
		r     *Report
		cmp   *Comparison
		allow bool
		want  int
	}{
		{"all pass", rep(VerdictPass, VerdictPass), nil, false, errs.ExitOK},
		{"empty", rep(), nil, false, errs.ExitOK},
		{"inconclusive", rep(VerdictPass, VerdictInconclusive), nil, false, errs.ExitInconclusive},
		{"inconclusive allowed", rep(VerdictInconclusive), nil, true, errs.ExitOK},
		{"fail beats inconclusive", rep(VerdictInconclusive, VerdictFail), nil, true, errs.ExitVerificationFailed},
		{"regression beats inconclusive", rep(VerdictInconclusive), regression, false, errs.ExitVerificationFailed},
		{"regression alone", nil, regression, false, errs.ExitVerificationFailed},
		{"no regression", nil, clean, false, errs.ExitOK},
		{"diverged beats fail", rep(VerdictFail, VerdictDiverged), regression, false, errs.ExitDiverged},
		{"error beats diverged", rep(VerdictDiverged, VerdictError, VerdictFail), nil, false, errs.ExitInfrastructure},
		{"nil everything", nil, nil, false, errs.ExitOK},
	}
	for _, c := range cases {
		if got := ExitCode(c.r, c.cmp, c.allow); got != c.want {
			t.Errorf("%s: exit %d, want %d", c.name, got, c.want)
		}
	}
}

func TestSummaryVerdictUsesPrecedence(t *testing.T) {
	s := summarize([]Scenario{{Verdict: VerdictPass}, {Verdict: VerdictInconclusive}, {Verdict: VerdictFail}})
	if s.Verdict != VerdictFail || s.Pass != 1 || s.Fail != 1 || s.Inconclusive != 1 {
		t.Fatalf("%+v", s)
	}
}

// compareReports builds baseline and candidate reports for scenarios with
// the given (baseline passes, candidate passes) out of n trials each.
func compareReports(t *testing.T, n int, counts map[string][2]int, order []string) (*Report, *Report) {
	t.Helper()
	mk := func(side int) *Report {
		var scs []*spec.Scenario
		trials := map[string][]model.TrialResult{}
		for _, name := range order {
			sc := scenario(name, func(sp *spec.ScenarioSpec) {
				sp.Trials.Count = n
				sp.Trials.Pass = &spec.PassCriterion{MinRate: f64(0)}
			})
			scs = append(scs, sc)
			c := counts[name][side]
			trials[name] = outcomes(name, strings.Repeat("p", c)+strings.Repeat("f", n-c))
		}
		r, err := Build(testRunInfo(scs...), scs, trials, Options{})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	return mk(0), mk(1)
}

func TestCompareFlagsOnlyBHSignificantRegressions(t *testing.T) {
	order := []string{"a", "b", "c", "d", "e"}
	counts := map[string][2]int{
		"a": {20, 8},  // large drop
		"b": {20, 17}, // modest drop: significant alone, not after BH
		"c": {18, 18},
		"d": {17, 19}, // improvement
		"e": {20, 19},
	}
	base, cand := compareReports(t, 20, counts, order)
	cmp, err := Compare(base, cand, CompareOptions{Test: spec.CompareBarnard, FDR: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	var ps []float64
	for _, s := range cmp.Scenarios {
		ps = append(ps, *s.PValue)
	}
	qs, _ := stats.BenjaminiHochberg(ps)
	for i, s := range cmp.Scenarios {
		if s.Regression != (qs[i] <= 0.05) || math.Abs(*s.QValue-qs[i]) > 1e-9*qs[i] {
			t.Errorf("%s: regression %v with q %v", s.Name, s.Regression, qs[i])
		}
	}
	byName := map[string]ScenarioComparison{}
	for _, s := range cmp.Scenarios {
		byName[s.Name] = s
	}
	if !byName["a"].Regression || byName["d"].Regression || byName["c"].Regression {
		t.Fatalf("regressions: %+v", cmp.Scenarios)
	}
	b := byName["b"]
	if !(*b.PValue <= 0.05 && *b.QValue > 0.05 && !b.Regression) {
		t.Fatalf("scenario b should be significant alone but not after BH: p %v q %v", *b.PValue, *b.QValue)
	}
	if cmp.Regressions != 1 {
		t.Fatalf("regressions %d", cmp.Regressions)
	}
	// Without FDR control each scenario is tested at alpha: b is flagged.
	raw, err := Compare(base, cand, CompareOptions{Test: spec.CompareBarnard, Alpha: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range raw.Scenarios {
		if s.Name == "b" && (!s.Regression || s.QValue != nil) {
			t.Fatalf("alpha mode: %+v", s)
		}
	}
	// Effect and Newcombe interval.
	d, iv, _ := stats.Newcombe(8, 20, 20, 20, 0.95)
	a := byName["a"]
	if *a.Effect != round(d) || a.EffectInterval.Low != round(iv.Low) || a.EffectInterval.High != round(iv.High) || *a.Effect != -0.6 {
		t.Fatalf("effect %v %+v, want %v %+v", *a.Effect, a.EffectInterval, d, iv)
	}
}

func TestCompareFisherAndMissingScenarios(t *testing.T) {
	base, _ := compareReports(t, 10, map[string][2]int{"a": {10, 4}, "only-base": {10, 10}}, []string{"a", "only-base"})
	_, cand := compareReports(t, 10, map[string][2]int{"a": {10, 4}, "only-cand": {10, 10}}, []string{"only-cand", "a"})
	cmp, err := Compare(base, cand, CompareOptions{Test: spec.CompareFisher, FDR: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cmp.OnlyBaseline, []string{"only-base"}) || !slices.Equal(cmp.OnlyCandidate, []string{"only-cand"}) || len(cmp.Scenarios) != 1 {
		t.Fatalf("%+v", cmp)
	}
	want, _ := stats.Fisher(stats.Table{A: 4, B: 6, C: 10, D: 0}, stats.Less)
	if *cmp.Scenarios[0].PValue != round(want) || !cmp.Scenarios[0].Regression {
		t.Fatalf("fisher p %v, want %v", *cmp.Scenarios[0].PValue, want)
	}
}

func TestCompareUntestableAndInvalidOptions(t *testing.T) {
	base, cand := compareReports(t, 5, map[string][2]int{"a": {5, 5}}, []string{"a"})
	// A candidate whose scenario produced no valid trial is reported but
	// not tested.
	cand.Scenarios[0].Valid, cand.Scenarios[0].Passes = 0, 0
	cmp, err := Compare(base, cand, CompareOptions{FDR: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	if s := cmp.Scenarios[0]; s.Testable || s.PValue != nil || s.Regression || cmp.Test != spec.CompareBarnard {
		t.Fatalf("%+v", s)
	}
	for name, o := range map[string]CompareOptions{
		"test":       {Test: "chi2", FDR: 0.05},
		"fdr":        {FDR: 1.2},
		"alpha":      {FDR: 0, Alpha: 0},
		"confidence": {FDR: 0.05, Confidence: 2},
	} {
		if _, err := Compare(base, cand, o); !errs.Is(err, errs.KindUsage) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := Compare(nil, cand, CompareOptions{FDR: 0.05}); !errs.Is(err, errs.KindUsage) {
		t.Errorf("nil baseline: %v", err)
	}
}

func TestJSONRoundTripAndSchema(t *testing.T) {
	sc := fixed(4, nil)
	r, err := Build(testRunInfo(sc), []*spec.Scenario{sc}, map[string][]model.TrialResult{"s": outcomes("s", "pfpe")}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := WriteJSON(&buf, r); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), `"schema": "crucible.report/v1"`) {
		t.Fatalf("schema missing:\n%s", buf.String())
	}
	back, err := ReadJSON(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var again bytes.Buffer
	if err := WriteJSON(&again, back); err != nil {
		t.Fatal(err)
	}
	if again.String() != buf.String() {
		t.Fatalf("round trip changed the report")
	}
	for name, doc := range map[string]string{
		"other schema":  `{"schema": "crucible.report/v0"}`,
		"unknown field": `{"schema": "crucible.report/v1", "extra": 1}`,
		"trailing":      `{"schema": "crucible.report/v1"} {}`,
		"not json":      `<xml/>`,
	} {
		if _, err := ReadJSON(strings.NewReader(doc)); !errs.Is(err, errs.KindUsage) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// JUnit output must be well-formed XML with one testcase per trial plus
// one statistical testcase per scenario, and consistent counters.
func TestJUnitWellFormed(t *testing.T) {
	scs := []*spec.Scenario{sequential(30, 5), scenario("b", func(sp *spec.ScenarioSpec) { sp.Trials.Count = 3 })}
	scs[0].Metadata.Name = "a"
	trials := map[string][]model.TrialResult{"a": outcomes("a", "fffppfpp"), "b": outcomes("b", "pec")}
	r, err := Build(testRunInfo(scs...), scs, trials, Options{})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := WriteJUnit(&buf, r); err != nil {
		t.Fatal(err)
	}
	dec := xml.NewDecoder(bytes.NewReader(buf.Bytes()))
	for {
		_, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("malformed XML: %v\n%s", err, buf.String())
		}
	}
	var doc junitSuites
	if err := xml.Unmarshal(buf.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Suites) != 2 {
		t.Fatalf("%d suites", len(doc.Suites))
	}
	for i, s := range doc.Suites {
		n := len(trials[s.Name])
		if len(s.Cases) != n+1 || s.Tests != n+1 || s.Cases[n].Name != StatisticalCaseName || s.Name != r.Scenarios[i].Name {
			t.Fatalf("suite %s: %d cases (tests=%d), want %d + statistical", s.Name, len(s.Cases), s.Tests, n)
		}
		f, e, sk := 0, 0, 0
		for _, c := range s.Cases {
			if c.Failure != nil {
				f++
			}
			if c.Error != nil {
				e++
			}
			if c.Skipped != nil {
				sk++
			}
		}
		if f != s.Failures || e != s.Errors || sk != s.Skipped {
			t.Fatalf("suite %s counters %d/%d/%d, cases %d/%d/%d", s.Name, s.Failures, s.Errors, s.Skipped, f, e, sk)
		}
	}
	a := doc.Suites[0]
	// Rejected after 5 trials: trials 5..7 are surplus and skipped; the
	// statistical case fails.
	if a.Cases[0].Failure == nil || !strings.Contains(a.Cases[0].Failure.Message, "[assert:one-booking]") ||
		a.Cases[5].Skipped == nil || a.Cases[8].Failure == nil {
		t.Fatalf("suite a cases: %+v", a.Cases)
	}
	b := doc.Suites[1]
	if b.Cases[1].Error == nil || b.Cases[2].Skipped == nil || b.Cases[3].Failure != nil || b.Cases[3].Error != nil {
		t.Fatalf("suite b cases: %+v", b.Cases)
	}
}

// A replay re-executes the trials the operator selected, which keep their
// original indexes. Their outcomes form a sequence of their own: a replay of
// trial 2 alone is one valid outcome, not one waiting behind trials 0 and 1.
// A live run with the same indexes still excludes them (after a gap).
func TestReplayOfSelectedTrials(t *testing.T) {
	cases := []struct {
		name     string
		sc       *spec.Scenario
		outcomes string
		mode     model.RunMode
		valid    int
		verdict  Verdict
		afterGap []int
	}{
		{"one failing trial", fixed(1, nil), "..f", model.ModeReplay, 1, VerdictFail, nil},
		{"two passing trials", fixed(2, nil), ".p..p", model.ModeReplay, 2, VerdictPass, nil},
		{"a whole run", fixed(3, nil), "ppf", model.ModeReplay, 3, VerdictFail, nil},
		{"sequential scenario", sequential(2, 1), ".f.f", model.ModeReplay, 2, VerdictInconclusive, nil},
		{"live run with a gap", fixed(3, nil), "..f", model.ModeLive, 0, VerdictError, []int{2}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := testRunInfo(tc.sc)
			run.Mode = tc.mode
			r, err := Build(run, []*spec.Scenario{tc.sc}, map[string][]model.TrialResult{"s": outcomes("s", tc.outcomes)}, Options{})
			if err != nil {
				t.Fatal(err)
			}
			s := r.Scenarios[0]
			if s.Valid != tc.valid || s.Verdict != tc.verdict || !slices.Equal(s.Stopping.AfterGap, tc.afterGap) {
				t.Fatalf("valid %d verdict %s (%s) after-gap %v", s.Valid, s.Verdict, s.Reason, s.Stopping.AfterGap)
			}
			if tc.mode == model.ModeReplay {
				for _, tr := range s.Trials {
					if tr.Stats != StatsCounted {
						t.Fatalf("trial %d stats %q, want counted", tr.Index, tr.Stats)
					}
				}
			}
		})
	}
}
