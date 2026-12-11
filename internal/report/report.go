// Package report turns trial results into the run report (schema
// crucible.report/v1) and renders it as JSON for machines, JUnit XML for CI
// and Markdown for pull-request comments. It also compares two reports for
// regressions, explains single trials as a timeline, and maps a report to
// the process exit code.
//
// Build is a pure function of the run, the scenarios and the recorded trial
// results: it re-runs each scenario's stopping rule over the valid outcomes
// in trial-index order, so a report rebuilt from a run directory, from the
// coordinator, or after a replay states the same verdicts as the run that
// produced the trials.
package report

import (
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/sched"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/stats"
)

// Schema identifies the report format. Readers reject other values.
const Schema = "crucible.report/v1"

// Verdict is a scenario's statistical verdict.
type Verdict string

const (
	// VerdictPass: the sequential test accepted, or the pass criterion held.
	VerdictPass Verdict = "pass"
	// VerdictFail: the sequential test rejected, or the pass criterion did
	// not hold.
	VerdictFail Verdict = "fail"
	// VerdictInconclusive: too many error trials; the sequential test
	// reached no decision within the trial budget; or outcomes are missing
	// (a fixed-count run that ended early, an exhaustive exploration that
	// stopped before its search or budget was exhausted) and they could
	// still change the verdict.
	VerdictInconclusive Verdict = "inconclusive"
	// VerdictError: no valid trial, so nothing can be said.
	VerdictError Verdict = "error"
	// VerdictDiverged: a replayed trial did not match its recording.
	VerdictDiverged Verdict = "diverged"
)

// Trial statistics membership.
const (
	// StatsCounted: a valid outcome consumed by the stopping rule; it enters
	// every statistic.
	StatsCounted = "counted"
	// StatsSurplus: a valid outcome after the stopping rule decided
	// (trials already running when the decision was reached).
	StatsSurplus = "surplus"
	// StatsAfterGap: a valid outcome that could not be consumed in index
	// order because a lower trial index has no recorded result.
	StatsAfterGap = "after-gap"
	// StatsNotValid: error, diverged or cancelled trials, which are never
	// statistical observations.
	StatsNotValid = "not-valid"
)

// DefaultMaxExamples is the number of example trials listed per failure
// signature.
const DefaultMaxExamples = 3

// Options configures Build.
type Options struct {
	// Statistics are the project statistics settings: the default
	// confidence and interval (used when a scenario's pass criterion does
	// not set them), the pass^k values to estimate, and compare.fdr, the
	// false discovery rate for fault attribution.
	Statistics spec.Statistics
	// AllowInconclusive records the --allow-inconclusive policy in the
	// report; ExitCode takes it as an argument.
	AllowInconclusive bool
	// MaxExamples bounds the example trials per failure signature
	// (DefaultMaxExamples when 0).
	MaxExamples int
}

// Report is the crucible.report/v1 document.
type Report struct {
	Schema    string     `json:"schema"`
	Run       model.Run  `json:"run"`
	Settings  Settings   `json:"settings"`
	Summary   Summary    `json:"summary"`
	Scenarios []Scenario `json:"scenarios"`
	// Comparison is set when the run was compared with a baseline.
	Comparison *Comparison `json:"comparison,omitempty"`
}

// Settings records the statistics configuration the report was built with.
type Settings struct {
	Confidence        float64 `json:"confidence"`
	Interval          string  `json:"interval"`
	PassK             []int   `json:"passK"`
	FDR               float64 `json:"fdr"`
	AllowInconclusive bool    `json:"allowInconclusive"`
}

// Summary aggregates scenario verdicts.
type Summary struct {
	// Verdict is the most severe scenario verdict, in the order error,
	// diverged, fail, inconclusive, pass (the exit-code precedence).
	Verdict      Verdict `json:"verdict"`
	Scenarios    int     `json:"scenarios"`
	Pass         int     `json:"pass"`
	Fail         int     `json:"fail"`
	Inconclusive int     `json:"inconclusive"`
	Error        int     `json:"error"`
	Diverged     int     `json:"diverged"`
	Trials       int     `json:"trials"`
}

// Scenario is the report of one scenario.
type Scenario struct {
	Name       string `json:"name"`
	SpecDigest string `json:"specDigest,omitempty"`
	// Source is the scenario file as given to the run, when known.
	Source  string  `json:"source,omitempty"`
	Verdict Verdict `json:"verdict"`
	// Reason explains the verdict in one line.
	Reason string `json:"reason"`
	// Planned is the planned (maximum) number of trials.
	Planned   int    `json:"planned"`
	Counts    Counts `json:"counts"`
	MaxErrors int    `json:"maxErrors"`
	// Valid and Passes count the outcomes that entered the statistics.
	Valid  int `json:"valid"`
	Passes int `json:"passes"`
	// PassRate, Interval and PassK are absent when Valid is 0.
	PassRate *float64        `json:"passRate,omitempty"`
	Interval *stats.Interval `json:"interval,omitempty"`
	PassK    []PassK         `json:"passK,omitempty"`
	Stopping Stopping        `json:"stopping"`
	// Criterion is the fixed-count pass criterion; absent for sequential
	// scenarios, whose verdict is the test decision.
	Criterion *Criterion `json:"criterion,omitempty"`
	// Unfinished counts the trials of a fixed-count scenario that the run
	// planned but that produced no usable outcome (cancelled, never run, or
	// recorded after a missing lower index); for an exhaustive exploration
	// that ended early, the schedules left within the budget. A pass or
	// fail verdict with Unfinished > 0 holds whatever those trials would
	// have shown; otherwise the verdict is inconclusive.
	Unfinished int `json:"unfinished,omitempty"`
	// Exploration describes an exhaustive interleaving exploration; absent
	// for other strategies.
	Exploration *Exploration `json:"exploration,omitempty"`
	// NonReproducible lists the trials whose interleaving schedule is not
	// reproducible from the seed: the scheduler stalled and decided on a
	// partial enabled set. Only replay reproduces those trials.
	NonReproducible  []int                  `json:"nonReproducibleSchedules,omitempty"`
	Flake            stats.FlakeClass       `json:"flake,omitempty"`
	Signatures       []stats.SignatureGroup `json:"signatures"`
	FaultAttribution []stats.Attribution    `json:"faultAttribution"`
	Trials           []Trial                `json:"trials"`
}

// Counts are trial verdict counts over every recorded trial.
type Counts struct {
	Total     int `json:"total"`
	Pass      int `json:"pass"`
	Fail      int `json:"fail"`
	Error     int `json:"error"`
	Diverged  int `json:"diverged"`
	Cancelled int `json:"cancelled"`
}

// PassK is one pass^k estimate; Value is absent when k exceeds the number
// of valid trials.
type PassK struct {
	K     int      `json:"k"`
	Value *float64 `json:"value,omitempty"`
}

// Stopping records how the stopping rule consumed the trials.
type Stopping struct {
	// Rule is "fixed" or "sprt".
	Rule     string        `json:"rule"`
	Decision core.Decision `json:"decision"`
	// TrialsUsed is the number of valid outcomes the rule consumed.
	TrialsUsed int `json:"trialsUsed"`
	// Surplus and AfterGap list trial indexes excluded from the statistics.
	Surplus  []int            `json:"surplus,omitempty"`
	AfterGap []int            `json:"afterGap,omitempty"`
	SPRT     *stats.SPRTState `json:"sprt,omitempty"`
}

// Exploration stop reasons.
const (
	// ExploreComplete: the depth-first search has no successor schedule.
	ExploreComplete = "complete"
	// ExploreBudget: the planned trials, bounded by
	// concurrency.maxSchedules, were used up with schedules unexplored.
	ExploreBudget = "budget"
	// ExploreDecided: the sequential test decided before the search ended.
	ExploreDecided = "decided"
	// ExploreNoSchedule: a trial recorded no schedule (it failed before
	// any scheduling decision, for example in setup), so no successor could
	// be derived and exploration stopped.
	ExploreNoSchedule = "no-schedule"
	// ExploreEnded: the run ended (interrupted, cancelled or failed) before
	// any of the above.
	ExploreEnded = "ended"
)

// Exploration is the outcome of an exhaustive interleaving exploration,
// derived from the recorded schedules: trials run one after another, each
// forced through the successor of the previous trial's schedule, so the
// trials from index 0 up to the first gap are the explored schedules.
type Exploration struct {
	// Budget is the most schedules the run could explore: the planned
	// trials, bounded by concurrency.maxSchedules.
	Budget int `json:"budget"`
	// Explored counts the trials, from index 0 without a gap, that ran a
	// recorded schedule.
	Explored int `json:"explored"`
	// Stop is complete, budget, decided, no-schedule or ended.
	Stop string `json:"stop"`
	// NonReproducible counts explored schedules decided after a scheduler
	// stall. Their enabled sets are partial, so the search may have
	// skipped interleavings below them.
	NonReproducible int `json:"nonReproducible,omitempty"`
	// Complete is true when Stop is complete and every explored schedule
	// was reproducible: every interleaving the search distinguishes ran.
	Complete bool `json:"complete"`
	// Reason states the outcome in one line.
	Reason string `json:"reason"`
}

// Criterion is the evaluated pass criterion of a fixed-count scenario.
type Criterion struct {
	// Criterion is observed or lower-bound.
	Criterion string  `json:"criterion"`
	MinRate   float64 `json:"minRate"`
	// Value is the compared quantity: the pass rate or the interval's lower
	// bound.
	Value float64 `json:"value"`
	// Met is the criterion on the outcomes observed. When outcomes are
	// missing (Scenario.Unfinished, or an inexact exploration) the verdict
	// also requires that the remaining outcomes could not change it.
	Met bool `json:"met"`

	open *openOutcome
}

// openOutcome is the criterion evaluated at the extreme completions of a
// sample with missing outcomes.
type openOutcome struct {
	worst, best bool
}

// Trial summarizes one trial in the report.
type Trial struct {
	Index       int           `json:"index"`
	Attempt     int           `json:"attempt"`
	Seed        seed.Seed     `json:"seed"`
	Verdict     model.Verdict `json:"verdict"`
	Reason      string        `json:"reason,omitempty"`
	Error       string        `json:"error,omitempty"`
	Signature   []string      `json:"signature,omitempty"`
	FaultsFired []string      `json:"faultsFired,omitempty"`
	DurationMS  int64         `json:"durationMs"`
	Divergences int           `json:"divergences,omitempty"`
	Worker      string        `json:"worker,omitempty"`
	// ScheduleReproducible is set for trials that ran under an
	// interleaving scheduler: false when a stall forced a decision on a
	// partial enabled set, so re-running with the seed does not reproduce
	// the release order (replay does).
	ScheduleReproducible *bool `json:"scheduleReproducible,omitempty"`
	// Stats is counted, surplus, after-gap or not-valid.
	Stats string `json:"stats"`
}

// Build assembles the report of a run. scenarios are the defaulted scenario
// specifications in report order; trials maps a scenario name to its
// recorded trial results (any order). Every scenario gets a section, even
// without trials (verdict error); trials for a scenario not in scenarios,
// and duplicate trial indexes, are errors.
func Build(run model.Run, scenarios []*spec.Scenario, trials map[string][]model.TrialResult, opts Options) (*Report, error) {
	const op = "report.build"
	st := opts.Statistics
	if st.Confidence == 0 {
		st.Confidence = spec.DefaultConfidence
	}
	if st.Interval == "" {
		st.Interval = spec.IntervalWilson
	}
	if len(st.PassK) == 0 {
		st.PassK = []int{1}
	}
	if st.Compare.FDR == 0 {
		st.Compare.FDR = spec.DefaultFDR
	}
	for _, k := range st.PassK {
		if k < 1 {
			return nil, errs.Newf(errs.KindUsage, op, "statistics.passK values must be at least 1, got %d", k)
		}
	}
	if opts.MaxExamples <= 0 {
		opts.MaxExamples = DefaultMaxExamples
	}
	known := map[string]bool{}
	for _, sc := range scenarios {
		if sc == nil {
			return nil, errs.New(errs.KindInternal, op, "nil scenario")
		}
		if known[sc.Metadata.Name] {
			return nil, errs.Newf(errs.KindInternal, op, "scenario %q listed twice", sc.Metadata.Name)
		}
		known[sc.Metadata.Name] = true
	}
	for name := range trials {
		if !known[name] {
			return nil, errs.Newf(errs.KindInternal, op, "trial results for scenario %q, which is not part of the report", name)
		}
	}
	r := &Report{
		Schema: Schema,
		Run:    run,
		Settings: Settings{Confidence: st.Confidence, Interval: st.Interval, PassK: append([]int(nil), st.PassK...),
			FDR: st.Compare.FDR, AllowInconclusive: opts.AllowInconclusive},
		Scenarios: make([]Scenario, 0, len(scenarios)),
	}
	for _, sc := range scenarios {
		s, err := buildScenario(run, sc, trials[sc.Metadata.Name], st, opts)
		if err != nil {
			return nil, err
		}
		r.Scenarios = append(r.Scenarios, *s)
	}
	r.Summary = summarize(r.Scenarios)
	return r, nil
}

func buildScenario(run model.Run, sc *spec.Scenario, results []model.TrialResult, st spec.Statistics, opts Options) (*Scenario, error) {
	name := sc.Metadata.Name
	s := &Scenario{Name: name, Signatures: []stats.SignatureGroup{}, FaultAttribution: []stats.Attribution{}, Trials: []Trial{}}
	if sc.Source != nil {
		s.Source, s.SpecDigest = sc.Source.Path, sc.Source.Digest
	}
	s.Planned = sc.Spec.Trials.Count
	for _, ref := range run.Scenarios {
		if ref.Name == name {
			if ref.Trials > 0 {
				s.Planned = ref.Trials
			}
			if ref.SpecDigest != "" {
				s.SpecDigest = ref.SpecDigest
			}
		}
	}
	// The run's planned count reflects a --trials override; the archived
	// scenario does not. Derive the rule exactly as the runner and the
	// coordinator do, or a sequential minTrials above the override makes
	// the report unbuildable for a run that executed.
	tspec := sc.Spec.Trials.WithCount(s.Planned)
	s.MaxErrors = spec.DefaultMaxErrors
	if tspec.MaxErrors != nil {
		s.MaxErrors = *tspec.MaxErrors
	}
	rule, err := stats.NewStoppingRule(&tspec)
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, "report.build", err, "scenario "+name)
	}
	s.Stopping.Rule = "fixed"
	if tspec.Sequential != nil {
		s.Stopping.Rule = "sprt"
	}

	sorted := slices.Clone(results)
	slices.SortStableFunc(sorted, func(a, b model.TrialResult) int { return a.Index - b.Index })
	// The statistics consume outcomes in trial-index order from index 0, so
	// a parallel or distributed run decides as a sequential one would. A
	// replay is different: it re-executes the trials the operator selected
	// (often one failing trial), which keep their original indexes. Their
	// outcomes are consumed in index order as a sequence of their own;
	// otherwise a replay of trial 2 alone would wait forever for trials 0
	// and 1 and report no valid trial.
	subset := false
	if run.Mode == model.ModeReplay {
		for i := range sorted {
			if sorted[i].Index != i {
				subset = true
				break
			}
		}
	}
	pos := func(index int) int { return index }
	indexAt := func(p int) int { return p }
	if subset {
		ranks := make(map[int]int, len(sorted))
		for i := range sorted {
			ranks[sorted[i].Index] = i
		}
		pos = func(index int) int { return ranks[index] }
		indexAt = func(p int) int { return sorted[p].Index }
	}
	toIndexes := func(ps []int) []int {
		out := make([]int, len(ps))
		for i, p := range ps {
			out[i] = indexAt(p)
		}
		return out
	}
	seq := stats.NewSequencer(rule)
	for i := range sorted {
		t := &sorted[i]
		if t.Scenario != "" && t.Scenario != name {
			return nil, errs.Newf(errs.KindInternal, "report.build", "trial %d filed under scenario %q belongs to %q", t.Index, name, t.Scenario)
		}
		if _, err := seq.Add(pos(t.Index), t.Verdict); err != nil {
			return nil, errs.Wrap(errs.KindConflict, "report.build", err, "scenario "+name)
		}
	}
	used := toIndexes(seq.Used())
	surplus, afterGap := toIndexes(seq.Surplus()), toIndexes(seq.Waiting())
	s.Stopping.Decision = rule.Decision()
	s.Stopping.TrialsUsed = rule.Observed()
	s.Stopping.Surplus = surplus
	// Waiting holds every recorded index above the first gap, valid or not;
	// only valid outcomes were withheld from the statistics.
	byIndex := map[int]*model.TrialResult{}
	for i := range sorted {
		byIndex[sorted[i].Index] = &sorted[i]
	}
	for _, i := range afterGap {
		if byIndex[i].Verdict.Counts() {
			s.Stopping.AfterGap = append(s.Stopping.AfterGap, i)
		}
	}
	if sp, ok := rule.(*stats.SPRT); ok {
		state := sp.State()
		state.LLR, state.AcceptBound, state.RejectBound = round(state.LLR), round(state.AcceptBound), round(state.RejectBound)
		s.Stopping.SPRT = &state
	}

	membership := map[int]string{}
	for _, i := range used {
		membership[i] = StatsCounted
	}
	for _, i := range surplus {
		membership[i] = StatsSurplus
	}
	for _, i := range s.Stopping.AfterGap {
		membership[i] = StatsAfterGap
	}
	// Errors count towards maxErrors only up to the trial at which the rule
	// decided: errors among trials still running after a decision cannot
	// undo it.
	decidedAt := math.MaxInt
	if s.Stopping.Decision != core.Continue && len(used) > 0 {
		decidedAt = pos(used[len(used)-1])
	}
	var counted []model.TrialResult
	errorsBeforeDecision := 0
	// Error trials in the contiguous prefix from index 0 are the error
	// outcomes the stopping rule has accounted for.
	errorsInPrefix, prefixEnd := 0, seq.Next()
	for i := range sorted {
		t := &sorted[i]
		s.Counts.Total++
		switch t.Verdict {
		case model.VerdictPass:
			s.Counts.Pass++
		case model.VerdictFail:
			s.Counts.Fail++
		case model.VerdictError:
			s.Counts.Error++
			if pos(t.Index) <= decidedAt {
				errorsBeforeDecision++
			}
			if pos(t.Index) < prefixEnd {
				errorsInPrefix++
			}
		case model.VerdictDiverged:
			s.Counts.Diverged++
		case model.VerdictCancelled:
			s.Counts.Cancelled++
		}
		m := membership[t.Index]
		if m == "" {
			m = StatsNotValid
		}
		if m == StatsCounted {
			counted = append(counted, *t)
			if t.Verdict == model.VerdictPass {
				s.Passes++
			}
		}
		tr := Trial{
			Index: t.Index, Attempt: t.Attempt, Seed: t.Seed, Verdict: t.Verdict, Reason: t.Reason, Error: t.Error,
			FaultsFired: t.FaultsFired, Divergences: t.Divergences, Worker: t.Worker, Stats: m,
		}
		if !t.Finished.IsZero() && !t.Started.IsZero() {
			tr.DurationMS = t.Finished.Sub(t.Started).Milliseconds()
		}
		if t.Verdict == model.VerdictFail {
			tr.Signature = stats.Signature(t)
		}
		if t.Schedule != nil {
			tr.ScheduleReproducible = ptr(t.Schedule.Reproducible)
			if !t.Schedule.Reproducible {
				s.NonReproducible = append(s.NonReproducible, t.Index)
			}
		}
		s.Trials = append(s.Trials, tr)
	}
	s.Valid = len(counted)

	// Missing outcomes: a fixed-count scenario must have an outcome for
	// every planned trial before its criterion is evaluated as final; an
	// exhaustive exploration must have run every schedule it could reach
	// within its budget. A sequential test accounts for missing outcomes
	// itself (it stays undecided).
	unbounded := false
	// Whether an exploration was complete is a property of the run that
	// explored; a replay of some of its trials re-executes recorded
	// schedules and explores nothing.
	if sc.Spec.Concurrency != nil && sc.Spec.Concurrency.Strategy == spec.StrategyExhaustive && !subset {
		e := exploration(sc, s.Planned, s.Stopping.Decision, byIndex)
		s.Exploration = e
		if e.Stop == ExploreNoSchedule || e.Stop == ExploreEnded {
			s.Unfinished = max(0, e.Budget-e.Explored)
		}
		// Schedules decided after a stall have partial enabled sets, so
		// the number of interleavings the search skipped is unknown.
		unbounded = e.NonReproducible > 0
	} else if s.Stopping.Rule == "fixed" {
		s.Unfinished = max(0, s.Planned-s.Valid-errorsInPrefix)
	}

	pass := tspec.Pass
	if pass == nil {
		pass = &spec.PassCriterion{}
	}
	conf, method := pass.Confidence, pass.Interval
	if conf == 0 {
		conf = st.Confidence
	}
	if method == "" {
		method = st.Interval
	}
	minRate := 1.0
	if pass.MinRate != nil {
		minRate = *pass.MinRate
	}
	criterion := pass.Criterion
	if criterion == "" {
		criterion = spec.CriterionObserved
	}
	if s.Valid > 0 {
		rate := float64(s.Passes) / float64(s.Valid)
		s.PassRate = ptr(round(rate))
		raw, err := stats.ProportionInterval(method, s.Passes, s.Valid, conf)
		if err != nil {
			return nil, errs.Wrap(errs.KindInvalidSpec, "report.build", err, "scenario "+name)
		}
		iv := raw
		iv.Low, iv.High = round(raw.Low), round(raw.High)
		s.Interval = &iv
		for _, k := range st.PassK {
			pk := PassK{K: k}
			if k <= s.Valid {
				v, err := stats.PassK(s.Passes, s.Valid, k)
				if err != nil {
					return nil, err
				}
				pk.Value = ptr(round(v))
			}
			s.PassK = append(s.PassK, pk)
		}
		s.Flake = stats.ClassifyFlake(s.Passes, s.Valid)
		if s.Stopping.Rule == "fixed" {
			c := &Criterion{Criterion: criterion, MinRate: minRate, Value: *s.PassRate}
			if criterion == spec.CriterionLowerBound {
				c.Value = iv.Low
			}
			if c.Met, err = meets(criterion, minRate, s.Passes, s.Valid, method, conf); err != nil {
				return nil, errs.Wrap(errs.KindInvalidSpec, "report.build", err, "scenario "+name)
			}
			s.Criterion = c
			if s.Unfinished > 0 || unbounded {
				worst, best, err := completions(criterion, minRate, s.Passes, s.Valid, s.Unfinished, unbounded, method, conf)
				if err != nil {
					return nil, errs.Wrap(errs.KindInvalidSpec, "report.build", err, "scenario "+name)
				}
				c.open = &openOutcome{worst: worst, best: best}
			}
		}
	}
	s.Signatures = stats.GroupSignatures(sorted, opts.MaxExamples)
	attr, err := stats.FaultAttribution(sc.Spec.Faults, counted, st.Compare.FDR)
	if err != nil {
		return nil, err
	}
	for i := range attr {
		attr[i].PValue = roundPtr(attr[i].PValue)
		attr[i].QValue = roundPtr(attr[i].QValue)
	}
	s.FaultAttribution = attr
	s.Verdict, s.Reason = verdict(s, errorsBeforeDecision, conf, method)
	return s, nil
}

// verdict applies the scenario verdict rules in precedence order.
func verdict(s *Scenario, errorsBeforeDecision int, conf float64, method string) (Verdict, string) {
	switch {
	case s.Counts.Diverged > 0:
		return VerdictDiverged, fmt.Sprintf("%d %s diverged from the recording", s.Counts.Diverged, plural(s.Counts.Diverged, "trial", "trials"))
	case s.Valid == 0:
		return VerdictError, fmt.Sprintf("no valid trial (%d error, %d cancelled, %d recorded)", s.Counts.Error, s.Counts.Cancelled, s.Counts.Total)
	case errorsBeforeDecision > s.MaxErrors:
		return VerdictInconclusive, fmt.Sprintf("%d error trials exceed maxErrors %d", errorsBeforeDecision, s.MaxErrors)
	}
	if sp := s.Stopping.SPRT; sp != nil {
		// The test accounts for missing outcomes itself: without enough of
		// them it stays undecided, which is inconclusive.
		var v Verdict
		var reason string
		switch s.Stopping.Decision {
		case core.Accept:
			v, reason = VerdictPass, fmt.Sprintf("sequential test accepted p >= %s after %d trials (LLR %s <= %s)",
				fmtFloat(sp.P0), s.Stopping.TrialsUsed, fmtFloat(sp.LLR), fmtFloat(sp.AcceptBound))
		case core.Reject:
			v, reason = VerdictFail, fmt.Sprintf("sequential test rejected p >= %s after %d trials (LLR %s >= %s)",
				fmtFloat(sp.P0), s.Stopping.TrialsUsed, fmtFloat(sp.LLR), fmtFloat(sp.RejectBound))
		case core.Exhausted:
			v, reason = VerdictInconclusive, fmt.Sprintf("sequential test reached no decision within %d trials (LLR %s)", s.Stopping.TrialsUsed, fmtFloat(sp.LLR))
		default:
			v, reason = VerdictInconclusive, fmt.Sprintf("sequential test undecided after %d valid trials (LLR %s); the trial budget was consumed by errors or the run stopped", s.Stopping.TrialsUsed, fmtFloat(sp.LLR))
		}
		if e := s.Exploration; e != nil {
			reason += " (" + e.Reason + ")"
		}
		return v, reason
	}
	c := s.Criterion
	what := fmt.Sprintf("pass rate %s (%d/%d)", fmtFloat(c.Value), s.Passes, s.Valid)
	if c.Criterion == spec.CriterionLowerBound {
		what = fmt.Sprintf("lower bound %s of the %s%% %s interval (%d/%d)", fmtFloat(c.Value), fmtFloat(conf*100), method, s.Passes, s.Valid)
	}
	minRate := fmtFloat(c.MinRate)
	e := s.Exploration
	if o := c.open; o != nil {
		switch {
		case o.worst && o.best && e != nil:
			return VerdictPass, fmt.Sprintf("%s >= minRate %s whatever the unexplored schedules would show (%s)", what, minRate, e.Reason)
		case o.worst && o.best:
			return VerdictPass, fmt.Sprintf("%s >= minRate %s even if the %d of %d planned trials that did not finish had failed", what, minRate, s.Unfinished, s.Planned)
		case !o.worst && !o.best && e != nil:
			return VerdictFail, fmt.Sprintf("%s < minRate %s whatever the unexplored schedules would show (%s)", what, minRate, e.Reason)
		case !o.worst && !o.best:
			return VerdictFail, fmt.Sprintf("%s < minRate %s even if the %d of %d planned trials that did not finish had passed", what, minRate, s.Unfinished, s.Planned)
		case e != nil:
			return VerdictInconclusive, fmt.Sprintf("%s over the explored schedules, but exploration is incomplete (%s)", what, e.Reason)
		default:
			return VerdictInconclusive, fmt.Sprintf("%s so far, but %d of %d planned trials did not finish; their outcomes could change the verdict", what, s.Unfinished, s.Planned)
		}
	}
	cmp, v := ">=", VerdictPass
	if !c.Met {
		cmp, v = "<", VerdictFail
	}
	reason := fmt.Sprintf("%s %s minRate %s", what, cmp, minRate)
	if e != nil {
		reason += " (" + e.Reason + ")"
	}
	return v, reason
}

// completions evaluates the pass criterion at the two extreme completions
// of a sample of passes out of valid outcomes with missing more outcomes:
// every missing outcome a failure (worst) and every one a pass (best). Both
// the observed rate and the Wilson and Clopper-Pearson lower bounds
// increase with the number of passes at a fixed sample size, so the
// criterion is the same for every completion exactly when worst == best.
// With unbounded, the number of missing outcomes is unknown and arbitrarily
// large: the rate and the lower bound then approach 0 (worst) and 1 (best),
// and a lower bound never reaches 1 on a finite sample.
func completions(criterion string, minRate float64, passes, valid, missing int, unbounded bool, method string, conf float64) (worst, best bool, err error) {
	if unbounded {
		worst = minRate <= 0
		best = minRate < 1 || (criterion != spec.CriterionLowerBound && passes == valid)
		return worst, best, nil
	}
	if worst, err = meets(criterion, minRate, passes, valid+missing, method, conf); err != nil {
		return false, false, err
	}
	best, err = meets(criterion, minRate, passes+missing, valid+missing, method, conf)
	return worst, best, err
}

// meets evaluates the pass criterion on passes out of n valid outcomes.
func meets(criterion string, minRate float64, passes, n int, method string, conf float64) (bool, error) {
	if criterion == spec.CriterionLowerBound {
		iv, err := stats.ProportionInterval(method, passes, n, conf)
		if err != nil {
			return false, err
		}
		return iv.Low >= minRate, nil
	}
	// Compare counts rather than rates so that, for example, 9/10 against
	// minRate 0.9 is met despite rounding.
	return float64(passes) >= minRate*float64(n)-1e-9, nil
}

// exploration reconstructs the outcome of an exhaustive exploration from
// the recorded trials. The trials ran one after another, trial i+1 forced
// through the successor of trial i's schedule, so the explored schedules
// are those of the trials from index 0 up to the first missing, cancelled
// or schedule-less trial, and the search was complete exactly when the last
// of them has no successor (sched.NextSchedule, the function the runner and
// the coordinator use).
func exploration(sc *spec.Scenario, planned int, decision core.Decision, byIndex map[int]*model.TrialResult) *Exploration {
	e := &Exploration{Budget: planned}
	if m := sc.Spec.Concurrency.MaxSchedules; m > 0 && m < e.Budget {
		e.Budget = m
	}
	var last *model.ScheduleInfo
	noSchedule := -1
	for i := 0; ; i++ {
		t := byIndex[i]
		if t == nil || t.Verdict == model.VerdictCancelled {
			break
		}
		if t.Schedule == nil {
			noSchedule = i
			break
		}
		e.Explored++
		if !t.Schedule.Reproducible {
			e.NonReproducible++
		}
		last = t.Schedule
	}
	searchDone := false
	if last != nil && noSchedule < 0 {
		_, more := sched.NextSchedule(last)
		searchDone = !more
	}
	switch {
	case searchDone:
		e.Stop = ExploreComplete
		e.Reason = fmt.Sprintf("all %d %s explored", e.Explored, plural(e.Explored, "schedule", "schedules"))
	case decision == core.Accept || decision == core.Reject:
		e.Stop = ExploreDecided
		e.Reason = fmt.Sprintf("the sequential test decided after %d %s; other interleavings were not explored", e.Explored, plural(e.Explored, "schedule", "schedules"))
	case noSchedule >= 0:
		e.Stop = ExploreNoSchedule
		e.Reason = fmt.Sprintf("trial %d recorded no schedule (verdict %s), so exploration stopped after %d of at most %d schedules",
			noSchedule, byIndex[noSchedule].Verdict, e.Explored, e.Budget)
	case e.Explored >= e.Budget:
		e.Stop = ExploreBudget
		e.Reason = fmt.Sprintf("schedule budget of %d reached; other interleavings were not explored", e.Budget)
	default:
		e.Stop = ExploreEnded
		e.Reason = fmt.Sprintf("the run ended after %d of at most %d schedules", e.Explored, e.Budget)
	}
	if e.NonReproducible > 0 {
		e.Reason += fmt.Sprintf("; %d %s decided after a scheduler stall, so interleavings may have been skipped (raise concurrency.stallTimeout)",
			e.NonReproducible, plural(e.NonReproducible, "schedule was", "schedules were"))
	}
	e.Complete = e.Stop == ExploreComplete && e.NonReproducible == 0
	return e
}

// severity orders verdicts by exit-code precedence (higher is more severe).
func severity(v Verdict) int {
	switch v {
	case VerdictError:
		return 4
	case VerdictDiverged:
		return 3
	case VerdictFail:
		return 2
	case VerdictInconclusive:
		return 1
	}
	return 0
}

func summarize(scs []Scenario) Summary {
	s := Summary{Verdict: VerdictPass, Scenarios: len(scs)}
	for i := range scs {
		sc := &scs[i]
		s.Trials += sc.Counts.Total
		switch sc.Verdict {
		case VerdictPass:
			s.Pass++
		case VerdictFail:
			s.Fail++
		case VerdictInconclusive:
			s.Inconclusive++
		case VerdictError:
			s.Error++
		case VerdictDiverged:
			s.Diverged++
		}
		if severity(sc.Verdict) > severity(s.Verdict) {
			s.Verdict = sc.Verdict
		}
	}
	return s
}

// round keeps 10 significant digits. Reported statistics are rounded so
// that reports are byte-identical across architectures whose floating-point
// code differs in the last bits (fused multiply-add), and because no
// statistic here is meaningful beyond that precision.
func round(v float64) float64 {
	if v == 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return v
	}
	r, err := strconv.ParseFloat(strconv.FormatFloat(v, 'g', 10, 64), 64)
	if err != nil {
		return v
	}
	return r
}

func roundPtr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	return ptr(round(*p))
}

func ptr[T any](v T) *T { return &v }

// fmtFloat formats a statistic for humans: up to 4 significant digits.
func fmtFloat(v float64) string { return strconv.FormatFloat(v, 'g', 4, 64) }

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
