package stats

import (
	"math"
	"slices"
	"sync"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// NewStoppingRule builds the stopping rule for a scenario's trials spec. It
// has the type core.StoppingRuleFactory.
//
// With trials.sequential it returns a truncated SPRT; otherwise a
// fixed-count rule that continues until trials.count valid outcomes were
// observed and then reports Exhausted. Zero alpha, beta and minTrials take
// the specification defaults, so an undefaulted spec behaves like a
// defaulted one; out-of-range values are invalid-spec errors.
func NewStoppingRule(t *spec.Trials) (core.StoppingRule, error) {
	if t == nil {
		return nil, errs.New(errs.KindInvalidSpec, "stats.stopping-rule", "trials spec is missing")
	}
	if t.Count < 1 {
		return nil, errs.Newf(errs.KindInvalidSpec, "stats.stopping-rule", "trials.count must be at least 1, got %d", t.Count)
	}
	if t.Sequential == nil {
		return &FixedCount{count: t.Count}, nil
	}
	sq := *t.Sequential
	if sq.Alpha == 0 {
		sq.Alpha = spec.DefaultSequentialAlpha
	}
	if sq.Beta == 0 {
		sq.Beta = spec.DefaultSequentialBeta
	}
	if sq.MinTrials == 0 {
		sq.MinTrials = min(spec.DefaultSequentialMin, t.Count)
	}
	return NewSPRT(sq, t.Count)
}

var _ core.StoppingRuleFactory = NewStoppingRule

// FixedCount is the stopping rule of a scenario without sequential testing:
// it never decides early and reports Exhausted after count valid outcomes.
// It is safe for concurrent use.
type FixedCount struct {
	mu       sync.Mutex
	count    int
	observed int
}

// Observe implements core.StoppingRule. Outcomes after the count are not
// consumed.
func (f *FixedCount) Observe(bool) core.Decision {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.observed < f.count {
		f.observed++
	}
	return f.decision()
}

// Decision implements core.StoppingRule.
func (f *FixedCount) Decision() core.Decision {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.decision()
}

func (f *FixedCount) decision() core.Decision {
	if f.observed >= f.count {
		return core.Exhausted
	}
	return core.Continue
}

// Observed implements core.StoppingRule.
func (f *FixedCount) Observed() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.observed
}

// SPRT is Wald's sequential probability ratio test on the per-trial pass
// probability p, truncated at a maximum number of observations:
//
//	H0: p = p0 (acceptable)   versus   H1: p = p1 < p0 (unacceptable).
//
// Each pass adds ln(p1/p0) to the log-likelihood ratio and each failure
// ln((1-p1)/(1-p0)). Once at least minTrials outcomes were observed the test
// accepts H0 (the scenario passes) when LLR <= ln(beta/(1-alpha)) and
// rejects it (the scenario fails) when LLR >= ln((1-beta)/alpha); after
// maxTrials outcomes without a decision it is Exhausted. Wald's bounds keep
// the error rates at approximately alpha and beta; truncation and the
// minimum only make the test more conservative about early decisions.
//
// The decision is a function of the ordered outcome sequence alone, and the
// LLR is recomputed from the pass and failure counts rather than
// accumulated, so equal sequences yield bit-identical decisions. Once a
// decision is reached further outcomes are not consumed: Observed reports
// the number of trials the decision used. SPRT is safe for concurrent use.
type SPRT struct {
	mu       sync.Mutex
	params   spec.Sequential
	max      int
	llrPass  float64
	llrFail  float64
	lower    float64
	upper    float64
	passes   int
	failures int
	decision core.Decision
}

// NewSPRT validates the hypotheses and error rates and returns a test
// truncated at maxTrials observations.
func NewSPRT(sq spec.Sequential, maxTrials int) (*SPRT, error) {
	const op = "stats.sprt"
	if !(sq.P1 > 0 && sq.P1 < sq.P0 && sq.P0 < 1) {
		return nil, errs.Newf(errs.KindInvalidSpec, op, "require 0 < p1 < p0 < 1, got p0=%v p1=%v", sq.P0, sq.P1)
	}
	if !(sq.Alpha > 0 && sq.Alpha < 0.5) || !(sq.Beta > 0 && sq.Beta < 0.5) {
		return nil, errs.Newf(errs.KindInvalidSpec, op, "alpha and beta must be in (0, 0.5), got alpha=%v beta=%v", sq.Alpha, sq.Beta)
	}
	if maxTrials < 1 || sq.MinTrials < 1 || sq.MinTrials > maxTrials {
		return nil, errs.Newf(errs.KindInvalidSpec, op, "minTrials must be in [1, count=%d], got %d", maxTrials, sq.MinTrials)
	}
	return &SPRT{
		params:   sq,
		max:      maxTrials,
		llrPass:  math.Log(sq.P1 / sq.P0),
		llrFail:  math.Log((1 - sq.P1) / (1 - sq.P0)),
		lower:    math.Log(sq.Beta / (1 - sq.Alpha)),
		upper:    math.Log((1 - sq.Beta) / sq.Alpha),
		decision: core.Continue,
	}, nil
}

// Observe implements core.StoppingRule.
func (s *SPRT) Observe(pass bool) core.Decision {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.decision != core.Continue {
		return s.decision
	}
	if pass {
		s.passes++
	} else {
		s.failures++
	}
	n := s.passes + s.failures
	llr := s.llr()
	switch {
	case n >= s.params.MinTrials && llr >= s.upper:
		s.decision = core.Reject
	case n >= s.params.MinTrials && llr <= s.lower:
		s.decision = core.Accept
	case n >= s.max:
		s.decision = core.Exhausted
	}
	return s.decision
}

func (s *SPRT) llr() float64 {
	return float64(s.passes)*s.llrPass + float64(s.failures)*s.llrFail
}

// Decision implements core.StoppingRule.
func (s *SPRT) Decision() core.Decision {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decision
}

// Observed implements core.StoppingRule.
func (s *SPRT) Observed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.passes + s.failures
}

// SPRTState is a snapshot of the test for reports.
type SPRTState struct {
	P0          float64       `json:"p0"`
	P1          float64       `json:"p1"`
	Alpha       float64       `json:"alpha"`
	Beta        float64       `json:"beta"`
	MinTrials   int           `json:"minTrials"`
	MaxTrials   int           `json:"maxTrials"`
	Passes      int           `json:"passes"`
	Failures    int           `json:"failures"`
	LLR         float64       `json:"llr"`
	AcceptBound float64       `json:"acceptBound"`
	RejectBound float64       `json:"rejectBound"`
	Decision    core.Decision `json:"decision"`
}

// State returns the current state of the test.
func (s *SPRT) State() SPRTState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return SPRTState{
		P0: s.params.P0, P1: s.params.P1, Alpha: s.params.Alpha, Beta: s.params.Beta,
		MinTrials: s.params.MinTrials, MaxTrials: s.max, Passes: s.passes, Failures: s.failures,
		LLR: s.llr(), AcceptBound: s.lower, RejectBound: s.upper, Decision: s.decision,
	}
}

// Sequencer feeds trial outcomes to a stopping rule in trial-index order,
// whatever order they complete in: an outcome is consumed only when every
// lower index has been seen, so parallel, distributed and sequential runs
// with the same seed reach the same decision at the same trial. Valid
// outcomes (pass, fail) are observed; other verdicts are skipped. Valid
// outcomes that become consumable after the rule decided are surplus.
// Sequencer is not safe for concurrent use; callers serialize Add.
type Sequencer struct {
	rule    core.StoppingRule
	next    int
	pending map[int]model.Verdict
	used    []int
	surplus []int
}

// NewSequencer starts consuming at trial index 0.
func NewSequencer(rule core.StoppingRule) *Sequencer {
	return &Sequencer{rule: rule, pending: map[int]model.Verdict{}}
}

// Add records the verdict of trial index and feeds every newly contiguous
// outcome to the rule. Adding an index twice, or a negative index, is an
// error: a trial has exactly one recorded result.
func (s *Sequencer) Add(index int, v model.Verdict) (core.Decision, error) {
	if index < 0 {
		return s.rule.Decision(), errs.Newf(errs.KindInternal, "stats.sequencer", "negative trial index %d", index)
	}
	if _, dup := s.pending[index]; dup || index < s.next {
		return s.rule.Decision(), errs.Newf(errs.KindConflict, "stats.sequencer", "trial %d recorded twice", index)
	}
	s.pending[index] = v
	for {
		v, ok := s.pending[s.next]
		if !ok {
			break
		}
		delete(s.pending, s.next)
		if v.Counts() {
			if s.rule.Decision() == core.Continue {
				s.rule.Observe(v == model.VerdictPass)
				s.used = append(s.used, s.next)
			} else {
				s.surplus = append(s.surplus, s.next)
			}
		}
		s.next++
	}
	return s.rule.Decision(), nil
}

// Decision returns the rule's current decision.
func (s *Sequencer) Decision() core.Decision { return s.rule.Decision() }

// Next returns the lowest trial index not yet consumed.
func (s *Sequencer) Next() int { return s.next }

// Used returns the indexes of the outcomes the rule consumed, ascending.
func (s *Sequencer) Used() []int { return append([]int(nil), s.used...) }

// Surplus returns the indexes of valid outcomes that arrived in order after
// the decision, ascending.
func (s *Sequencer) Surplus() []int { return append([]int(nil), s.surplus...) }

// Waiting returns the indexes recorded but not consumable because a lower
// index is missing, ascending.
func (s *Sequencer) Waiting() []int {
	out := make([]int, 0, len(s.pending))
	for i := range s.pending {
		out = append(out, i)
	}
	slices.Sort(out)
	return out
}
