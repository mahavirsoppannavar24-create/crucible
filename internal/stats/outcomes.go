package stats

import (
	"slices"
	"strings"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// FlakeClass summarizes how consistently a scenario behaves.
type FlakeClass string

const (
	// StablePass: every valid trial passed.
	StablePass FlakeClass = "stable-pass"
	// StableFail: every valid trial failed.
	StableFail FlakeClass = "stable-fail"
	// Flaky: some but not all valid trials passed.
	Flaky FlakeClass = "flaky"
)

// ClassifyFlake classifies passes out of n valid trials. It returns ""
// when there is no valid trial, since nothing is known about stability.
func ClassifyFlake(passes, n int) FlakeClass {
	switch {
	case n <= 0 || passes < 0 || passes > n:
		return ""
	case passes == n:
		return StablePass
	case passes == 0:
		return StableFail
	default:
		return Flaky
	}
}

// Signature returns the failure signature of a failed trial: the model's
// FailureSignature (sorted failed error-severity assertions and analyzers),
// or, when that is empty, the abnormal session endings that failed the
// trial ("session:timeout", "session:crashed"), or "unclassified". Grouping
// therefore never merges distinct failure modes under an empty key.
func Signature(t *model.TrialResult) []string {
	if sig := t.FailureSignature(); len(sig) > 0 {
		return sig
	}
	var sig []string
	for _, s := range t.Sessions {
		if s.Status == model.SessionTimeout || s.Status == model.SessionCrashed {
			sig = append(sig, "session:"+string(s.Status))
		}
	}
	slices.Sort(sig)
	sig = slices.Compact(sig)
	if len(sig) == 0 {
		return []string{"unclassified"}
	}
	return sig
}

// SignatureGroup is a set of failed trials sharing one failure signature.
type SignatureGroup struct {
	Signature []string `json:"signature"`
	// Key is the signature joined with " + ", for display and lookups.
	Key   string `json:"key"`
	Count int    `json:"count"`
	// Trials lists every trial index in the group, ascending.
	Trials []int `json:"trials"`
	// Examples are the first trial indexes of the group (at most the
	// requested number), the ones a reader should replay first.
	Examples []int `json:"examples"`
}

// GroupSignatures groups the failed trials among trials by Signature,
// largest group first (ties by key). Only trials with verdict fail are
// grouped.
func GroupSignatures(trials []model.TrialResult, maxExamples int) []SignatureGroup {
	byKey := map[string]*SignatureGroup{}
	for i := range trials {
		t := &trials[i]
		if t.Verdict != model.VerdictFail {
			continue
		}
		sig := Signature(t)
		key := strings.Join(sig, " + ")
		g := byKey[key]
		if g == nil {
			g = &SignatureGroup{Signature: sig, Key: key}
			byKey[key] = g
		}
		g.Count++
		g.Trials = append(g.Trials, t.Index)
	}
	out := make([]SignatureGroup, 0, len(byKey))
	for _, g := range byKey {
		slices.Sort(g.Trials)
		g.Examples = append([]int(nil), g.Trials[:min(len(g.Trials), max(maxExamples, 0))]...)
		out = append(out, *g)
	}
	slices.SortFunc(out, func(a, b SignatureGroup) int {
		if a.Count != b.Count {
			return b.Count - a.Count
		}
		return strings.Compare(a.Key, b.Key)
	})
	return out
}

// Attribution relates one fault rule to trial failures.
type Attribution struct {
	Rule string `json:"rule"`
	// Occurrence is the rule's occurrence mode: nth, first, every,
	// probability or always.
	Occurrence string `json:"occurrence"`
	// Fired and FiredFailures count valid trials in which the rule fired at
	// least once, and how many of them failed; NotFired and
	// NotFiredFailures the same for trials in which it did not fire.
	Fired            int `json:"fired"`
	FiredFailures    int `json:"firedFailures"`
	NotFired         int `json:"notFired"`
	NotFiredFailures int `json:"notFiredFailures"`
	// Testable is false when the rule fired in every valid trial or in
	// none: there is no contrast, so no test is run and the rule is left
	// out of the false-discovery adjustment.
	Testable bool `json:"testable"`
	// PValue is the two-sided Fisher exact p-value of the failure rate with
	// versus without the rule firing; QValue is its Benjamini-Hochberg
	// adjustment across the scenario's testable rules. Both are nil when
	// not testable.
	PValue *float64 `json:"pValue,omitempty"`
	QValue *float64 `json:"qValue,omitempty"`
	// Significant is QValue <= the false discovery rate.
	Significant bool `json:"significant"`
	// Interpretation is "association" for every rule. The contrast is
	// between trials in which the rule fired at least once and trials in
	// which it did not, and whether a rule fires at least once depends on
	// how many matching requests the agent made: an agent that retries when
	// something goes wrong gives a probability rule more draws exactly in
	// the trials that are failing anyway. Firing is therefore a
	// post-treatment variable even for probability rules (only each
	// per-occurrence draw is randomized), and a significant difference is
	// an association between the fault and failure, not a measured causal
	// effect.
	Interpretation string `json:"interpretation"`
}

// InterpretationAssociation labels a fault-attribution result that is a
// correlation between firing and failure.
const InterpretationAssociation = "association"

// OccurrenceMode names the occurrence condition of a rule.
func OccurrenceMode(o spec.Occurrence) string {
	switch {
	case o.Nth > 0:
		return "nth"
	case o.First > 0:
		return "first"
	case o.Every > 0:
		return "every"
	case o.Probability > 0:
		return "probability"
	case o.Always:
		return "always"
	}
	return "unspecified"
}

// FaultAttribution tests, for every fault rule, whether trials in which the
// rule fired failed more or less often than trials in which it did not.
// Only valid trials (pass, fail) are counted; the caller passes the trials
// that entered the scenario statistics. P-values are BH-adjusted across the
// testable rules and compared with fdr. Every result is an association (see
// Attribution.Interpretation): the split is on an outcome of the trial, not
// on a randomized assignment.
func FaultAttribution(rules []spec.FaultRule, trials []model.TrialResult, fdr float64) ([]Attribution, error) {
	if len(rules) > 0 && !(fdr > 0 && fdr < 1) {
		return nil, domainErr("fault-attribution", "false discovery rate must be in (0, 1), got %v", fdr)
	}
	out := make([]Attribution, len(rules))
	var ps []float64
	var testable []int
	for i, r := range rules {
		a := Attribution{Rule: r.Name, Occurrence: OccurrenceMode(r.Occurrence), Interpretation: InterpretationAssociation}
		for j := range trials {
			t := &trials[j]
			if !t.Verdict.Counts() {
				continue
			}
			failed := t.Verdict == model.VerdictFail
			if slices.Contains(t.FaultsFired, r.Name) {
				a.Fired++
				if failed {
					a.FiredFailures++
				}
			} else {
				a.NotFired++
				if failed {
					a.NotFiredFailures++
				}
			}
		}
		if a.Fired > 0 && a.NotFired > 0 {
			p, err := Fisher(Table{A: a.FiredFailures, B: a.Fired - a.FiredFailures, C: a.NotFiredFailures, D: a.NotFired - a.NotFiredFailures}, TwoSided)
			if err != nil {
				return nil, err
			}
			a.Testable = true
			a.PValue = &p
			ps = append(ps, p)
			testable = append(testable, i)
		}
		out[i] = a
	}
	if len(ps) > 0 {
		qs, err := BenjaminiHochberg(ps)
		if err != nil {
			return nil, err
		}
		for k, i := range testable {
			q := qs[k]
			out[i].QValue = &q
			out[i].Significant = q <= fdr
		}
	}
	return out, nil
}
