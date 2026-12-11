package report

import (
	"fmt"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/stats"
)

// CompareOptions configures Compare.
type CompareOptions struct {
	// Test is barnard (default) or fisher; both are one-sided exact tests
	// of H1: p_candidate < p_baseline.
	Test string
	// Alpha is the per-scenario significance level, used only when FDR is 0.
	Alpha float64
	// FDR is the Benjamini-Hochberg false discovery rate across scenarios.
	// A regression is flagged when the scenario's q-value is at most FDR.
	FDR float64
	// Confidence of the effect-size interval (default 0.95).
	Confidence float64
}

// Comparison is the regression check of a candidate run against a baseline.
type Comparison struct {
	Baseline   ids.RunID `json:"baseline"`
	Candidate  ids.RunID `json:"candidate"`
	Test       string    `json:"test"`
	Alpha      float64   `json:"alpha"`
	FDR        float64   `json:"fdr"`
	Confidence float64   `json:"confidence"`
	// Scenarios lists the scenarios present in both reports, in candidate
	// order.
	Scenarios []ScenarioComparison `json:"scenarios"`
	// OnlyBaseline and OnlyCandidate list scenarios missing on the other
	// side; they are not compared.
	OnlyBaseline  []string `json:"onlyBaseline"`
	OnlyCandidate []string `json:"onlyCandidate"`
	Regressions   int      `json:"regressions"`
}

// Proportion is a pass count among valid, counted trials.
type Proportion struct {
	Passes int      `json:"passes"`
	Valid  int      `json:"valid"`
	Rate   *float64 `json:"rate,omitempty"`
}

// ScenarioComparison compares one scenario.
type ScenarioComparison struct {
	Name      string     `json:"name"`
	Baseline  Proportion `json:"baseline"`
	Candidate Proportion `json:"candidate"`
	// Testable is false when either side has no valid trial; such a
	// scenario has no p-value and takes no part in the FDR adjustment.
	Testable bool   `json:"testable"`
	Note     string `json:"note,omitempty"`
	// PValue is the one-sided p-value; QValue its BH adjustment across the
	// testable scenarios (absent when FDR is 0).
	PValue *float64 `json:"pValue,omitempty"`
	QValue *float64 `json:"qValue,omitempty"`
	// Effect is p_candidate - p_baseline with Newcombe's hybrid score
	// interval.
	Effect         *float64        `json:"effect,omitempty"`
	EffectInterval *stats.Interval `json:"effectInterval,omitempty"`
	Regression     bool            `json:"regression"`
}

// Compare tests every scenario common to both reports for a drop in pass
// rate. The counts are the valid trials that entered each report's
// statistics (surplus trials excluded), so the comparison sees exactly what
// the reports' verdicts saw. With FDR > 0 the per-scenario p-values are
// Benjamini-Hochberg adjusted and a regression is flagged only when the
// adjusted q-value is at most FDR: running many scenarios does not inflate
// the false-regression rate. With FDR = 0 each scenario is tested at Alpha.
func Compare(baseline, candidate *Report, opts CompareOptions) (*Comparison, error) {
	const op = "report.compare"
	if baseline == nil || candidate == nil {
		return nil, errs.New(errs.KindUsage, op, "both a baseline and a candidate report are required")
	}
	if opts.Test == "" {
		opts.Test = spec.CompareBarnard
	}
	if opts.Confidence == 0 {
		opts.Confidence = spec.DefaultConfidence
	}
	switch {
	case opts.Test != spec.CompareBarnard && opts.Test != spec.CompareFisher:
		return nil, errs.Newf(errs.KindUsage, op, "unknown test %q", opts.Test).WithHint("use --test barnard or --test fisher")
	case opts.FDR < 0 || opts.FDR >= 1:
		return nil, errs.Newf(errs.KindUsage, op, "fdr must be in [0, 1), got %v", opts.FDR)
	case opts.FDR == 0 && !(opts.Alpha > 0 && opts.Alpha < 1):
		return nil, errs.Newf(errs.KindUsage, op, "alpha must be in (0, 1) when fdr is 0, got %v", opts.Alpha)
	case !(opts.Confidence > 0 && opts.Confidence < 1):
		return nil, errs.Newf(errs.KindUsage, op, "confidence must be in (0, 1), got %v", opts.Confidence)
	}
	c := &Comparison{
		Baseline: baseline.Run.ID, Candidate: candidate.Run.ID, Test: opts.Test, Alpha: opts.Alpha, FDR: opts.FDR,
		Confidence: opts.Confidence, Scenarios: []ScenarioComparison{}, OnlyBaseline: []string{}, OnlyCandidate: []string{},
	}
	base := map[string]*Scenario{}
	for i := range baseline.Scenarios {
		base[baseline.Scenarios[i].Name] = &baseline.Scenarios[i]
	}
	inCandidate := map[string]bool{}
	var ps []float64
	var testable []int
	for i := range candidate.Scenarios {
		cs := &candidate.Scenarios[i]
		inCandidate[cs.Name] = true
		bs, ok := base[cs.Name]
		if !ok {
			c.OnlyCandidate = append(c.OnlyCandidate, cs.Name)
			continue
		}
		sc := ScenarioComparison{Name: cs.Name, Baseline: proportion(bs), Candidate: proportion(cs)}
		switch {
		case sc.Baseline.Valid == 0 || sc.Candidate.Valid == 0:
			sc.Note = "no valid trials on one side; not tested"
		default:
			p, err := oneSided(opts.Test, sc.Candidate, sc.Baseline)
			if err != nil {
				return nil, errs.Wrap(errs.KindUsage, op, err, "scenario "+cs.Name)
			}
			d, iv, err := stats.Newcombe(sc.Candidate.Passes, sc.Candidate.Valid, sc.Baseline.Passes, sc.Baseline.Valid, opts.Confidence)
			if err != nil {
				return nil, err
			}
			iv.Low, iv.High = round(iv.Low), round(iv.High)
			sc.Testable, sc.PValue, sc.Effect, sc.EffectInterval = true, ptr(round(p)), ptr(round(d)), &iv
			if bs.SpecDigest != "" && cs.SpecDigest != "" && bs.SpecDigest != cs.SpecDigest {
				sc.Note = "scenario specification changed between the runs"
			}
			ps = append(ps, p)
			testable = append(testable, len(c.Scenarios))
		}
		c.Scenarios = append(c.Scenarios, sc)
	}
	for i := range baseline.Scenarios {
		if name := baseline.Scenarios[i].Name; !inCandidate[name] {
			c.OnlyBaseline = append(c.OnlyBaseline, name)
		}
	}
	if opts.FDR > 0 && len(ps) > 0 {
		qs, err := stats.BenjaminiHochberg(ps)
		if err != nil {
			return nil, err
		}
		for k, i := range testable {
			c.Scenarios[i].QValue = ptr(round(qs[k]))
			c.Scenarios[i].Regression = qs[k] <= opts.FDR
		}
	} else {
		for k, i := range testable {
			c.Scenarios[i].Regression = ps[k] <= opts.Alpha
		}
	}
	for i := range c.Scenarios {
		if c.Scenarios[i].Regression {
			c.Regressions++
		}
	}
	return c, nil
}

func proportion(s *Scenario) Proportion {
	p := Proportion{Passes: s.Passes, Valid: s.Valid}
	if s.Valid > 0 {
		p.Rate = ptr(round(float64(s.Passes) / float64(s.Valid)))
	}
	return p
}

// oneSided returns the p-value of H1: p_candidate < p_baseline.
func oneSided(test string, cand, base Proportion) (float64, error) {
	switch test {
	case spec.CompareFisher:
		// Rows candidate and baseline, columns pass and fail: a candidate
		// pass count in the lower tail means lower candidate pass odds.
		return stats.Fisher(stats.Table{A: cand.Passes, B: cand.Valid - cand.Passes, C: base.Passes, D: base.Valid - base.Passes}, stats.Less)
	case spec.CompareBarnard:
		r, err := stats.Barnard(cand.Passes, cand.Valid, base.Passes, base.Valid)
		return r.PValue, err
	}
	return 0, fmt.Errorf("unknown test %q", test)
}
