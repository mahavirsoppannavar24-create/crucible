package stats

import (
	"math"
	"slices"
	"sync"
	"testing"

	"pgregory.net/rapid"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

func TestIntervalProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 2000).Draw(t, "n")
		x := rapid.IntRange(0, n).Draw(t, "x")
		c1 := rapid.Float64Range(0.5, 0.999).Draw(t, "c1")
		c2 := rapid.Float64Range(c1, 0.9999).Draw(t, "c2")
		p := float64(x) / float64(n)
		for _, method := range []string{spec.IntervalWilson, spec.IntervalClopperPearson} {
			a, err := ProportionInterval(method, x, n, c1)
			if err != nil {
				t.Fatal(err)
			}
			b, err := ProportionInterval(method, x, n, c2)
			if err != nil {
				t.Fatal(err)
			}
			const eps = 1e-12
			if !(a.Low <= p+eps && p-eps <= a.High) {
				t.Fatalf("%s %d/%d@%v = [%v, %v] excludes the estimate %v", method, x, n, c1, a.Low, a.High, p)
			}
			if !(0 <= a.Low && a.Low <= a.High && a.High <= 1) {
				t.Fatalf("%s %d/%d@%v = [%v, %v] is not a sub-interval of [0, 1]", method, x, n, c1, a.Low, a.High)
			}
			// Higher confidence never gives a narrower interval.
			if b.Low > a.Low+eps || b.High < a.High-eps {
				t.Fatalf("%s %d/%d: [%v, %v]@%v is not inside [%v, %v]@%v", method, x, n, a.Low, a.High, c1, b.Low, b.High, c2)
			}
		}
		// The bounds at 0/n and n/n are exact, not merely within rounding.
		if x == 0 || x == n {
			w, _ := Wilson(x, n, c1)
			cp, _ := ClopperPearson(x, n, c1)
			if (x == 0 && (w.Low != 0 || cp.Low != 0)) || (x == n && (w.High != 1 || cp.High != 1)) {
				t.Fatalf("boundary %d/%d not exact: wilson %+v cp %+v", x, n, w, cp)
			}
		}
	})
}

func TestNewcombeProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n1 := rapid.IntRange(1, 500).Draw(t, "n1")
		n2 := rapid.IntRange(1, 500).Draw(t, "n2")
		x1 := rapid.IntRange(0, n1).Draw(t, "x1")
		x2 := rapid.IntRange(0, n2).Draw(t, "x2")
		d, iv, err := Newcombe(x1, n1, x2, n2, 0.95)
		if err != nil {
			t.Fatal(err)
		}
		if !(iv.Low <= d+1e-12 && d-1e-12 <= iv.High && iv.Low >= -1-1e-12 && iv.High <= 1+1e-12) {
			t.Fatalf("newcombe %d/%d - %d/%d = %v [%v, %v]", x1, n1, x2, n2, d, iv.Low, iv.High)
		}
		// Swapping the samples mirrors the interval.
		d2, iv2, _ := Newcombe(x2, n2, x1, n1, 0.95)
		if math.Abs(d+d2) > 1e-12 || math.Abs(iv.Low+iv2.High) > 1e-12 || math.Abs(iv.High+iv2.Low) > 1e-12 {
			t.Fatalf("newcombe is not antisymmetric: %v [%v, %v] vs %v [%v, %v]", d, iv.Low, iv.High, d2, iv2.Low, iv2.High)
		}
	})
}

func TestBenjaminiHochbergProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ps := rapid.SliceOfN(rapid.Float64Range(0, 1), 1, 60).Draw(t, "ps")
		q, err := BenjaminiHochberg(ps)
		if err != nil {
			t.Fatal(err)
		}
		for i := range ps {
			if q[i] < ps[i] || q[i] > 1 {
				t.Fatalf("q[%d] = %v outside [p=%v, 1]", i, q[i], ps[i])
			}
			for j := range ps {
				if ps[i] <= ps[j] && q[i] > q[j] {
					t.Fatalf("q not monotone: p[%d]=%v <= p[%d]=%v but q %v > %v", i, ps[i], j, ps[j], q[i], q[j])
				}
			}
		}
		// The adjustment is invariant to the order hypotheses are listed in.
		perm := rapid.Permutation(indexes(len(ps))).Draw(t, "perm")
		shuffled := make([]float64, len(ps))
		for k, i := range perm {
			shuffled[k] = ps[i]
		}
		q2, _ := BenjaminiHochberg(shuffled)
		for k, i := range perm {
			if q2[k] != q[i] {
				t.Fatalf("q depends on order: %v vs %v", q2[k], q[i])
			}
		}
	})
}

func indexes(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func TestBenjaminiHochbergRejectsInvalid(t *testing.T) {
	for _, ps := range [][]float64{{-0.1}, {1.5}, {math.NaN()}} {
		if _, err := BenjaminiHochberg(ps); !errs.Is(err, errs.KindUsage) {
			t.Errorf("%v: want usage error, got %v", ps, err)
		}
	}
	if q, err := BenjaminiHochberg(nil); err != nil || len(q) != 0 {
		t.Errorf("empty input: %v %v", q, err)
	}
}

func TestFisherProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		tb := Table{
			A: rapid.IntRange(0, 40).Draw(t, "a"), B: rapid.IntRange(0, 40).Draw(t, "b"),
			C: rapid.IntRange(0, 40).Draw(t, "c"), D: rapid.IntRange(0, 40).Draw(t, "d"),
		}
		less, _ := Fisher(tb, Less)
		greater, _ := Fisher(tb, Greater)
		two, _ := Fisher(tb, TwoSided)
		for _, p := range []float64{less, greater, two} {
			if !(p > 0 && p <= 1) {
				t.Fatalf("p-value %v out of (0, 1] for %+v", p, tb)
			}
		}
		// Both tails include the observed table, so they cover everything.
		if less+greater < 1-1e-12 {
			t.Fatalf("less %v + greater %v < 1 for %+v", less, greater, tb)
		}
		// The two-sided p-value includes the observed tail's extreme tables.
		if two < math.Min(less, greater)-1e-12 {
			t.Fatalf("two-sided %v < min tail %v for %+v", two, math.Min(less, greater), tb)
		}
		// Transposing the table does not change the test.
		tt, _ := Fisher(Table{A: tb.A, B: tb.C, C: tb.B, D: tb.D}, TwoSided)
		if math.Abs(tt-two) > 1e-12*math.Max(1, two) {
			t.Fatalf("two-sided not invariant under transpose: %v vs %v", tt, two)
		}
	})
}

func TestBarnardProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		nc := rapid.IntRange(1, 25).Draw(t, "nc")
		nb := rapid.IntRange(1, 25).Draw(t, "nb")
		xc := rapid.IntRange(0, nc).Draw(t, "xc")
		xb := rapid.IntRange(0, nb).Draw(t, "xb")
		r, err := Barnard(xc, nc, xb, nb)
		if err != nil {
			t.Fatal(err)
		}
		if !(r.PValue > 0 && r.PValue <= 1) {
			t.Fatalf("p = %v", r.PValue)
		}
		// A candidate that did at least as well as the baseline shows no
		// evidence of regression: the region contains every pair with
		// Z >= Z_obs <= 0, which includes the all-equal outcome at pi = 0.
		if float64(xc)/float64(nc) >= float64(xb)/float64(nb) && r.PValue != 1 {
			t.Fatalf("%d/%d vs %d/%d: p = %v, want 1", xc, nc, xb, nb, r.PValue)
		}
		// One more candidate failure is at least as much evidence.
		if xc > 0 {
			worse, _ := Barnard(xc-1, nc, xb, nb)
			if worse.PValue > r.PValue+1e-9 {
				t.Fatalf("p not monotone: %d/%d -> %v, %d/%d -> %v", xc, nc, r.PValue, xc-1, nc, worse.PValue)
			}
		}
	})
}

func TestBarnardDomain(t *testing.T) {
	if r, err := Barnard(0, 0, 3, 5); err != nil || r.PValue != 1 {
		t.Errorf("empty candidate: %+v %v", r, err)
	}
	if _, err := Barnard(6, 5, 3, 5); !errs.Is(err, errs.KindUsage) {
		t.Errorf("xc > nc: %v", err)
	}
	if _, err := Barnard(1, 20000, 1, 20000); !errs.Is(err, errs.KindUsage) {
		t.Errorf("oversized: %v", err)
	}
}

func TestPassKProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 300).Draw(t, "n")
		c := rapid.IntRange(0, n).Draw(t, "c")
		p1, err := PassK(c, n, 1)
		if err != nil {
			t.Fatal(err)
		}
		if math.Abs(p1-float64(c)/float64(n)) > 1e-12 {
			t.Fatalf("pass^1 = %v, want %v", p1, float64(c)/float64(n))
		}
		prev := p1
		for k := 2; k <= n; k++ {
			v, _ := PassK(c, n, k)
			if v > prev+1e-15 || v < 0 {
				t.Fatalf("pass^%d = %v after %v", k, v, prev)
			}
			prev = v
		}
	})
	if _, err := PassK(3, 5, 6); !errs.Is(err, errs.KindUsage) {
		t.Errorf("k > n: %v", err)
	}
	if _, err := PassK(3, 5, 0); !errs.Is(err, errs.KindUsage) {
		t.Errorf("k = 0: %v", err)
	}
}

func TestDomainErrors(t *testing.T) {
	for name, f := range map[string]func() error{
		"wilson n=0":      func() error { _, err := Wilson(0, 0, 0.95); return err },
		"wilson x>n":      func() error { _, err := Wilson(3, 2, 0.95); return err },
		"wilson conf=1":   func() error { _, err := Wilson(1, 2, 1); return err },
		"cp conf=0":       func() error { _, err := ClopperPearson(1, 2, 0); return err },
		"interval method": func() error { _, err := ProportionInterval("wald", 1, 2, 0.9); return err },
		"fisher negative": func() error { _, err := Fisher(Table{A: -1}, Less); return err },
		"fisher alt":      func() error { _, err := Fisher(Table{A: 1}, "both"); return err },
	} {
		if err := f(); !errs.Is(err, errs.KindUsage) {
			t.Errorf("%s: want usage error, got %v", name, err)
		}
	}
}

func seqTrials(p0, p1 float64, minTrials, count int) *spec.Trials {
	return &spec.Trials{Count: count, Sequential: &spec.Sequential{P0: p0, P1: p1, Alpha: 0.05, Beta: 0.10, MinTrials: minTrials}}
}

func TestSPRTBoundaries(t *testing.T) {
	// p0 = 0.95, p1 = 0.80, alpha 0.05, beta 0.10:
	// pass -0.171850, fail +1.386294, accept <= -2.251292, reject >= 2.890372.
	cases := []struct {
		name     string
		min      int
		outcomes string
		want     core.Decision
		used     int
	}{
		{"accept after 14 passes", 5, "pppppppppppppppppppp", core.Accept, 14},
		{"three failures reject", 1, "fffppp", core.Reject, 3},
		{"minTrials delays reject", 5, "fffppppp", core.Reject, 5},
		{"undecided continues", 5, "pfpppp", core.Continue, 6},
		{"exhausted at count", 5, "ppppfppppfpppp", core.Exhausted, 14},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			count := 20
			if c.want == core.Exhausted {
				count = len(c.outcomes)
			}
			rule, err := NewStoppingRule(seqTrials(0.95, 0.80, c.min, count))
			if err != nil {
				t.Fatal(err)
			}
			for _, o := range c.outcomes {
				rule.Observe(o == 'p')
			}
			if rule.Decision() != c.want || rule.Observed() != c.used {
				t.Fatalf("decision %s after %d, want %s after %d (state %+v)", rule.Decision(), rule.Observed(), c.want, c.used, rule.(*SPRT).State())
			}
		})
	}
	s, _ := NewSPRT(spec.Sequential{P0: 0.95, P1: 0.80, Alpha: 0.05, Beta: 0.10, MinTrials: 1}, 20)
	st := s.State()
	for _, v := range []struct{ got, want float64 }{
		{st.AcceptBound, math.Log(0.10 / 0.95)}, {st.RejectBound, math.Log(0.90 / 0.05)},
	} {
		if math.Abs(v.got-v.want) > 1e-15 {
			t.Errorf("bound %v, want %v", v.got, v.want)
		}
	}
}

func TestFixedCountRule(t *testing.T) {
	rule, err := NewStoppingRule(&spec.Trials{Count: 3})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []core.Decision{core.Continue, core.Continue, core.Exhausted, core.Exhausted} {
		if got := rule.Observe(i%2 == 0); got != want {
			t.Fatalf("observation %d: %s, want %s", i, got, want)
		}
	}
	if rule.Observed() != 3 {
		t.Fatalf("observed %d, want 3", rule.Observed())
	}
}

func TestNewStoppingRuleRejectsInvalidSpecs(t *testing.T) {
	for name, tr := range map[string]*spec.Trials{
		"nil":            nil,
		"zero count":     {Count: 0},
		"p1 >= p0":       seqTrials(0.8, 0.9, 1, 10),
		"p0 = 1":         seqTrials(1, 0.5, 1, 10),
		"alpha too big":  {Count: 10, Sequential: &spec.Sequential{P0: 0.9, P1: 0.5, Alpha: 0.6}},
		"min over count": seqTrials(0.9, 0.5, 11, 10),
	} {
		if _, err := NewStoppingRule(tr); !errs.Is(err, errs.KindInvalidSpec) {
			t.Errorf("%s: want invalid spec, got %v", name, err)
		}
	}
	// Zero alpha, beta and minTrials take the documented defaults.
	r, err := NewStoppingRule(&spec.Trials{Count: 3, Sequential: &spec.Sequential{P0: 0.9, P1: 0.5}})
	if err != nil {
		t.Fatal(err)
	}
	st := r.(*SPRT).State()
	if st.Alpha != spec.DefaultSequentialAlpha || st.Beta != spec.DefaultSequentialBeta || st.MinTrials != 3 {
		t.Fatalf("defaults not applied: %+v", st)
	}
}

// An overridden budget below the declared (or defaulted) minTrials must
// still yield a valid rule, with minTrials clamped, and must not modify the
// declared spec.
func TestTrialsWithCount(t *testing.T) {
	declared := *seqTrials(0.95, 0.8, spec.DefaultSequentialMin, 20)
	if _, err := NewStoppingRule(&spec.Trials{Count: 3, Sequential: declared.Sequential}); !errs.Is(err, errs.KindInvalidSpec) {
		t.Fatalf("the unclamped spec should be invalid: %v", err)
	}
	for _, c := range []struct{ count, wantMin int }{{3, 3}, {1, 1}, {5, 5}, {50, 5}} {
		got := declared.WithCount(c.count)
		if got.Count != c.count || got.Sequential.MinTrials != c.wantMin {
			t.Fatalf("count %d: got count %d minTrials %d, want minTrials %d", c.count, got.Count, got.Sequential.MinTrials, c.wantMin)
		}
		r, err := NewStoppingRule(&got)
		if err != nil {
			t.Fatalf("count %d: %v", c.count, err)
		}
		if st := r.(*SPRT).State(); st.MaxTrials != c.count || st.MinTrials != c.wantMin {
			t.Fatalf("count %d: rule state %+v", c.count, st)
		}
	}
	if declared.Sequential.MinTrials != spec.DefaultSequentialMin || declared.Count != 20 {
		t.Fatalf("declared spec modified: %+v %+v", declared, *declared.Sequential)
	}
	if got := declared.WithCount(0); got.Count != 20 || got.Sequential.MinTrials != spec.DefaultSequentialMin {
		t.Fatalf("count 0 changed the budget: %+v", got)
	}
	if got := (spec.Trials{Count: 10}).WithCount(3); got.Count != 3 || got.Sequential != nil {
		t.Fatalf("fixed count: %+v", got)
	}
}

// The decision of a sequential scenario must not depend on the order in
// which trials complete: feeding outcomes through a Sequencer in any arrival
// order yields the decision of the plain index-ordered sequence, at the same
// trial, with the same surplus.
func TestSPRTDecisionInvariantToArrivalOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		count := rapid.IntRange(1, 60).Draw(t, "count")
		minTrials := rapid.IntRange(1, count).Draw(t, "min")
		verdicts := rapid.SliceOfN(rapid.SampledFrom([]model.Verdict{
			model.VerdictPass, model.VerdictPass, model.VerdictPass, model.VerdictFail, model.VerdictError, model.VerdictCancelled,
		}), count, count).Draw(t, "verdicts")
		tr := seqTrials(0.9, 0.6, minTrials, count)

		ref, _ := NewStoppingRule(tr)
		var refUsed []int
		for i, v := range verdicts {
			if v.Counts() && ref.Decision() == core.Continue {
				ref.Observe(v == model.VerdictPass)
				refUsed = append(refUsed, i)
			}
		}

		rule, _ := NewStoppingRule(tr)
		sq := NewSequencer(rule)
		order := rapid.Permutation(indexes(count)).Draw(t, "arrival")
		for _, i := range order {
			if _, err := sq.Add(i, verdicts[i]); err != nil {
				t.Fatal(err)
			}
		}
		if rule.Decision() != ref.Decision() || rule.Observed() != ref.Observed() || !slices.Equal(sq.Used(), refUsed) {
			t.Fatalf("arrival order changed the outcome: %s/%d %v vs %s/%d %v",
				rule.Decision(), rule.Observed(), sq.Used(), ref.Decision(), ref.Observed(), refUsed)
		}
		if len(sq.Waiting()) != 0 || sq.Next() != count {
			t.Fatalf("not fully consumed: next %d waiting %v", sq.Next(), sq.Waiting())
		}
		for _, i := range sq.Surplus() {
			if !verdicts[i].Counts() || slices.Contains(refUsed, i) {
				t.Fatalf("surplus %d is not a valid unused trial", i)
			}
		}
	})
}

func TestSequencerGapsAndDuplicates(t *testing.T) {
	rule, _ := NewStoppingRule(&spec.Trials{Count: 5})
	sq := NewSequencer(rule)
	mustAdd := func(i int, v model.Verdict) {
		t.Helper()
		if _, err := sq.Add(i, v); err != nil {
			t.Fatal(err)
		}
	}
	mustAdd(2, model.VerdictPass)
	mustAdd(0, model.VerdictFail)
	if rule.Observed() != 1 || !slices.Equal(sq.Waiting(), []int{2}) {
		t.Fatalf("index 2 consumed across the gap at 1: observed %d waiting %v", rule.Observed(), sq.Waiting())
	}
	if _, err := sq.Add(0, model.VerdictPass); !errs.Is(err, errs.KindConflict) {
		t.Fatalf("duplicate of consumed index: %v", err)
	}
	if _, err := sq.Add(2, model.VerdictPass); !errs.Is(err, errs.KindConflict) {
		t.Fatalf("duplicate of waiting index: %v", err)
	}
	mustAdd(1, model.VerdictError)
	if rule.Observed() != 2 || !slices.Equal(sq.Used(), []int{0, 2}) {
		t.Fatalf("used %v observed %d", sq.Used(), rule.Observed())
	}
}

func TestStoppingRulesConcurrentUse(t *testing.T) {
	for _, tr := range []*spec.Trials{{Count: 50}, seqTrials(0.95, 0.5, 5, 50)} {
		rule, err := NewStoppingRule(tr)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					rule.Observe(true)
					_ = rule.Decision()
					_ = rule.Observed()
				}
			}()
		}
		wg.Wait()
		if rule.Observed() > 50 || rule.Decision() == core.Continue {
			t.Fatalf("observed %d decision %s", rule.Observed(), rule.Decision())
		}
	}
}

func TestClassifyFlake(t *testing.T) {
	for _, c := range []struct {
		passes, n int
		want      FlakeClass
	}{{0, 0, ""}, {3, 3, StablePass}, {0, 3, StableFail}, {1, 3, Flaky}, {1, 1, StablePass}, {0, 1, StableFail}} {
		if got := ClassifyFlake(c.passes, c.n); got != c.want {
			t.Errorf("%d/%d: %q, want %q", c.passes, c.n, got, c.want)
		}
	}
}

func failedTrial(index int, verdict model.Verdict, asserts []string, analyzers []string, fired ...string) model.TrialResult {
	tr := model.TrialResult{Index: index, Verdict: verdict, FaultsFired: fired}
	for _, a := range asserts {
		tr.Assertions = append(tr.Assertions, model.AssertionResult{Name: a, Severity: spec.SeverityError})
	}
	for _, a := range analyzers {
		tr.Findings = append(tr.Findings, model.Finding{Analyzer: a, Severity: spec.SeverityError})
	}
	return tr
}

func TestGroupSignatures(t *testing.T) {
	trials := []model.TrialResult{
		failedTrial(0, model.VerdictFail, []string{"one-booking"}, []string{"duplicate-write"}),
		failedTrial(1, model.VerdictPass, nil, nil),
		failedTrial(2, model.VerdictFail, nil, []string{"duplicate-write"}),
		failedTrial(3, model.VerdictFail, []string{"one-booking"}, []string{"duplicate-write", "duplicate-write"}),
		{Index: 4, Verdict: model.VerdictFail, Sessions: []model.SessionSummary{{Session: "a#0", Status: model.SessionTimeout}}},
		{Index: 5, Verdict: model.VerdictFail},
		failedTrial(6, model.VerdictError, []string{"one-booking"}, nil),
	}
	got := GroupSignatures(trials, 1)
	want := []struct {
		key      string
		trials   []int
		examples []int
	}{
		{"analyzer:duplicate-write + assert:one-booking", []int{0, 3}, []int{0}},
		{"analyzer:duplicate-write", []int{2}, []int{2}},
		{"session:timeout", []int{4}, []int{4}},
		{"unclassified", []int{5}, []int{5}},
	}
	if len(got) != len(want) {
		t.Fatalf("groups %+v", got)
	}
	for i, w := range want {
		if got[i].Key != w.key || !slices.Equal(got[i].Trials, w.trials) || !slices.Equal(got[i].Examples, w.examples) || got[i].Count != len(w.trials) {
			t.Errorf("group %d = %+v, want %+v", i, got[i], w)
		}
	}
}

func TestFaultAttribution(t *testing.T) {
	rules := []spec.FaultRule{
		{Name: "drop-create", Occurrence: spec.Occurrence{Probability: 0.5}},
		{Name: "slow-list", Occurrence: spec.Occurrence{Nth: 1}},
		{Name: "always-on", Occurrence: spec.Occurrence{Always: true}},
	}
	var trials []model.TrialResult
	for i := 0; i < 20; i++ {
		// drop-create fires in even trials, which all fail; slow-list fires
		// in the first ten, unrelated to failure; always-on fires everywhere.
		v := model.VerdictPass
		fired := []string{"always-on"}
		if i%2 == 0 {
			v = model.VerdictFail
			fired = append(fired, "drop-create")
		}
		if i < 10 {
			fired = append(fired, "slow-list")
		}
		slices.Sort(fired)
		trials = append(trials, model.TrialResult{Index: i, Verdict: v, FaultsFired: fired})
	}
	trials = append(trials, model.TrialResult{Index: 20, Verdict: model.VerdictError, FaultsFired: []string{"drop-create"}})
	got, err := FaultAttribution(rules, trials, 0.05)
	if err != nil {
		t.Fatal(err)
	}
	drop, slow, always := got[0], got[1], got[2]
	if drop.Fired != 10 || drop.FiredFailures != 10 || drop.NotFired != 10 || drop.NotFiredFailures != 0 {
		t.Fatalf("drop-create counts %+v (error trials must not count)", drop)
	}
	wantP, _ := Fisher(Table{A: 10, B: 0, C: 0, D: 10}, TwoSided)
	// A probability rule is labelled an association like any other: firing
	// at least once depends on how many matching requests the agent made.
	if drop.PValue == nil || *drop.PValue != wantP || !drop.Significant || drop.Interpretation != InterpretationAssociation {
		t.Fatalf("drop-create %+v", drop)
	}
	if !slow.Testable || slow.Significant || slow.Interpretation != InterpretationAssociation {
		t.Fatalf("slow-list %+v", slow)
	}
	if always.Testable || always.PValue != nil || always.QValue != nil || always.Significant {
		t.Fatalf("always-on %+v", always)
	}
	// BH across the two testable rules.
	q, _ := BenjaminiHochberg([]float64{*drop.PValue, *slow.PValue})
	if *drop.QValue != q[0] || *slow.QValue != q[1] {
		t.Fatalf("q-values %v %v, want %v", *drop.QValue, *slow.QValue, q)
	}
	if _, err := FaultAttribution(rules, trials, 0); !errs.Is(err, errs.KindUsage) {
		t.Fatalf("fdr 0: %v", err)
	}
}

// Barnard's region construction is O(nc*nb); a report with a few hundred
// trials per side must stay fast and agree with the exact-tie symmetry
// p(x, n, x, n) = 1.
func TestBarnardScales(t *testing.T) {
	r, err := Barnard(470, 500, 490, 500)
	if err != nil {
		t.Fatal(err)
	}
	if !(r.PValue > 0 && r.PValue < 0.01) {
		t.Fatalf("470/500 vs 490/500: p = %v", r.PValue)
	}
	if same, _ := Barnard(250, 500, 250, 500); same.PValue != 1 {
		t.Fatalf("equal rates: p = %v", same.PValue)
	}
}
