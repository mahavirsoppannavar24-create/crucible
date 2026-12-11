package stats

import (
	"math"

	"gonum.org/v1/gonum/stat/distuv"

	"github.com/crucible-verify/crucible/internal/spec"
)

// Interval is a two-sided confidence interval for a binomial proportion.
type Interval struct {
	// Method is spec.IntervalWilson or spec.IntervalClopperPearson.
	Method     string  `json:"method"`
	Confidence float64 `json:"confidence"`
	Low        float64 `json:"low"`
	High       float64 `json:"high"`
}

// Contains reports whether p lies in the closed interval.
func (iv Interval) Contains(p float64) bool { return p >= iv.Low && p <= iv.High }

// normalQuantile returns the two-sided critical value z with
// P(|Z| <= z) = conf.
func normalQuantile(conf float64) float64 {
	return distuv.UnitNormal.Quantile(0.5 + 0.5*conf)
}

// Wilson returns the Wilson score interval for x successes in n trials
// (Wilson 1927, without continuity correction), computed with the same
// algebra as Newcombe (1998) eq. 3. The bounds are exactly 0 when x = 0 and
// exactly 1 when x = n, where the formula is analytically 0 or 1 but
// rounding would leave a residue.
func Wilson(x, n int, conf float64) (Interval, error) {
	if err := checkCounts("wilson", x, n); err != nil {
		return Interval{}, err
	}
	if err := checkConfidence("wilson", conf); err != nil {
		return Interval{}, err
	}
	z := normalQuantile(conf)
	fn := float64(n)
	p := float64(x) / fn
	q := 1 - p
	denom := 2 * (fn + z*z)
	center := (2*fn*p + z*z) / denom
	delta := z / denom * math.Sqrt(4*fn*p*q+z*z)
	lo, hi := center-delta, center+delta
	if x == 0 {
		lo = 0
	}
	if x == n {
		hi = 1
	}
	return Interval{Method: spec.IntervalWilson, Confidence: conf, Low: clamp01(lo), High: clamp01(hi)}, nil
}

// ClopperPearson returns the exact (Clopper-Pearson 1934) interval:
// low = B^-1(a/2; x, n-x+1), high = B^-1(1-a/2; x+1, n-x) with a = 1-conf,
// where B^-1 is the beta quantile; low is 0 when x = 0 and high is 1 when
// x = n. The interval inverts two one-sided binomial tests, so its coverage
// is at least conf for every true proportion.
func ClopperPearson(x, n int, conf float64) (Interval, error) {
	if err := checkCounts("clopper-pearson", x, n); err != nil {
		return Interval{}, err
	}
	if err := checkConfidence("clopper-pearson", conf); err != nil {
		return Interval{}, err
	}
	a := 1 - conf
	lo, hi := 0.0, 1.0
	if x > 0 {
		lo = distuv.Beta{Alpha: float64(x), Beta: float64(n - x + 1)}.Quantile(a / 2)
	}
	if x < n {
		hi = distuv.Beta{Alpha: float64(x + 1), Beta: float64(n - x)}.Quantile(1 - a/2)
	}
	return Interval{Method: spec.IntervalClopperPearson, Confidence: conf, Low: clamp01(lo), High: clamp01(hi)}, nil
}

// ProportionInterval dispatches on method (wilson or clopper-pearson; empty
// means wilson).
func ProportionInterval(method string, x, n int, conf float64) (Interval, error) {
	switch method {
	case "", spec.IntervalWilson:
		return Wilson(x, n, conf)
	case spec.IntervalClopperPearson:
		return ClopperPearson(x, n, conf)
	default:
		return Interval{}, domainErr("interval", "unknown interval method %q (use wilson or clopper-pearson)", method)
	}
}

// Newcombe returns the hybrid score interval for the difference of two
// independent proportions d = x1/n1 - x2/n2 (Newcombe 1998, method 10):
//
//	low  = d - sqrt((p1 - l1)^2 + (u2 - p2)^2)
//	high = d + sqrt((u1 - p1)^2 + (p2 - l2)^2)
//
// where (l_i, u_i) are the Wilson score intervals of each proportion at the
// same confidence. Unlike the Wald interval it stays inside [-1, 1] and
// behaves well at 0/n and n/n, which are common in agent trials.
func Newcombe(x1, n1, x2, n2 int, conf float64) (diff float64, iv Interval, err error) {
	w1, err := Wilson(x1, n1, conf)
	if err != nil {
		return 0, Interval{}, err
	}
	w2, err := Wilson(x2, n2, conf)
	if err != nil {
		return 0, Interval{}, err
	}
	p1 := float64(x1) / float64(n1)
	p2 := float64(x2) / float64(n2)
	d := p1 - p2
	lo := d - math.Sqrt(sq(p1-w1.Low)+sq(w2.High-p2))
	hi := d + math.Sqrt(sq(w1.High-p1)+sq(p2-w2.Low))
	return d, Interval{Method: "newcombe-hybrid-score", Confidence: conf, Low: lo, High: hi}, nil
}

func sq(v float64) float64 { return v * v }

func clamp01(v float64) float64 {
	switch {
	case v < 0:
		return 0
	case v > 1:
		return 1
	}
	return v
}
