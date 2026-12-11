package stats

import (
	"math"
	"sort"
)

// BenjaminiHochberg returns the BH-adjusted p-values (q-values) of ps, in
// the input order:
//
//	q_(i) = min over j >= i of min(1, m p_(j) / j)
//
// where p_(1) <= ... <= p_(m). Rejecting every hypothesis with q <= Q
// controls the false discovery rate at level Q for independent or
// positively dependent tests (Benjamini and Hochberg 1995). The running
// minimum makes the q-values monotone in the p-values, so the rejected set
// is always a prefix of the sorted p-values.
func BenjaminiHochberg(ps []float64) ([]float64, error) {
	m := len(ps)
	for i, p := range ps {
		if math.IsNaN(p) || p < 0 || p > 1 {
			return nil, domainErr("benjamini-hochberg", "p-value %d is %v, must be in [0, 1]", i, p)
		}
	}
	order := make([]int, m)
	for i := range order {
		order[i] = i
	}
	// Stable sort keeps equal p-values in input order, so the result does
	// not depend on sort internals.
	sort.SliceStable(order, func(a, b int) bool { return ps[order[a]] < ps[order[b]] })
	q := make([]float64, m)
	running := 1.0
	for r := m - 1; r >= 0; r-- {
		i := order[r]
		// m/rank is computed first: it is >= 1, so the rounded product
		// is never below p (rounding is monotone and p is representable).
		// p*m/rank in the other order can land one ulp below p.
		v := ps[i] * (float64(m) / float64(r+1))
		running = math.Min(running, v)
		q[i] = math.Min(1, running)
	}
	return q, nil
}

// PassK estimates pass^k, the probability that k independent trials all
// pass, from c passes in n trials with the unbiased estimator
// C(c, k) / C(n, k) (the hypergeometric probability that k trials drawn
// without replacement from the n observed all passed). It is computed as a
// sum of logarithms of the ratios (c-i)/(n-i), which stays accurate for
// large n where the binomial coefficients overflow. k must be between 1
// and n; the estimate is 0 when c < k.
func PassK(c, n, k int) (float64, error) {
	if err := checkCounts("pass-k", c, n); err != nil {
		return 0, err
	}
	if k < 1 || k > n {
		return 0, domainErr("pass-k", "k must be in [1, %d], got %d", n, k)
	}
	if c < k {
		return 0, nil
	}
	if c == n {
		return 1, nil
	}
	s := 0.0
	for i := 0; i < k; i++ {
		s += math.Log(float64(c-i)) - math.Log(float64(n-i))
	}
	return math.Exp(s), nil
}
