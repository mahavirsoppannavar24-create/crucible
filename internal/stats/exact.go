package stats

import (
	"math"
	"math/bits"
)

// Alternative selects the alternative hypothesis of a test.
type Alternative string

const (
	// Less: the tested cell (or proportion) is smaller than under H0.
	Less Alternative = "less"
	// Greater: the tested cell is larger than under H0.
	Greater Alternative = "greater"
	// TwoSided: either direction.
	TwoSided Alternative = "two-sided"
)

// Table is a 2x2 contingency table [[A, B], [C, D]].
type Table struct {
	A, B, C, D int
}

func (t Table) check(op string) error {
	if t.A < 0 || t.B < 0 || t.C < 0 || t.D < 0 {
		return domainErr(op, "table cells must be non-negative, got [[%d %d] [%d %d]]", t.A, t.B, t.C, t.D)
	}
	return nil
}

// fisherRelTol is the relative tolerance under which two hypergeometric
// probabilities count as equal in the two-sided Fisher test, so tables that
// are mathematically as probable as the observed one are not excluded by
// rounding (the convention of R's fisher.test).
const fisherRelTol = 1e-7

// lchoose returns log C(n, k) for 0 <= k <= n.
func lchoose(n, k int) float64 {
	a, _ := math.Lgamma(float64(n + 1))
	b, _ := math.Lgamma(float64(k + 1))
	c, _ := math.Lgamma(float64(n - k + 1))
	return a - b - c
}

// Fisher returns the p-value of Fisher's exact test for t. Conditioning on
// both margins, the cell A follows the hypergeometric distribution
//
//	P(A = x) = C(A+B, x) C(C+D, A+C-x) / C(N, A+C),
//
// evaluated in log space through log-gamma so large tables neither overflow
// nor lose precision. Less is P(A <= a), Greater is P(A >= a); TwoSided sums
// the probabilities of every table no more probable than the observed one
// (with relative tolerance 1e-7). A table with an empty row or column has a
// single possible configuration and p-value 1.
func Fisher(t Table, alt Alternative) (float64, error) {
	if err := t.check("fisher"); err != nil {
		return 0, err
	}
	r1, r2, c1 := t.A+t.B, t.C+t.D, t.A+t.C
	n := r1 + r2
	lo := max(0, c1-r2)
	hi := min(r1, c1)
	logDenom := lchoose(n, c1)
	logp := make([]float64, hi-lo+1)
	for x := lo; x <= hi; x++ {
		logp[x-lo] = lchoose(r1, x) + lchoose(r2, c1-x) - logDenom
	}
	obs := t.A - lo
	var include func(i int) bool
	switch alt {
	case Less:
		include = func(i int) bool { return i <= obs }
	case Greater:
		include = func(i int) bool { return i >= obs }
	case TwoSided:
		limit := logp[obs] + math.Log1p(fisherRelTol)
		include = func(i int) bool { return logp[i] <= limit }
	default:
		return 0, domainErr("fisher", "unknown alternative %q", alt)
	}
	return sumExp(logp, include), nil
}

// sumExp returns sum(exp(v[i])) over included i, scaled by the largest
// included term so that small probabilities are not flushed to zero before
// they are added, and clipped to 1 (the sum of all hypergeometric
// probabilities is 1 up to rounding).
func sumExp(v []float64, include func(i int) bool) float64 {
	m := math.Inf(-1)
	for i := range v {
		if include(i) && v[i] > m {
			m = v[i]
		}
	}
	if math.IsInf(m, -1) {
		return 0
	}
	s := 0.0
	for i := range v {
		if include(i) {
			s += math.Exp(v[i] - m)
		}
	}
	return math.Min(1, s*math.Exp(m))
}

// Barnard's test parameters. The nuisance parameter (the common pass
// probability under H0) is maximized over a uniform grid of barnardGrid
// points on [0, 1], then refined by golden-section search on the two grid
// cells around each of the barnardRefine best local maxima.
const (
	barnardGrid   = 1000
	barnardRefine = 3
	// barnardMaxCells bounds nc*nb, the number of outcome pairs whose
	// statistic is ordered against the observed one. Beyond it the
	// computation is too slow for a report; Fisher's test is the
	// alternative.
	barnardMaxCells = 100_000_000
)

// BarnardResult is the outcome of Barnard's unconditional test.
type BarnardResult struct {
	// Statistic is the pooled score statistic
	// Z = (p_b - p_c) / sqrt(p (1 - p) (1/nc + 1/nb)), with p the pooled
	// pass rate; positive values point towards a regression. It is 0 when
	// the two observed rates are equal.
	Statistic float64 `json:"statistic"`
	// PValue = sup over pi in [0, 1] of P(Z >= Z_obs | p_c = p_b = pi).
	PValue float64 `json:"pValue"`
	// Nuisance is the pi at which the supremum was attained.
	Nuisance float64 `json:"nuisance"`
}

// Barnard runs Barnard's exact unconditional test of H0: p_c = p_b against
// the one-sided H1: p_c < p_b, for a candidate with xc passes out of nc
// trials and a baseline with xb out of nb.
//
// Unlike Fisher's test it does not condition on the total number of passes,
// which is not fixed by the design of a trial run, and is more powerful at
// the small sample sizes typical of agent trials. The rejection region is
// the set of outcome pairs whose pooled score statistic is at least the
// observed one; it is computed with exact integer arithmetic so that
// mathematically tied pairs are always included. The p-value is the
// supremum of the region's probability over the nuisance parameter.
//
// If either sample is empty the test has no information and the p-value
// is 1.
func Barnard(xc, nc, xb, nb int) (BarnardResult, error) {
	if nc < 0 || nb < 0 || xc < 0 || xb < 0 || xc > nc || xb > nb {
		return BarnardResult{}, domainErr("barnard", "invalid counts %d/%d (candidate) and %d/%d (baseline)", xc, nc, xb, nb)
	}
	if nc == 0 || nb == 0 {
		return BarnardResult{PValue: 1}, nil
	}
	if nc*nb > barnardMaxCells {
		return BarnardResult{}, domainErr("barnard", "sample sizes %d and %d exceed the supported %d outcome pairs; use the fisher test", nc, nb, barnardMaxCells)
	}
	obs := newScore(xc, xb, nc, nb)
	// region[x1] is the smallest baseline count x2 such that every
	// (x1, x2') with x2' >= x2 is in the rejection region, when the region
	// restricted to x1 is an upper set in x2 (the pooled score statistic is
	// increasing in x2 for fixed x1, so this is the normal case). members
	// holds the explicit pairs for rows where it is not, so correctness does
	// not depend on that monotonicity.
	region := make([]int, nc+1)
	var members [][2]int
	for x1 := 0; x1 <= nc; x1++ {
		first := -1
		upper := true
		for x2 := 0; x2 <= nb; x2++ {
			in := newScore(x1, x2, nc, nb).atLeast(obs)
			if in && first < 0 {
				first = x2
			}
			if !in && first >= 0 {
				upper = false
			}
		}
		switch {
		case first < 0:
			region[x1] = nb + 1
		case upper:
			region[x1] = first
		default:
			region[x1] = nb + 1
			for x2 := 0; x2 <= nb; x2++ {
				if newScore(x1, x2, nc, nb).atLeast(obs) {
					members = append(members, [2]int{x1, x2})
				}
			}
		}
	}
	ev := newBarnardEval(nc, nb, region, members)
	grid := make([]float64, barnardGrid)
	best, bestPi := -1.0, 0.0
	for i := range grid {
		pi := float64(i) / float64(barnardGrid-1)
		grid[i] = ev.prob(pi)
		if grid[i] > best {
			best, bestPi = grid[i], pi
		}
	}
	for _, i := range topLocalMaxima(grid, barnardRefine) {
		a := float64(max(i-1, 0)) / float64(barnardGrid-1)
		b := float64(min(i+1, barnardGrid-1)) / float64(barnardGrid-1)
		pi, v := goldenMax(ev.prob, a, b)
		if v > best {
			best, bestPi = v, pi
		}
	}
	return BarnardResult{Statistic: obs.value(), PValue: math.Min(1, best), Nuisance: bestPi}, nil
}

// score represents the pooled score statistic of one outcome pair exactly.
// With D = x2*nc - x1*nb and S = x1 + x2, N = nc + nb,
//
//	Z^2 = N D^2 / (nc nb S (N - S)),
//
// so Z values of pairs with the same (nc, nb) compare like
// sign(D) * D^2 / (S (N - S)), a ratio of integers.
type score struct {
	sign     int
	num, den uint64 // D^2 and S (N - S); den is 0 only when D is 0
	nc, nb   int
	d        int64
	s        int64
}

func newScore(x1, x2, nc, nb int) score {
	d := int64(x2)*int64(nc) - int64(x1)*int64(nb)
	s := int64(x1 + x2)
	n := int64(nc + nb)
	sc := score{nc: nc, nb: nb, d: d, s: s}
	switch {
	case d > 0:
		sc.sign = 1
	case d < 0:
		sc.sign = -1
	}
	ad := uint64(d)
	if d < 0 {
		ad = uint64(-d)
	}
	sc.num = ad * ad
	sc.den = uint64(s * (n - s))
	return sc
}

// atLeast reports whether z(sc) >= z(o).
func (sc score) atLeast(o score) bool {
	if sc.sign != o.sign {
		return sc.sign > o.sign
	}
	if sc.sign == 0 {
		return true
	}
	// Compare num/den with o.num/o.den using 128-bit products.
	h1, l1 := bits.Mul64(sc.num, o.den)
	h2, l2 := bits.Mul64(o.num, sc.den)
	cmp := 0
	switch {
	case h1 > h2 || (h1 == h2 && l1 > l2):
		cmp = 1
	case h1 < h2 || (h1 == h2 && l1 < l2):
		cmp = -1
	}
	if sc.sign > 0 {
		return cmp >= 0
	}
	return cmp <= 0
}

func (sc score) value() float64 {
	if sc.sign == 0 {
		return 0
	}
	n := float64(sc.nc + sc.nb)
	p := float64(sc.s) / n
	se := math.Sqrt(p * (1 - p) * (1/float64(sc.nc) + 1/float64(sc.nb)))
	return (float64(sc.d) / (float64(sc.nc) * float64(sc.nb))) / se
}

// barnardEval evaluates P(region | pi) for the product of two binomials.
type barnardEval struct {
	nc, nb   int
	lc1, lc2 []float64
	region   []int
	members  [][2]int
	pmf1     []float64
	pmf2     []float64
	sf2      []float64
}

func newBarnardEval(nc, nb int, region []int, members [][2]int) *barnardEval {
	ev := &barnardEval{nc: nc, nb: nb, region: region, members: members,
		lc1: make([]float64, nc+1), lc2: make([]float64, nb+1),
		pmf1: make([]float64, nc+1), pmf2: make([]float64, nb+1), sf2: make([]float64, nb+2)}
	for k := 0; k <= nc; k++ {
		ev.lc1[k] = lchoose(nc, k)
	}
	for k := 0; k <= nb; k++ {
		ev.lc2[k] = lchoose(nb, k)
	}
	return ev
}

func binomPMF(dst, lc []float64, n int, pi float64) {
	switch pi {
	case 0:
		clear(dst)
		dst[0] = 1
		return
	case 1:
		clear(dst)
		dst[n] = 1
		return
	}
	lp, lq := math.Log(pi), math.Log1p(-pi)
	for k := 0; k <= n; k++ {
		dst[k] = math.Exp(lc[k] + float64(k)*lp + float64(n-k)*lq)
	}
}

func (ev *barnardEval) prob(pi float64) float64 {
	binomPMF(ev.pmf1, ev.lc1, ev.nc, pi)
	binomPMF(ev.pmf2, ev.lc2, ev.nb, pi)
	ev.sf2[ev.nb+1] = 0
	for k := ev.nb; k >= 0; k-- {
		ev.sf2[k] = ev.sf2[k+1] + ev.pmf2[k]
	}
	total := 0.0
	for x1 := 0; x1 <= ev.nc; x1++ {
		if lo := ev.region[x1]; lo <= ev.nb {
			total += ev.pmf1[x1] * ev.sf2[lo]
		}
	}
	for _, m := range ev.members {
		total += ev.pmf1[m[0]] * ev.pmf2[m[1]]
	}
	return total
}

// topLocalMaxima returns the indexes of up to k grid points that are local
// maxima (not smaller than their neighbours), largest first, ties broken by
// index for determinism.
func topLocalMaxima(v []float64, k int) []int {
	var idx []int
	for i := range v {
		if (i == 0 || v[i] >= v[i-1]) && (i == len(v)-1 || v[i] >= v[i+1]) {
			idx = append(idx, i)
		}
	}
	// Selection of the k best keeps this O(len(v) * k).
	out := make([]int, 0, k)
	used := make(map[int]bool, k)
	for len(out) < k {
		bi := -1
		for _, i := range idx {
			if used[i] {
				continue
			}
			if bi < 0 || v[i] > v[bi] {
				bi = i
			}
		}
		if bi < 0 {
			break
		}
		used[bi] = true
		out = append(out, bi)
	}
	return out
}

// goldenMax maximizes f on [a, b] by golden-section search to an interval
// width of 1e-12 and returns the best point evaluated (including the
// endpoints, so the result is never worse than the grid).
func goldenMax(f func(float64) float64, a, b float64) (float64, float64) {
	const invPhi = 0.6180339887498949
	bestX, bestV := a, f(a)
	if v := f(b); v > bestV {
		bestX, bestV = b, v
	}
	c := b - invPhi*(b-a)
	d := a + invPhi*(b-a)
	fc, fd := f(c), f(d)
	for i := 0; i < 200 && b-a > 1e-12; i++ {
		if fc >= fd {
			b, d, fd = d, c, fc
			c = b - invPhi*(b-a)
			fc = f(c)
		} else {
			a, c, fc = c, d, fd
			d = a + invPhi*(b-a)
			fd = f(d)
		}
	}
	for _, p := range [][2]float64{{c, fc}, {d, fd}} {
		if p[1] > bestV {
			bestX, bestV = p[0], p[1]
		}
	}
	return bestX, bestV
}
