package stats

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"testing"
)

// Tolerances against the SciPy reference values. Closed forms and exact
// sums must agree to 1e-9 (relative, with an absolute floor for values near
// zero). Barnard's p-value is a supremum found numerically by both
// implementations, so it gets 1e-6.
const (
	tolClosed  = 1e-9
	tolBarnard = 1e-6
)

type reference struct {
	Versions   map[string]string `json:"versions"`
	Proportion []struct {
		X          int        `json:"x"`
		N          int        `json:"n"`
		Confidence float64    `json:"confidence"`
		Wilson     [2]float64 `json:"wilson"`
		Exact      [2]float64 `json:"exact"`
		ExactBeta  [2]float64 `json:"exactBeta"`
	} `json:"proportion"`
	Fisher []struct {
		Table    [2][2]int `json:"table"`
		Less     float64   `json:"less"`
		Greater  float64   `json:"greater"`
		TwoSided float64   `json:"two-sided"`
	} `json:"fisher"`
	Barnard []struct {
		XC, NC, XB, NB int
		Statistic      *float64 `json:"statistic"`
		PValue         float64  `json:"pvalue"`
		// PValueExactTies is the same supremum over a rejection region
		// decided with rational arithmetic; ScipyRegionDiffers marks cases
		// where SciPy's floating-point comparison dropped tied pairs.
		PValueExactTies    float64 `json:"pvalueExactTies"`
		ScipyRegionDiffers bool    `json:"scipyRegionDiffers"`
	} `json:"barnard"`
	Newcombe []struct {
		X1, N1, X2, N2 int
		Confidence     float64 `json:"confidence"`
		Diff           float64 `json:"diff"`
		Low            float64 `json:"low"`
		High           float64 `json:"high"`
	} `json:"newcombe"`
	BH []struct {
		P []float64 `json:"p"`
		Q []float64 `json:"q"`
	} `json:"bh"`
	PassK []struct {
		C, N, K int
		Value   float64 `json:"value"`
	} `json:"passK"`
}

func loadReference(t *testing.T) *reference {
	t.Helper()
	data, err := os.ReadFile("testdata/scipy_reference.json")
	if err != nil {
		t.Fatalf("read reference fixtures (regenerate with testdata/reference/generate.py): %v", err)
	}
	var ref reference
	if err := json.Unmarshal(data, &ref); err != nil {
		t.Fatal(err)
	}
	if len(ref.Proportion) == 0 || len(ref.Fisher) == 0 || len(ref.Barnard) == 0 {
		t.Fatal("reference fixtures are incomplete")
	}
	return &ref
}

// relNear compares with relative tolerance tol and an absolute floor of
// tol*1e-6, so that tiny p-values are still compared relatively.
func relNear(got, want, tol float64) bool {
	return math.Abs(got-want) <= tol*math.Abs(want)+tol*1e-6
}

func TestIntervalsMatchSciPy(t *testing.T) {
	ref := loadReference(t)
	for _, c := range ref.Proportion {
		name := fmt.Sprintf("%d/%d@%v", c.X, c.N, c.Confidence)
		w, err := Wilson(c.X, c.N, c.Confidence)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !relNear(w.Low, c.Wilson[0], tolClosed) || !relNear(w.High, c.Wilson[1], tolClosed) {
			t.Errorf("wilson %s = [%.17g, %.17g], scipy [%.17g, %.17g]", name, w.Low, w.High, c.Wilson[0], c.Wilson[1])
		}
		cp, err := ClopperPearson(c.X, c.N, c.Confidence)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !relNear(cp.Low, c.Exact[0], tolClosed) || !relNear(cp.High, c.Exact[1], tolClosed) {
			t.Errorf("clopper-pearson %s = [%.17g, %.17g], scipy binomtest [%.17g, %.17g]", name, cp.Low, cp.High, c.Exact[0], c.Exact[1])
		}
		if !relNear(cp.Low, c.ExactBeta[0], tolClosed) || !relNear(cp.High, c.ExactBeta[1], tolClosed) {
			t.Errorf("clopper-pearson %s = [%.17g, %.17g], scipy beta.ppf [%.17g, %.17g]", name, cp.Low, cp.High, c.ExactBeta[0], c.ExactBeta[1])
		}
		if c.X == 0 && (w.Low != 0 || cp.Low != 0) {
			t.Errorf("%s: lower bound must be exactly 0", name)
		}
		if c.X == c.N && (w.High != 1 || cp.High != 1) {
			t.Errorf("%s: upper bound must be exactly 1", name)
		}
	}
}

func TestFisherMatchesSciPy(t *testing.T) {
	ref := loadReference(t)
	for _, c := range ref.Fisher {
		tb := Table{A: c.Table[0][0], B: c.Table[0][1], C: c.Table[1][0], D: c.Table[1][1]}
		for _, k := range []struct {
			alt  Alternative
			want float64
		}{{Less, c.Less}, {Greater, c.Greater}, {TwoSided, c.TwoSided}} {
			got, err := Fisher(tb, k.alt)
			if err != nil {
				t.Fatal(err)
			}
			if !relNear(got, k.want, tolClosed) {
				t.Errorf("fisher %v %s = %.17g, scipy %.17g", c.Table, k.alt, got, k.want)
			}
		}
	}
}

func TestBarnardMatchesSciPy(t *testing.T) {
	ref := loadReference(t)
	for _, c := range ref.Barnard {
		got, err := Barnard(c.XC, c.NC, c.XB, c.NB)
		if err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("%d/%d vs %d/%d", c.XC, c.NC, c.XB, c.NB)
		if !relNear(got.PValue, c.PValueExactTies, tolBarnard) {
			t.Errorf("barnard %s p = %.12g, exact-tie reference %.12g", name, got.PValue, c.PValueExactTies)
		}
		switch {
		case !c.ScipyRegionDiffers && !relNear(got.PValue, c.PValue, tolBarnard):
			t.Errorf("barnard %s p = %.12g, scipy.stats.barnard_exact %.12g", name, got.PValue, c.PValue)
		case c.ScipyRegionDiffers && got.PValue < c.PValue:
			// Including tied pairs can only enlarge the region.
			t.Errorf("barnard %s p = %.12g is below scipy's tie-dropping value %.12g", name, got.PValue, c.PValue)
		}
		// SciPy's statistic is oriented (p_c - p_b)/se; ours is the
		// negation, so that positive values point towards a regression.
		if c.Statistic != nil && !relNear(-got.Statistic, *c.Statistic, tolClosed) {
			t.Errorf("barnard %s statistic = %.17g, scipy %.17g", name, got.Statistic, -*c.Statistic)
		}
	}
}

func TestNewcombeMatchesReference(t *testing.T) {
	ref := loadReference(t)
	for _, c := range ref.Newcombe {
		d, iv, err := Newcombe(c.X1, c.N1, c.X2, c.N2, c.Confidence)
		if err != nil {
			t.Fatal(err)
		}
		if !relNear(d, c.Diff, tolClosed) || !relNear(iv.Low, c.Low, tolClosed) || !relNear(iv.High, c.High, tolClosed) {
			t.Errorf("newcombe %d/%d - %d/%d @%v = %.12g [%.12g, %.12g], reference %.12g [%.12g, %.12g]",
				c.X1, c.N1, c.X2, c.N2, c.Confidence, d, iv.Low, iv.High, c.Diff, c.Low, c.High)
		}
	}
}

// Newcombe (1998), Table II, method 10, as printed (4 decimals): an
// independent check that the hybrid score construction is the published one.
func TestNewcombePublishedExamples(t *testing.T) {
	for _, c := range []struct {
		x1, n1, x2, n2 int
		lo, hi         float64
	}{
		{56, 70, 48, 80, 0.0524, 0.3339},
		{9, 10, 3, 10, 0.1705, 0.8090},
	} {
		_, iv, err := Newcombe(c.x1, c.n1, c.x2, c.n2, 0.95)
		if err != nil {
			t.Fatal(err)
		}
		if math.Abs(iv.Low-c.lo) > 5e-5 || math.Abs(iv.High-c.hi) > 5e-5 {
			t.Errorf("%d/%d - %d/%d = [%.4f, %.4f], published [%.4f, %.4f]", c.x1, c.n1, c.x2, c.n2, iv.Low, iv.High, c.lo, c.hi)
		}
	}
}

func TestBenjaminiHochbergMatchesSciPy(t *testing.T) {
	ref := loadReference(t)
	for _, c := range ref.BH {
		q, err := BenjaminiHochberg(c.P)
		if err != nil {
			t.Fatal(err)
		}
		for i := range q {
			if !relNear(q[i], c.Q[i], tolClosed) {
				t.Errorf("bh %v: q[%d] = %.17g, scipy %.17g", c.P, i, q[i], c.Q[i])
			}
		}
	}
}

func TestPassKMatchesExactFractions(t *testing.T) {
	ref := loadReference(t)
	for _, c := range ref.PassK {
		got, err := PassK(c.C, c.N, c.K)
		if err != nil {
			t.Fatal(err)
		}
		if !relNear(got, c.Value, tolClosed) {
			t.Errorf("pass^%d for %d/%d = %.17g, exact %.17g", c.K, c.C, c.N, got, c.Value)
		}
	}
}
