"""Generate SciPy reference values for internal/stats.

Run from this directory:

    uv run --locked python generate.py

The output, ../scipy_reference.json, is committed. Go tests read it and never
invoke Python. Every case records its inputs and the value SciPy computes, so
a reviewer can re-run any single case by hand.

Orientation conventions (they match the Go API, not SciPy's):

* Proportion intervals: x successes out of n.
* Fisher: table [[a, b], [c, d]]; the tested cell is a; "less" is
  P(X <= a), "greater" is P(X >= a), two-sided sums tables at most as
  probable as the observed one.
* Barnard: candidate xc/nc versus baseline xb/nb, one-sided H1:
  p_candidate < p_baseline. SciPy places the two samples in columns, so the
  SciPy table is [[xc, xb], [nc - xc, nb - xb]] with alternative="less".
  SciPy decides membership of the rejection region with floating-point
  comparisons, so outcome pairs whose statistic ties the observed one exactly
  (they exist whenever, for example, nc == nb) can be excluded by rounding,
  which understates the p-value. Each Barnard case therefore records SciPy's
  barnard_exact value and an exact-tie reference: the same supremum over the
  nuisance parameter (scipy.stats.binom probabilities, a dense grid refined
  by scipy.optimize.minimize_scalar) of the region decided with rational
  arithmetic. The Go implementation is tested against the exact-tie value and
  must agree with barnard_exact whenever the two regions coincide.
* Newcombe: hybrid score interval (method 10) for p1 - p2 built from SciPy's
  Wilson score intervals.
"""

from __future__ import annotations

import json
import math
import platform
from fractions import Fraction
from pathlib import Path

import numpy as np
import scipy
from scipy import optimize, special, stats

CONFIDENCES = [0.8, 0.9, 0.95, 0.99]
# Number of Sobol sampling points for SciPy's shgo optimizer in barnard_exact.
# The default (32) is coarse; a large value makes SciPy's supremum a reliable
# reference for the nuisance-parameter maximization.
BARNARD_SHGO_POINTS = 1024


def proportion_cases() -> list[dict]:
    out = []
    for n in [1, 2, 3, 5, 7, 10, 20, 37, 50, 100, 1000]:
        xs = sorted({0, 1, n // 3, n // 2, n - 1, n} & set(range(n + 1)))
        for x in xs:
            for conf in CONFIDENCES:
                res = stats.binomtest(x, n)
                w = res.proportion_ci(confidence_level=conf, method="wilson")
                e = res.proportion_ci(confidence_level=conf, method="exact")
                a = 1 - conf
                # Clopper-Pearson through the beta quantile, the definition
                # the Go implementation uses; recorded for cross-checking the
                # root-finding SciPy uses in binomtest.
                blo = 0.0 if x == 0 else float(stats.beta.ppf(a / 2, x, n - x + 1))
                bhi = 1.0 if x == n else float(stats.beta.ppf(1 - a / 2, x + 1, n - x))
                out.append(
                    {
                        "x": x,
                        "n": n,
                        "confidence": conf,
                        "wilson": [float(w.low), float(w.high)],
                        "exact": [float(e.low), float(e.high)],
                        "exactBeta": [blo, bhi],
                    }
                )
    return out


FISHER_TABLES = [
    [[8, 2], [1, 5]],
    [[6, 2], [1, 4]],
    [[1, 0], [0, 1]],
    [[0, 1], [1, 0]],
    [[1, 0], [0, 0]],
    [[0, 0], [0, 1]],
    [[0, 5], [0, 5]],
    [[5, 0], [5, 0]],
    [[0, 10], [10, 0]],
    [[10, 0], [0, 10]],
    [[3, 47], [10, 2]],
    [[2, 7], [8, 2]],
    [[7, 12], [8, 3]],
    [[12, 5], [29, 2]],
    [[100, 0], [90, 10]],
    [[95, 5], [100, 0]],
    [[0, 30], [1, 1]],
    [[20, 0], [0, 1]],
    [[45, 5], [30, 20]],
    [[400, 600], [350, 650]],
    [[1, 999], [10, 990]],
    [[50, 50], [50, 50]],
    [[3, 3], [3, 3]],
    [[9, 1], [3, 7]],
]


def fisher_cases() -> list[dict]:
    out = []
    for t in FISHER_TABLES:
        case = {"table": t}
        for alt in ["less", "greater", "two-sided"]:
            case[alt] = float(stats.fisher_exact(t, alternative=alt).pvalue)
        out.append(case)
    return out


BARNARD_INPUTS = [
    # (xc, nc, xb, nb): candidate passes/trials, baseline passes/trials.
    (7, 15, 12, 15),
    (0, 1, 1, 1),
    (1, 1, 0, 1),
    (1, 1, 1, 1),
    (0, 5, 5, 5),
    (5, 5, 5, 5),
    (0, 5, 0, 5),
    (5, 5, 0, 5),
    (3, 5, 50, 50),
    (8, 10, 10, 10),
    (6, 10, 10, 10),
    (9, 10, 9, 10),
    (15, 20, 20, 20),
    (30, 50, 48, 50),
    (44, 50, 48, 50),
    (17, 25, 40, 50),
    (95, 100, 100, 100),
    (88, 100, 97, 100),
    (180, 200, 195, 200),
    (2, 3, 30, 30),
    (1, 2, 3, 3),
]


def _scipy_region(xc: int, nc: int, xb: int, nb: int) -> np.ndarray:
    """Rejection region exactly as scipy.stats.barnard_exact computes it."""
    x1 = np.arange(nc + 1).reshape(-1, 1)
    x2 = np.arange(nb + 1).reshape(1, -1)
    p1, p2 = x1 / nc, x2 / nb
    p = (x1 + x2) / (nc + nb)
    var = p * (1 - p) * (1 / nc + 1 / nb)
    with np.errstate(divide="ignore", invalid="ignore"):
        w = np.divide(p1 - p2, np.sqrt(var))
    w[p1 == p2] = 0
    return w <= w[xc, xb]


def _exact_region(xc: int, nc: int, xb: int, nb: int) -> np.ndarray:
    """Pairs with Z = (p_c - p_b)/se <= Z_obs, decided with rationals.

    Z^2 is proportional to D^2 / (S (N - S)) with D = x1*nb - x2*nc and
    S = x1 + x2, and the sign of Z is the sign of D.
    """
    total = nc + nb

    def key(a: int, b: int) -> Fraction:
        d = a * nb - b * nc
        if d == 0:
            return Fraction(0)
        s = a + b
        return (1 if d > 0 else -1) * Fraction(d * d, s * (total - s))

    obs = key(xc, xb)
    return np.array([[key(a, b) <= obs for b in range(nb + 1)] for a in range(nc + 1)])


def _region_sup(region: np.ndarray, nc: int, nb: int) -> float:
    def prob(pi: float) -> float:
        a = stats.binom.pmf(np.arange(nc + 1), nc, pi)
        b = stats.binom.pmf(np.arange(nb + 1), nb, pi)
        return float((np.outer(a, b) * region).sum())

    grid = np.linspace(0.0, 1.0, 4001)
    vals = np.array([prob(x) for x in grid])
    best = float(vals.max())
    peaks = [i for i in range(len(vals)) if (i == 0 or vals[i] >= vals[i - 1]) and (i == len(vals) - 1 or vals[i] >= vals[i + 1])]
    for i in sorted(peaks, key=lambda i: -vals[i])[:3]:
        lo, hi = grid[max(i - 1, 0)], grid[min(i + 1, len(grid) - 1)]
        r = optimize.minimize_scalar(lambda x: -prob(x), bounds=(lo, hi), method="bounded", options={"xatol": 1e-13})
        best = max(best, float(-r.fun))
    return min(best, 1.0)


def barnard_cases() -> list[dict]:
    out = []
    for xc, nc, xb, nb in BARNARD_INPUTS:
        table = [[xc, xb], [nc - xc, nb - xb]]
        res = stats.barnard_exact(table, alternative="less", pooled=True, n=BARNARD_SHGO_POINTS)
        stat = float(res.statistic)
        exact = _exact_region(xc, nc, xb, nb)
        differs = bool((_scipy_region(xc, nc, xb, nb) != exact).any())
        out.append(
            {
                "xc": xc,
                "nc": nc,
                "xb": xb,
                "nb": nb,
                # SciPy's statistic is (p_c - p_b) / se; NaN is encoded as null.
                "statistic": None if math.isnan(stat) else stat,
                "pvalue": float(res.pvalue),
                "pvalueExactTies": _region_sup(exact, nc, nb),
                "scipyRegionDiffers": differs,
            }
        )
    return out


NEWCOMBE_INPUTS = [
    (56, 70, 48, 80),
    (9, 10, 3, 10),
    (6, 7, 2, 7),
    (5, 56, 0, 29),
    (0, 10, 0, 20),
    (0, 10, 10, 10),
    (10, 10, 0, 10),
    (1, 1, 0, 1),
    (1, 1, 1, 1),
    (45, 50, 49, 50),
    (17, 25, 40, 50),
]


def newcombe_cases() -> list[dict]:
    out = []
    for x1, n1, x2, n2 in NEWCOMBE_INPUTS:
        for conf in [0.9, 0.95, 0.99]:
            w1 = stats.binomtest(x1, n1).proportion_ci(confidence_level=conf, method="wilson")
            w2 = stats.binomtest(x2, n2).proportion_ci(confidence_level=conf, method="wilson")
            p1, p2 = x1 / n1, x2 / n2
            d = p1 - p2
            lo = d - math.sqrt((p1 - w1.low) ** 2 + (w2.high - p2) ** 2)
            hi = d + math.sqrt((w1.high - p1) ** 2 + (p2 - w2.low) ** 2)
            out.append(
                {"x1": x1, "n1": n1, "x2": x2, "n2": n2, "confidence": conf, "diff": d, "low": lo, "high": hi}
            )
    return out


BH_INPUTS = [
    [0.01],
    [1.0],
    [0.0, 0.0, 1.0],
    [0.01, 0.02, 0.03, 0.04, 0.05],
    [0.05, 0.04, 0.03, 0.02, 0.01],
    [0.001, 0.008, 0.039, 0.041, 0.042, 0.06, 0.074, 0.205, 0.212, 0.216, 0.222, 0.251, 0.269, 0.275, 0.34],
    [0.5, 0.5, 0.5, 0.5],
    [0.9, 0.01, 0.6, 0.02, 0.3],
    [1e-10, 0.2, 0.2, 0.8, 0.99, 1.0],
]


def bh_cases() -> list[dict]:
    return [{"p": ps, "q": [float(v) for v in stats.false_discovery_control(np.array(ps), method="bh")]} for ps in BH_INPUTS]


PASSK_INPUTS = [(0, 1, 1), (1, 1, 1), (5, 10, 1), (5, 10, 2), (9, 10, 3), (10, 10, 10), (3, 10, 4), (97, 100, 5), (250, 300, 20), (999, 1000, 100)]


def passk_cases() -> list[dict]:
    out = []
    for c, n, k in PASSK_INPUTS:
        exact = Fraction(special.comb(c, k, exact=True), special.comb(n, k, exact=True))
        out.append({"c": c, "n": n, "k": k, "value": float(exact)})
    return out


def main() -> None:
    doc = {
        "generator": "internal/stats/testdata/reference/generate.py",
        "versions": {"python": platform.python_version(), "numpy": np.__version__, "scipy": scipy.__version__},
        "barnardShgoPoints": BARNARD_SHGO_POINTS,
        "proportion": proportion_cases(),
        "fisher": fisher_cases(),
        "barnard": barnard_cases(),
        "newcombe": newcombe_cases(),
        "bh": bh_cases(),
        "passK": passk_cases(),
    }
    path = Path(__file__).resolve().parent.parent / "scipy_reference.json"
    path.write_text(json.dumps(doc, indent=1, allow_nan=False) + "\n")
    print(f"wrote {path.name}")


if __name__ == "__main__":
    main()
