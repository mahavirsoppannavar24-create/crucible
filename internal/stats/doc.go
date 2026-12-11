// Package stats implements the statistics Crucible applies to trial
// outcomes: binomial confidence intervals (Wilson score, Clopper-Pearson),
// exact tests on 2x2 tables (Fisher, Barnard's unconditional test), the
// Newcombe hybrid score interval for a difference of proportions,
// Benjamini-Hochberg false-discovery control, the truncated sequential
// probability ratio test used to stop scenarios early, the unbiased pass^k
// estimator, flake classification, failure-signature grouping and fault
// attribution.
//
// Everything here is pure and deterministic: no randomness, no clocks, no
// I/O. Identical inputs produce identical outputs, which is what lets
// parallel, distributed and replayed runs agree on a scenario's verdict.
// Reference values for every statistic are generated with SciPy by the
// test-only uv project in testdata/reference and committed as fixtures; the
// Go tests compare against them and never run Python.
//
// Floating-point results are reproducible on a given platform. Across
// architectures the last bits can differ (the compiler may fuse multiply-add
// on some targets), so consumers that need byte-stable output, such as
// reports, round to a fixed number of significant digits.
package stats

import (
	"fmt"

	"github.com/crucible-verify/crucible/internal/errs"
)

// domainErr reports an argument outside a function's mathematical domain.
// Arguments come from scenario files and command-line flags (confidence,
// alpha) or from trial counts, so the kind is usage: the caller supplied a
// value the computation cannot accept.
func domainErr(op, format string, args ...any) error {
	return &errs.Error{Kind: errs.KindUsage, Op: "stats." + op, Msg: fmt.Sprintf(format, args...)}
}

func checkCounts(op string, x, n int) error {
	if n < 1 {
		return domainErr(op, "trial count must be at least 1, got %d", n)
	}
	if x < 0 || x > n {
		return domainErr(op, "successes must be in [0, %d], got %d", n, x)
	}
	return nil
}

func checkConfidence(op string, conf float64) error {
	if !(conf > 0 && conf < 1) {
		return domainErr(op, "confidence must be in (0, 1), got %v", conf)
	}
	return nil
}
