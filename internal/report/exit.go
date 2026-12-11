package report

import "github.com/crucible-verify/crucible/internal/errs"

// ExitCode maps a report and an optional comparison to the process exit
// code, applying the CLI precedence 4 > 6 > 1 > 5 > 0:
//
//   - a scenario with verdict error (no valid trial: the target or a probe
//     could not be driven at all) is an infrastructure failure, 4;
//   - a diverged replay, 6;
//   - a failed scenario or a regression in cmp, 1;
//   - an inconclusive scenario, 5, or 0 when allowInconclusive;
//   - otherwise 0.
//
// Usage, guard and run-level infrastructure errors (codes 2, 3, 4 without a
// report) are decided by the CLI, which combines them with this code using
// the same precedence. Either argument may be nil (compare has no run
// report; a run may have no baseline).
func ExitCode(r *Report, cmp *Comparison, allowInconclusive bool) int {
	var infra, diverged, failed, inconclusive bool
	if r != nil {
		for i := range r.Scenarios {
			switch r.Scenarios[i].Verdict {
			case VerdictError:
				infra = true
			case VerdictDiverged:
				diverged = true
			case VerdictFail:
				failed = true
			case VerdictInconclusive:
				inconclusive = true
			}
		}
	}
	if cmp != nil && cmp.Regressions > 0 {
		failed = true
	}
	switch {
	case infra:
		return errs.ExitInfrastructure
	case diverged:
		return errs.ExitDiverged
	case failed:
		return errs.ExitVerificationFailed
	case inconclusive && !allowInconclusive:
		return errs.ExitInconclusive
	}
	return errs.ExitOK
}
