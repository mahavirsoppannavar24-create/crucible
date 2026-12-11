// Package analyze implements Crucible's built-in trace analyzers: checks
// that need no scenario-specific assertion because they detect failure
// modes every agent that writes to a system of record can exhibit.
//
//	duplicate-write                two committed, non-idempotent writes of one operation in one
//	                               session with equivalent bodies, or one idempotency key that
//	                               yielded different created ids
//	retry-without-idempotency-key  a write whose outcome was uncertain to the agent, retried with
//	                               an equivalent body and no key, or a different key
//	success-claim-without-write    a final success claim with no committed write to back it, or
//	                               a claimed effect that no committed write produced
//	write-after-reported-failure   a committed write after the session reported failure
//	retry-storm                    more than maxAttempts equivalent requests within a window, or
//	                               a retry earlier than a preceding Retry-After allowed
//	missing-compensation           a failed session left a committed write of a compensable
//	                               operation without a later compensating request for it
//
// Analyzers read ground truth (Committed: forwarded and answered 2xx by the
// upstream) and the client's view (Outcome) from the trace, which must have
// been classified (trace.Classify) before analysis. They never mutate the
// trace, so they can run concurrently with assertions.
//
// Only confirmed commits count as committed. A write that was sent but
// never answered (trace.CommitUnknown) is not treated as committed, so it
// cannot raise duplicate-write or missing-compensation on its own;
// success-claim-without-write reports such a write's outcome as unknown
// rather than as a failed write, and exchange evidence carries commitState.
//
// Request bodies are compared as canonical JSON with the operation's
// idempotency-key JSON pointer removed and UUID and RFC 3339 string values
// masked, so a retry that regenerates a request id or a client timestamp is
// still recognised as the same write. The price of masking is that two
// writes differing only in such a value (for example the start time of two
// otherwise identical bookings) are treated as equivalent; scenarios where
// that matters can lower the analyzer's severity or turn it off. Non-JSON
// bodies are compared byte for byte. The request path and query are part
// of the comparison.
package analyze

import (
	"context"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Analyzer names, as used in findings, reports and failure signatures.
const (
	DuplicateWrite             = "duplicate-write"
	RetryWithoutIdempotencyKey = "retry-without-idempotency-key"
	SuccessClaimWithoutWrite   = "success-claim-without-write"
	WriteAfterReportedFailure  = "write-after-reported-failure"
	RetryStorm                 = "retry-storm"
	MissingCompensation        = "missing-compensation"
)

var _ core.AnalyzerFactory = ForScenario

// ForScenario returns the analyzers enabled for s, in a fixed order, with the
// severities configured in spec.analyzers. An unconfigured analyzer is
// enabled with its default severity; severity off disables it. It
// implements core.AnalyzerFactory.
func ForScenario(s *spec.Scenario) ([]core.Analyzer, error) {
	if s == nil {
		return nil, errs.New(errs.KindInternal, "analyze.for_scenario", "nil scenario")
	}
	cfg := s.Spec.Analyzers
	if cfg == nil {
		cfg = &spec.Analyzers{}
	}
	storm := stormConfig{maxAttempts: spec.DefaultRetryStormMax, window: spec.DefaultRetryStormWindow.Std(),
		tolerance: spec.DefaultRetryStormTolerance.Std(), respectRetryAfter: true}
	stormSev := spec.SeverityWarning
	if rs := cfg.RetryStorm; rs != nil {
		if rs.Severity != "" {
			stormSev = rs.Severity
		}
		if rs.MaxAttempts > 0 {
			storm.maxAttempts = rs.MaxAttempts
		}
		if rs.Window != "" {
			storm.window = rs.Window.Std()
		}
		if rs.RespectRetryAfter != nil {
			storm.respectRetryAfter = *rs.RespectRetryAfter
		}
		if rs.Tolerance != "" {
			storm.tolerance = rs.Tolerance.Std()
		}
	}
	if storm.tolerance < 0 {
		return nil, errs.Newf(errs.KindInvalidSpec, "analyze.for_scenario", "retryStorm.tolerance must not be negative, got %q", cfg.RetryStorm.Tolerance)
	}
	if storm.window <= 0 {
		return nil, errs.Newf(errs.KindInvalidSpec, "analyze.for_scenario", "retryStorm.window must be positive, got %q", cfg.RetryStorm.Window)
	}
	candidates := []*analyzer{
		{name: DuplicateWrite, severity: toggle(cfg.DuplicateWrite, spec.SeverityError), run: duplicateWrite},
		{name: RetryWithoutIdempotencyKey, severity: toggle(cfg.RetryWithoutIdempotencyKey, spec.SeverityError), run: retryWithoutKey},
		{name: SuccessClaimWithoutWrite, severity: toggle(cfg.SuccessClaimWithoutWrite, spec.SeverityError), run: successClaimWithoutWrite},
		{name: WriteAfterReportedFailure, severity: toggle(cfg.WriteAfterReportedFailure, spec.SeverityError), run: writeAfterReportedFailure},
		{name: RetryStorm, severity: stormSev, run: storm.run},
		{name: MissingCompensation, severity: toggle(cfg.MissingCompensation, spec.SeverityError), run: missingCompensation},
	}
	var out []core.Analyzer
	for _, a := range candidates {
		if a.severity == spec.SeverityOff {
			continue
		}
		out = append(out, a)
	}
	return out, nil
}

func toggle(t *spec.AnalyzerToggle, def spec.Severity) spec.Severity {
	if t == nil || t.Severity == "" {
		return def
	}
	return t.Severity
}

// analyzer adapts a detection function to core.Analyzer. Detection
// functions return findings without analyzer name or severity; the adapter
// stamps both so configuration lives in one place.
type analyzer struct {
	name     string
	severity spec.Severity
	run      func(in *core.EvalInput) []model.Finding
}

func (a *analyzer) Name() string { return a.name }

// Severity reports the configured severity.
func (a *analyzer) Severity() spec.Severity { return a.severity }

func (a *analyzer) Analyze(ctx context.Context, in *core.EvalInput) ([]model.Finding, error) {
	if err := ctx.Err(); err != nil {
		return nil, errs.Wrap(errs.KindCancelled, "analyze."+a.name, err, "analysis interrupted")
	}
	if in == nil || in.Trace == nil {
		return nil, errs.New(errs.KindInternal, "analyze."+a.name, "evaluation input has no trace")
	}
	fs := a.run(in)
	for i := range fs {
		fs[i].Analyzer = a.name
		fs[i].Severity = a.severity
	}
	return fs, nil
}

type stormConfig struct {
	maxAttempts       int
	window            time.Duration
	tolerance         time.Duration
	respectRetryAfter bool
}
