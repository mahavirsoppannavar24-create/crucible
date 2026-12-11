package claims

import (
	"context"
	"errors"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/trace"
)

// CEL extracts claims with a CEL expression in celx.ContextClaims. The
// expression sees:
//
//	output       {raw: string, json: dyn}   the session output; json is null when it is not JSON
//	session      the session (same shape as in session-scope assertions)
//	vars         scenario vars after templating
//	environment  environment vars
//
// and must yield a claim map ({outcome, summary?, final?, effects?, data?})
// or a list of them, or null for no claims. Branches of a conditional that
// yield different shapes must be wrapped in dyn(), as CEL type-checks both:
//
//	output.json.ok ? dyn({"outcome": "success"}) : null
type CEL struct {
	prg *celx.Program
}

var _ core.Extractor = (*CEL)(nil)

// NewCEL compiles expr. A compile error is KindInvalidSpec at spec.claims.expr.
func NewCEL(expr string) (*CEL, error) {
	if expr == "" {
		return nil, errs.New(errs.KindInvalidSpec, "claims.cel", "claims source cel requires expr").WithSubject("spec.claims.expr")
	}
	prg, err := celx.Compile(celx.ContextClaims, expr)
	if err != nil {
		var e *errs.Error
		if errors.As(err, &e) {
			return nil, e.WithSubject("spec.claims.expr")
		}
		return nil, err
	}
	return &CEL{prg: prg}, nil
}

// Extract implements core.Extractor.
func (c *CEL) Extract(ctx context.Context, trial *core.TrialEnv, outcome *model.SessionOutcome) ([]model.Claim, error) {
	const op = "claims.cel"
	if err := checkOutcome(op, outcome); err != nil {
		return nil, err
	}
	act := map[string]any{
		"output":      outputValue(outcome),
		"session":     trace.SessionValue(sessionOf(outcome), finalClaim(outcome)),
		"vars":        namespace(trial, "vars"),
		"environment": namespace(trial, "environment"),
	}
	v, err := c.prg.EvalNative(ctx, act)
	if err != nil {
		if ctx.Err() != nil {
			return nil, errs.Wrap(errs.KindCancelled, op, ctx.Err(), "claim extraction interrupted")
		}
		return nil, errs.Wrap(errs.KindInvalidSpec, op, err, "evaluating spec.claims.expr for session "+outcome.Session)
	}
	out, err := decodeClaims(v, outcome.Session, "cel")
	if err != nil {
		return nil, (&errs.Error{Kind: errs.KindInvalidSpec, Op: op, Subject: "spec.claims.expr",
			Msg: "expression result for session " + outcome.Session + " is not a valid claim", Err: err})
	}
	return out, nil
}

func namespace(trial *core.TrialEnv, ns string) map[string]any {
	out := map[string]any{}
	if trial == nil {
		return out
	}
	for k, v := range trial.Vars[ns] {
		out[k] = v
	}
	return out
}
