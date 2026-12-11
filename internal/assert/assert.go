// Package assert evaluates a scenario's CEL assertions against the trace of
// one trial.
//
// Assertions are compiled once per run (New) and evaluated once per trial
// (trial scope) or once per session (session scope, optionally restricted
// to one session name). The activation binds exactly the variables that
// celx.Variables declares for the assertion's context; the value shapes are
// the ones internal/trace documents.
//
// An assertion that cannot be evaluated (runtime error, cost limit) fails
// with Error set: a check that could not run has not passed. For every
// failed assertion the values of the expression's top-level operands are
// recorded (capped at MaxValueBytes each) so explanations can show what the
// expression saw.
//
// Span times are rendered relative to the trial start (startMs, endMs), like
// exchange times, so expressions can relate spans to exchanges; they come
// from the target's clock, so a target on another host is subject to clock
// skew. The absolute times are available as startUnixMs and endUnixMs.
package assert

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

var _ core.EvaluatorFactory = New

// Evaluator holds the compiled assertions of one scenario. It is immutable
// after construction and safe for concurrent use by parallel trials.
type Evaluator struct {
	scenario string
	items    []compiled
}

type compiled struct {
	spec     spec.Assertion
	prg      *celx.Program
	operands []operand
}

// New compiles every assertion of s. It implements core.EvaluatorFactory.
func New(s *spec.Scenario) (core.Evaluator, error) {
	ev, err := NewWithCostLimit(s, celx.DefaultCostLimit)
	if err != nil {
		return nil, err
	}
	return ev, nil
}

// NewWithCostLimit is New with an explicit per-evaluation CEL cost limit.
func NewWithCostLimit(s *spec.Scenario, costLimit uint64) (*Evaluator, error) {
	if s == nil {
		return nil, errs.New(errs.KindInternal, "assert.new", "nil scenario")
	}
	ev := &Evaluator{scenario: s.Metadata.Name}
	for i, a := range s.Spec.Assertions {
		if a.Severity == spec.SeverityOff {
			continue
		}
		ctxt := contextOf(a.Scope)
		prg, err := celx.Compile(ctxt, a.Expr, celx.WithCostLimit(costLimit))
		if err != nil {
			e := &errs.Error{Kind: errs.KindInvalidSpec, Op: "assert.compile", Subject: fmt.Sprintf("assertion %q", a.Name),
				Msg: fmt.Sprintf("spec.assertions[%d].expr", i), Err: err}
			return nil, e.WithHint("run `crucible validate` for the position of the error")
		}
		ev.items = append(ev.items, compiled{spec: a, prg: prg, operands: compileOperands(ctxt, a.Expr, costLimit)})
	}
	return ev, nil
}

func contextOf(scope spec.AssertionScope) celx.Context {
	if scope == spec.AssertSession {
		return celx.ContextAssertSession
	}
	return celx.ContextAssertTrial
}

// Evaluate runs every enabled assertion. Results are ordered by declaration,
// and session-scoped assertions produce one result per session in session
// declaration order. The error is reserved for failures of Crucible itself
// (a missing variable binding, an unusable trace) and for cancellation.
func (ev *Evaluator) Evaluate(ctx context.Context, in *core.EvalInput) ([]model.AssertionResult, error) {
	if in == nil || in.Trace == nil {
		return nil, errs.New(errs.KindInternal, "assert.evaluate", "evaluation input has no trace")
	}
	if len(ev.items) == 0 {
		return nil, nil
	}
	base, err := trialActivation(in)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, "assert.evaluate", err, "build activation")
	}
	tv := templateVars(in)
	var out []model.AssertionResult
	for i := range ev.items {
		it := &ev.items[i]
		if it.spec.Scope != spec.AssertSession {
			r, err := ev.evalOne(ctx, it, base, tv, "")
			if err != nil {
				return nil, err
			}
			out = append(out, r)
			continue
		}
		for _, key := range sessionOrder(in) {
			if it.spec.Session != "" && sessionName(in.Trace, key) != it.spec.Session {
				continue
			}
			act := sessionActivation(base, in.Trace, key)
			r, err := ev.evalOne(ctx, it, act, withSession(tv, in, key), key)
			if err != nil {
				return nil, err
			}
			out = append(out, r)
		}
	}
	return out, nil
}

func (ev *Evaluator) evalOne(ctx context.Context, it *compiled, act map[string]any, tv tmpl.Vars, session string) (model.AssertionResult, error) {
	r := model.AssertionResult{
		Name:     it.spec.Name,
		Scope:    string(it.spec.Scope),
		Session:  session,
		Severity: it.spec.Severity,
	}
	ok, err := it.prg.EvalBool(ctx, act)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return r, errs.Wrap(errs.KindCancelled, "assert.evaluate", ctxErr, "evaluation interrupted")
	}
	if err != nil {
		var internal *errs.Error
		if errors.As(err, &internal) && internal.Kind == errs.KindInternal {
			return r, err
		}
		r.Passed = false
		r.Error = err.Error()
	} else {
		r.Passed = ok
	}
	if r.Passed {
		return r, nil
	}
	r.Message = ev.message(it, tv, r.Error)
	r.Values = values(ctx, it.operands, act)
	return r, nil
}

// message renders the failure message. A template that cannot be expanded
// (which `crucible validate` reports beforehand) degrades to the raw text
// plus the template error rather than hiding the failure.
func (ev *Evaluator) message(it *compiled, tv tmpl.Vars, evalErr string) string {
	var msg string
	if it.spec.Message != "" {
		m, err := tmpl.Expand(it.spec.Message, tv)
		if err != nil {
			m = it.spec.Message + " (message template error: " + err.Error() + ")"
		}
		msg = m
	} else {
		msg = "expected: " + it.spec.Expr
	}
	if evalErr != "" {
		msg += " (evaluation error: " + evalErr + ")"
	}
	return msg
}

// templateVars builds the namespaces available to assertion messages:
// vars, environment and trial (index, key, seed, uid).
func templateVars(in *core.EvalInput) tmpl.Vars {
	v := tmpl.Vars{"vars": map[string]string{}, "environment": map[string]string{}, "trial": map[string]string{}}
	for k, x := range in.Vars {
		v.Set("vars", k, x)
	}
	for k, x := range in.EnvVars {
		v.Set("environment", k, x)
	}
	scenario := ""
	if in.Scenario != nil {
		scenario = in.Scenario.Metadata.Name
	}
	v.Set("trial", "index", strconv.Itoa(in.Index))
	v.Set("trial", "key", ids.TrialKey{Run: in.Run, Scenario: scenario, Index: in.Index}.String())
	v.Set("trial", "seed", in.Seed.String())
	v.Set("trial", "uid", seed.UID(in.Seed))
	return v
}

// withSession adds the session namespace for session-scoped messages.
func withSession(tv tmpl.Vars, in *core.EvalInput, key string) tmpl.Vars {
	c := tv.Clone()
	name, replica := splitKey(key)
	if s, ok := in.Trace.Sessions[key]; ok && s.Name != "" {
		name, replica = s.Name, s.Replica
	}
	c.Set("session", "key", key)
	c.Set("session", "name", name)
	c.Set("session", "replica", strconv.Itoa(replica))
	return c
}
