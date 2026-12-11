// Package celx defines the CEL environments of the scenario language: which
// variables each kind of expression can reference, the extension libraries
// enabled, Crucible's custom functions, and the evaluation limits.
//
// Four expression contexts exist:
//
//   - ContextAssertTrial:   spec.assertions with scope trial
//   - ContextAssertSession: spec.assertions with scope session
//   - ContextRequest:       spec.faults[].match.when
//   - ContextRows:          spec.probes[].http.rows
//   - ContextClaims:        spec.claims.expr (source cel)
//
// Declarations are type-checked at compile time, so a typo in a variable
// name is a validation error, not a runtime failure. Values are produced by
// the trace package (exchange/session/claim shapes) and by the consumers.
package celx

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/ext"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Context selects an expression environment.
type Context string

const (
	ContextAssertTrial   Context = "assert-trial"
	ContextAssertSession Context = "assert-session"
	ContextRequest       Context = "request"
	ContextRows          Context = "rows"
	ContextClaims        Context = "claims"
)

// DefaultCostLimit bounds the runtime cost of one evaluation. Cost units
// approximate elementary operations; nested comprehensions over a trace of
// n exchanges cost on the order of n^2. Ten million units is roughly a
// second of CPU, far above any reasonable assertion over a trial trace.
const DefaultCostLimit uint64 = 10_000_000

// Option adjusts compilation.
type Option func(*options)

type options struct{ costLimit uint64 }

// WithCostLimit overrides DefaultCostLimit.
func WithCostLimit(n uint64) Option { return func(o *options) { o.costLimit = n } }

var (
	dyn       = cel.DynType
	listDyn   = cel.ListType(cel.DynType)
	mapDyn    = cel.MapType(cel.StringType, cel.DynType)
	mapString = cel.MapType(cel.StringType, cel.StringType)
)

// Variables returns the variable declarations of a context, in a stable
// order, for documentation and validation messages.
func Variables(c Context) []Var {
	common := []Var{
		{"vars", mapDyn, "scenario vars (templated strings)"},
		{"environment", mapString, "environment vars"},
	}
	trial := []Var{
		{"trial", mapDyn, "{run, scenario, index, seed, mode}"},
		{"trace", listDyn, "all exchanges in request order (see exchange shape)"},
		{"sessions", listDyn, "all sessions (see session shape)"},
		{"claims", listDyn, "all claims in journal order"},
		{"faults", listDyn, "applied faults: {rule, type, occurrence, mode, status, forwarded, exchange, session}"},
		{"state", mapDyn, "{before: {probe: [row]}, after: {probe: [row]}}"},
		{"delta", mapDyn, "{probe: {added, removed, changed, unchanged}}"},
		{"spans", listDyn, "ingested target spans"},
	}
	switch c {
	case ContextAssertTrial:
		return append(trial, common...)
	case ContextAssertSession:
		return append(append(trial, common...),
			Var{"session", mapDyn, "this session"},
			Var{"claim", dyn, "this session's final claim, or null"},
			Var{"requests", listDyn, "this session's exchanges"},
		)
	case ContextRequest:
		return append([]Var{
			{"request", mapDyn, "{method, path, query, headers, body, json}"},
			{"session", cel.StringType, "session key, or empty when unattributed"},
			{"upstream", cel.StringType, "upstream name"},
		}, common...)
	case ContextRows:
		return append([]Var{{"response", mapDyn, "{status, headers, body, json}"}}, common...)
	case ContextClaims:
		return append([]Var{
			{"output", mapDyn, "{raw, json}"},
			{"session", mapDyn, "this session"},
		}, common...)
	}
	return nil
}

// Var is one declared variable.
type Var struct {
	Name string
	Type *cel.Type
	Doc  string
}

var (
	envMu    sync.Mutex
	envCache = map[Context]*cel.Env{}
)

// Env returns the (cached, concurrency-safe) environment for a context.
func Env(c Context) (*cel.Env, error) {
	envMu.Lock()
	defer envMu.Unlock()
	if e, ok := envCache[c]; ok {
		return e, nil
	}
	vars := Variables(c)
	if vars == nil {
		return nil, fmt.Errorf("celx: unknown context %q", c)
	}
	opts := []cel.EnvOption{
		cel.OptionalTypes(),
		ext.Strings(),
		ext.Lists(),
		ext.Sets(),
		ext.Math(),
		ext.Encoders(),
		ext.Bindings(),
		ext.TwoVarComprehensions(),
		ext.Regex(),
		library(),
	}
	for _, v := range vars {
		opts = append(opts, cel.Variable(v.Name, v.Type))
	}
	e, err := cel.NewEnv(opts...)
	if err != nil {
		return nil, fmt.Errorf("celx: build environment %s: %w", c, err)
	}
	envCache[c] = e
	return e, nil
}

// Expected result types per context.
func expected(c Context) *cel.Type {
	switch c {
	case ContextAssertTrial, ContextAssertSession, ContextRequest:
		return cel.BoolType
	default:
		return nil // rows and claims are checked at runtime (dyn)
	}
}

// Program is a compiled expression.
type Program struct {
	Expr    string
	Context Context
	prg     cel.Program
}

// Compile parses and type-checks expr in context c. Errors are KindInvalidSpec
// and carry CEL's own line:column report relative to the expression.
func Compile(c Context, expr string, opts ...Option) (*Program, error) {
	o := options{costLimit: DefaultCostLimit}
	for _, f := range opts {
		f(&o)
	}
	env, err := Env(c)
	if err != nil {
		return nil, err
	}
	ast, iss := env.Compile(expr)
	if iss != nil && iss.Err() != nil {
		return nil, &errs.Error{Kind: errs.KindInvalidSpec, Op: "cel.compile", Msg: strings.TrimSpace(iss.Err().Error())}
	}
	if want := expected(c); want != nil && !ast.OutputType().IsExactType(want) && !ast.OutputType().IsExactType(cel.DynType) {
		return nil, errs.Newf(errs.KindInvalidSpec, "cel.compile", "expression must evaluate to %s, found %s", want, ast.OutputType())
	}
	prg, err := env.Program(ast,
		cel.CostLimit(o.costLimit),
		cel.InterruptCheckFrequency(100),
		cel.EvalOptions(cel.OptOptimize),
	)
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, "cel.program", err, "cannot plan expression")
	}
	return &Program{Expr: expr, Context: c, prg: prg}, nil
}

// Eval evaluates the program. Every declared variable of the context must be
// present in vars (missing variables are a programming error, reported as
// KindInternal).
func (p *Program) Eval(ctx context.Context, vars map[string]any) (ref.Val, error) {
	for _, v := range Variables(p.Context) {
		if _, ok := vars[v.Name]; !ok {
			return nil, errs.Newf(errs.KindInternal, "cel.eval", "variable %q not bound for context %s", v.Name, p.Context)
		}
	}
	out, _, err := p.prg.ContextEval(ctx, vars)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// EvalBool evaluates a boolean program.
func (p *Program) EvalBool(ctx context.Context, vars map[string]any) (bool, error) {
	v, err := p.Eval(ctx, vars)
	if err != nil {
		return false, err
	}
	b, ok := v.(types.Bool)
	if !ok {
		return false, fmt.Errorf("expression evaluated to %s, not bool", v.Type())
	}
	return bool(b), nil
}

// EvalNative evaluates and converts the result to Go values (maps, lists,
// int64, float64, string, bool, nil).
func (p *Program) EvalNative(ctx context.Context, vars map[string]any) (any, error) {
	v, err := p.Eval(ctx, vars)
	if err != nil {
		return nil, err
	}
	return ToNative(v)
}

// ToNative converts a CEL value to plain Go values via its JSON form.
func ToNative(v ref.Val) (any, error) {
	if v == nil || v == types.NullValue {
		return nil, nil
	}
	s, err := ext.JSONEncode(v)
	if err != nil {
		return nil, fmt.Errorf("celx: convert %s: %w", v.Type(), err)
	}
	return decodeJSON(s)
}

// PathMatch exposes the glob semantics used by the CEL glob() function.
func PathMatch(pattern, path string) (bool, error) {
	m, err := compiledPattern(pattern)
	if err != nil {
		return false, err
	}
	return m(path), nil
}

var patternCache sync.Map // string -> spec.PathMatcher

func compiledPattern(p string) (spec.PathMatcher, error) {
	if m, ok := patternCache.Load(p); ok {
		return m.(spec.PathMatcher), nil
	}
	m, err := spec.CompilePathPattern(p)
	if err != nil {
		return nil, err
	}
	patternCache.Store(p, m)
	return m, nil
}
