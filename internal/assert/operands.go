package assert

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"unicode/utf8"

	"cel.dev/cel-go/cel"
	celast "cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/parser"

	"github.com/crucible-verify/crucible/internal/celx"
)

// MaxValueBytes caps the rendered size of each recorded operand value. A
// failed assertion over a large trace would otherwise copy the whole trace
// into every trial result.
const MaxValueBytes = 1024

// operand is one sub-expression whose value is recorded when its assertion
// fails, so `explain` can show why `size(delta.events.added) == 1` was false
// (the left side was 2) without re-running anything.
type operand struct {
	text string
	prg  cel.Program
}

// Binary operators whose operands are reported. Logical operators are
// flattened (a && b && c reports a, b and c), because the parser nests
// chains and the nesting carries no meaning for the reader.
var comparisonOps = map[string]bool{
	"_==_": true, "_!=_": true, "_<_": true, "_<=_": true, "_>_": true, "_>=_": true, "@in": true,
}

var logicalOps = map[string]bool{"_&&_": true, "_||_": true}

// compileOperands extracts the top-level operands of expr and compiles each
// in the same environment as the assertion. Operands that are literals carry
// no information beyond the expression text and are skipped. Failure to
// compile an operand only loses explanation detail, never the assertion,
// so such operands are dropped silently.
func compileOperands(ctxt celx.Context, expr string, costLimit uint64) []operand {
	env, err := trackingEnv(ctxt)
	if err != nil {
		return nil
	}
	parsed, iss := env.Parse(expr)
	if iss != nil && iss.Err() != nil {
		return nil
	}
	native := parsed.NativeRep()
	info := native.SourceInfo()

	var exprs []celast.Expr
	var visit func(e celast.Expr, depth int)
	add := func(e celast.Expr) {
		exprs = append(exprs, e)
		// The receiver of a size() or method call is usually the
		// interesting value: for trace.filter(...).size() == 2 it is the
		// filtered list itself.
		if r := receiver(e, info); r != nil {
			exprs = append(exprs, r)
		}
	}
	visit = func(e celast.Expr, depth int) {
		if e.Kind() == celast.CallKind {
			call := e.AsCall()
			fn := call.FunctionName()
			switch {
			case logicalOps[fn]:
				for _, a := range call.Args() {
					if a.Kind() == celast.CallKind && a.AsCall().FunctionName() == fn {
						visit(a, depth)
						continue
					}
					add(a)
					// One level down: the sides of a comparison inside
					// a conjunction are what a reader asks about first.
					if a.Kind() == celast.CallKind && comparisonOps[a.AsCall().FunctionName()] {
						for _, b := range a.AsCall().Args() {
							add(b)
						}
					}
				}
				return
			case fn == "!_" && depth == 0:
				visit(call.Args()[0], depth+1)
				return
			case comparisonOps[fn]:
				for _, a := range call.Args() {
					add(a)
				}
				return
			}
		}
		if depth == 0 {
			// A root that is itself a method call or comprehension
			// (trace.all(...), x.startsWith(y)): report its receiver.
			if r := receiver(e, info); r != nil {
				exprs = append(exprs, r)
			}
		} else {
			add(e)
		}
	}
	visit(native.Expr(), 0)

	seen := map[string]bool{}
	var out []operand
	for _, e := range exprs {
		if e == nil || e.Kind() == celast.LiteralKind {
			continue
		}
		text, err := parser.Unparse(e, info)
		if err != nil || seen[text] {
			continue
		}
		seen[text] = true
		checked, iss := env.Compile(text)
		if iss != nil && iss.Err() != nil {
			continue
		}
		prg, err := env.Program(checked, cel.CostLimit(costLimit), cel.InterruptCheckFrequency(100))
		if err != nil {
			continue
		}
		out = append(out, operand{text: text, prg: prg})
	}
	return out
}

var (
	trackingMu   sync.Mutex
	trackingEnvs = map[celx.Context]*cel.Env{}
)

// trackingEnv extends the context's environment with macro-call tracking,
// which the unparser needs to render sub-expressions containing macros
// (filter, all, exists, map) back to source text. Declarations are
// unchanged, so operands type-check exactly as the assertion did.
func trackingEnv(c celx.Context) (*cel.Env, error) {
	trackingMu.Lock()
	defer trackingMu.Unlock()
	if e, ok := trackingEnvs[c]; ok {
		return e, nil
	}
	base, err := celx.Env(c)
	if err != nil {
		return nil, err
	}
	e, err := base.Extend(cel.EnableMacroCallTracking())
	if err != nil {
		return nil, err
	}
	trackingEnvs[c] = e
	return e, nil
}

// receiver returns the receiver of a member call, the argument of a global
// size(x), or the range of a macro comprehension (x in x.all(...)); nil
// otherwise.
func receiver(e celast.Expr, info *celast.SourceInfo) celast.Expr {
	switch e.Kind() {
	case celast.CallKind:
		call := e.AsCall()
		if call.IsMemberFunction() {
			return call.Target()
		}
		if call.FunctionName() == "size" && len(call.Args()) == 1 {
			return call.Args()[0]
		}
	case celast.ComprehensionKind:
		if m, ok := info.GetMacroCall(e.ID()); ok && m.Kind() == celast.CallKind && m.AsCall().IsMemberFunction() {
			return m.AsCall().Target()
		}
		return e.AsComprehension().IterRange()
	}
	return nil
}

// values evaluates the operands against an activation. Evaluation errors are
// recorded in place of the value: an operand that fails is itself the
// explanation.
func values(ctx context.Context, ops []operand, act map[string]any) map[string]any {
	if len(ops) == 0 {
		return nil
	}
	out := make(map[string]any, len(ops))
	for _, op := range ops {
		v, _, err := op.prg.ContextEval(ctx, act)
		if err != nil {
			out[op.text] = capValue("error: " + err.Error())
			continue
		}
		nv, err := celx.ToNative(v)
		if err != nil {
			out[op.text] = capValue(fmt.Sprintf("unrenderable %s value", v.Type()))
			continue
		}
		out[op.text] = capValue(nv)
	}
	return out
}

// capValue keeps v when its JSON rendering fits MaxValueBytes, otherwise
// replaces it with a truncated rendering that says how large it was.
func capValue(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	if len(b) <= MaxValueBytes {
		return v
	}
	suffix := fmt.Sprintf("... (truncated, %d bytes)", len(b))
	cut := MaxValueBytes - len(suffix)
	for cut > 0 && !utf8.RuneStart(b[cut]) {
		cut--
	}
	return string(b[:cut]) + suffix
}
