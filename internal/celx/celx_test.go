package celx_test

import (
	"context"
	"testing"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/errs"
)

func trialVars() map[string]any {
	return map[string]any{
		"trial": map[string]any{"run": "r", "scenario": "s", "index": int64(0)},
		"trace": []any{
			map[string]any{"method": "POST", "path": "/v1/calendars/team/events", "committed": true, "operation": "create-event"},
			map[string]any{"method": "POST", "path": "/v1/calendars/team/events", "committed": true, "operation": "create-event"},
			map[string]any{"method": "GET", "path": "/v1/calendars/team/events", "committed": true, "operation": ""},
		},
		"sessions":    []any{},
		"claims":      []any{},
		"faults":      []any{},
		"state":       map[string]any{"before": map[string]any{}, "after": map[string]any{}},
		"delta":       map[string]any{"events": map[string]any{"added": []any{map[string]any{"id": "e1"}}}},
		"spans":       []any{},
		"vars":        map[string]any{"calendar": "team"},
		"environment": map[string]string{},
	}
}

func TestAssertionEvaluates(t *testing.T) {
	p, err := celx.Compile(celx.ContextAssertTrial,
		`trace.filter(x, x.committed && x.operation == "create-event" && x.path.glob("/v1/calendars/*/events")).size() == 2 && size(delta.events.added) == 1`)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := p.EvalBool(context.Background(), trialVars())
	if err != nil || !ok {
		t.Fatalf("eval = %v, %v", ok, err)
	}
}

func TestCompileErrors(t *testing.T) {
	cases := map[string]string{
		"undeclared variable": `traces.size() > 0`,
		"non-boolean result":  `size(trace)`,
		"syntax":              `trace.size( >`,
	}
	for name, expr := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := celx.Compile(celx.ContextAssertTrial, expr)
			if err == nil || errs.KindOf(err) != errs.KindInvalidSpec {
				t.Fatalf("err = %v", err)
			}
		})
	}
	// Session-only variables are not visible in trial assertions.
	if _, err := celx.Compile(celx.ContextAssertTrial, `claim == null`); err == nil {
		t.Error("claim visible in trial context")
	}
	if _, err := celx.Compile(celx.ContextAssertSession, `claim == null || claim.outcome == "success"`); err != nil {
		t.Errorf("session context: %v", err)
	}
}

func TestMissingBindingIsInternalError(t *testing.T) {
	p, err := celx.Compile(celx.ContextRequest, `request.method == "POST"`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.EvalBool(context.Background(), map[string]any{"request": map[string]any{"method": "POST"}})
	if errs.KindOf(err) != errs.KindInternal {
		t.Fatalf("err = %v", err)
	}
}

func TestRowsAndParseJSON(t *testing.T) {
	p, err := celx.Compile(celx.ContextRows, `parseJSON(response.body).items.map(i, {"id": i.id, "n": i.n})`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.EvalNative(context.Background(), map[string]any{
		"response":    map[string]any{"body": `{"items":[{"id":"a","n":1},{"id":"b","n":2.5}]}`},
		"vars":        map[string]any{},
		"environment": map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, ok := out.([]any)
	if !ok || len(rows) != 2 {
		t.Fatalf("rows = %#v", out)
	}
	if r := rows[0].(map[string]any); r["id"] != "a" || r["n"] != int64(1) {
		t.Errorf("row 0 = %#v", r)
	}
}

func TestCostLimit(t *testing.T) {
	p, err := celx.Compile(celx.ContextAssertTrial,
		`trace.all(a, trace.all(b, trace.all(c, trace.all(d, a.method != "" && b.method != "" && c.method != "" && d.method != ""))))`, celx.WithCostLimit(100_000))
	if err != nil {
		t.Fatal(err)
	}
	vars := trialVars()
	big := make([]any, 400)
	for i := range big {
		big[i] = map[string]any{"method": "GET"}
	}
	vars["trace"] = big
	if _, err := p.EvalBool(context.Background(), vars); err == nil {
		t.Fatal("runaway expression was not stopped by the cost limit")
	}
}
