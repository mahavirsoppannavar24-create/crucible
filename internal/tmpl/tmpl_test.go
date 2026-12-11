package tmpl_test

import (
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/tmpl"
)

func vars() tmpl.Vars {
	return tmpl.Vars{
		"trial":       {"index": "3", "uid": "a1b2c3d4e5f6"},
		"environment": {"region": "local"},
	}
}

func TestExpand(t *testing.T) {
	got, err := tmpl.Expand("cal-${trial.uid}-${trial.index} $${literal} ${env:TOKEN}", vars())
	if err != nil {
		t.Fatal(err)
	}
	if got != "cal-a1b2c3d4e5f6-3 ${literal} ${env:TOKEN}" {
		t.Errorf("got %q", got)
	}
	for _, bad := range []string{"${nope.x}", "${trial.nope}", "${trial}"} {
		if _, err := tmpl.Expand(bad, vars()); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	_, err = tmpl.Expand("${trial.nope}", vars())
	if err == nil || !strings.Contains(err.Error(), "index, uid") {
		t.Errorf("error does not list available names: %v", err)
	}
}

func TestScenarioVarsAndAny(t *testing.T) {
	v, err := tmpl.ResolveScenarioVars(vars(), map[string]string{"calendar": "team-${trial.uid}"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := tmpl.ExpandAny(map[string]any{"request": "book on ${vars.calendar}", "n": 3, "list": []any{"${environment.region}"}}, v)
	if err != nil {
		t.Fatal(err)
	}
	m := out.(map[string]any)
	if m["request"] != "book on team-a1b2c3d4e5f6" || m["n"] != 3 || m["list"].([]any)[0] != "local" {
		t.Errorf("out = %v", m)
	}
	if _, err := tmpl.ResolveScenarioVars(vars(), map[string]string{"a": "${vars.b}", "b": "x"}); err == nil {
		t.Error("vars referencing vars accepted")
	}
}
