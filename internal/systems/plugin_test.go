package systems

import (
	"context"
	"testing"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/plugin"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

func TestPluginProbe(t *testing.T) {
	f := open(t, spec.EnvironmentSpec{}, nil)
	host := &fakePlugins{reply: func(method string, params map[string]any) (any, error) {
		return map[string]any{"rows": []any{
			map[string]any{"id": 1, "price": 2.0, "name": "a"},
			map[string]any{"id": 2, "tags": []any{"x"}},
		}}, nil
	}}
	f.trial.Plugins = host
	snap, err := f.snapshot(spec.Probe{Name: "crm", Key: []string{"id"}, Plugin: &spec.PluginCall{Plugin: "crm", Config: map[string]any{"table": "t-${trial.uid}", "limit": 5}}}, state.After)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Rows) != 2 || snap.Rows[0]["id"] != int64(1) || snap.Rows[0]["price"] != int64(2) {
		t.Fatalf("rows = %+v", snap.Rows)
	}
	c := host.calls[0]
	if c.Plugin != "crm" || c.Method != plugin.MethodProbeSnapshot || c.Params["probe"] != "crm" || c.Params["phase"] != "after" {
		t.Fatalf("call = %+v", c)
	}
	cfg := c.Params["config"].(map[string]any)
	if cfg["table"] != "t-u123" || cfg["limit"] != float64(5) {
		t.Fatalf("config = %v", cfg)
	}
	if tr := c.Params["trial"].(map[string]any); tr["run"] != "20261210T161900Z-7f3a9c21" || tr["scenario"] != "booking" {
		t.Fatalf("trial = %v", tr)
	}
	js := f.events(journal.KindSnapshot)[0].Snapshot
	if js.RowCount != 2 || len(f.blobRows(js)) != 2 {
		t.Fatalf("journal = %+v", js)
	}
}

func TestPluginProbeFailures(t *testing.T) {
	f := open(t, spec.EnvironmentSpec{}, nil)
	p := spec.Probe{Name: "crm", Plugin: &spec.PluginCall{Plugin: "crm"}}

	_, err := f.snapshot(p, state.Before)
	wantKind(t, err, errs.KindConfig) // no plugin host

	f.trial.Plugins = &fakePlugins{reply: func(string, map[string]any) (any, error) {
		return nil, errs.New(errs.KindProbe, "plugin.call", "crm is down")
	}}
	_, err = f.snapshot(p, state.Before)
	wantKind(t, err, errs.KindProbe)
	mustContain(t, err.Error(), "crm is down")

	f.trial.Plugins = &fakePlugins{reply: func(string, map[string]any) (any, error) { return map[string]any{}, nil }}
	_, err = f.snapshot(p, state.Before)
	wantKind(t, err, errs.KindProbe)
	mustContain(t, err.Error(), "without a rows member")

	var failed int
	for _, e := range f.events(journal.KindSnapshot) {
		if e.Snapshot.Error != "" {
			failed++
		}
	}
	if failed != 3 {
		t.Fatalf("journaled failures = %d", failed)
	}
}

func TestPluginStep(t *testing.T) {
	f := open(t, spec.EnvironmentSpec{}, nil)
	host := &fakePlugins{reply: func(string, map[string]any) (any, error) { return map[string]any{}, nil }}
	f.trial.Plugins = host
	err := f.step("teardown", spec.Step{Name: "reset", Plugin: &spec.PluginCall{Plugin: "crm", Config: map[string]any{"who": "${trial.uid}"}}})
	if err != nil {
		t.Fatal(err)
	}
	c := host.calls[0]
	if c.Method != plugin.MethodStepRun || c.Params["phase"] != "teardown" || c.Params["step"] != "reset" || c.Params["config"].(map[string]any)["who"] != "u123" {
		t.Fatalf("call = %+v", c)
	}
	st := f.events(journal.KindStep)[0].Step
	if !st.OK || st.Kind != "plugin" || st.Name != "reset" || st.Phase != "teardown" {
		t.Fatalf("step = %+v", st)
	}

	f.trial.Plugins = &fakePlugins{reply: func(string, map[string]any) (any, error) {
		return nil, errs.New(errs.KindProbe, "plugin.call", "boom")
	}}
	err = f.sys.Steps().Run(context.Background(), f.trial, "setup", &spec.Step{Name: "bad", Plugin: &spec.PluginCall{Plugin: "crm"}})
	wantKind(t, err, errs.KindProbe)
	if st := f.events(journal.KindStep)[1].Step; st.OK || st.Detail == "" {
		t.Fatalf("failed plugin step = %+v", st)
	}
}

func TestStepValidation(t *testing.T) {
	f := open(t, spec.EnvironmentSpec{}, nil)
	for name, st := range map[string]spec.Step{
		"none":             {Name: "s"},
		"unknown upstream": {Name: "s", HTTP: &spec.HTTPCall{Upstream: "nope", Method: "GET", Path: "/"}},
		"unknown database": {Name: "s", SQL: &spec.SQLExec{Database: "nope", Statement: "select 1"}},
	} {
		t.Run(name, func(t *testing.T) {
			err := f.step("setup", st)
			wantKind(t, err, errs.KindInvalidSpec)
		})
	}
	err := f.sys.Steps().Run(context.Background(), f.trial, "midway", &spec.Step{Name: "s", Plugin: &spec.PluginCall{Plugin: "x"}})
	wantKind(t, err, errs.KindInternal)
	f.trial.Plugins = nil
	err = f.step("setup", spec.Step{Name: "s", Plugin: &spec.PluginCall{Plugin: "x"}})
	wantKind(t, err, errs.KindConfig)
}
