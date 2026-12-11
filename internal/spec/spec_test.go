package spec_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/spec"
)

func diagnostics(t *testing.T, err error) spec.Diagnostics {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
	if errs.KindOf(err) != errs.KindInvalidSpec {
		t.Fatalf("error kind = %v, want invalid spec: %v", errs.KindOf(err), err)
	}
	var ds spec.Diagnostics
	if !errors.As(err, &ds) {
		t.Fatalf("error does not carry diagnostics: %v", err)
	}
	return ds
}

func TestLoadScenarioAppliesDefaults(t *testing.T) {
	p, err := spec.LoadProjectFile(filepath.Join("testdata", "crucible.yaml"))
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	s, err := spec.LoadScenarioFile(filepath.Join("testdata", "booking.yaml"), p)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}
	if s.Metadata.Name != "concurrent-booking" {
		t.Errorf("name = %q", s.Metadata.Name)
	}
	if got := s.SessionKeys(); strings.Join(got, ",") != "booker#0,booker#1" {
		t.Errorf("session keys = %v", got)
	}
	if s.Spec.Trials.Count != 40 {
		t.Errorf("trials.count = %d, want scenario value 40 over project default", s.Spec.Trials.Count)
	}
	if s.Spec.Trials.MaxErrors == nil || *s.Spec.Trials.MaxErrors != spec.DefaultMaxErrors {
		t.Errorf("trials.maxErrors not defaulted: %v", s.Spec.Trials.MaxErrors)
	}
	if s.Spec.Probes[0].HTTP.Method != "GET" {
		t.Errorf("probe method default = %q, want GET", s.Spec.Probes[0].HTTP.Method)
	}
	f := s.Spec.Faults[0].Action
	if f.Type != spec.FaultUncertain || f.Mode != "timeout" || f.HoldFor.Std().Seconds() != 10 {
		t.Errorf("uncertain action = %+v", f)
	}
	if s.Source == nil || !strings.HasPrefix(s.Source.Digest, "sha256:") {
		t.Errorf("source digest missing: %+v", s.Source)
	}
	if line, _ := s.Source.Locate("$.spec.faults[0].action.type"); line != 55 {
		t.Errorf("Locate(fault action type) line = %d, want 55", line)
	}
}

func TestLoadEnvironment(t *testing.T) {
	e, err := spec.LoadEnvironmentFile(filepath.Join("testdata", "local.yaml"))
	if err != nil {
		t.Fatalf("environment: %v", err)
	}
	up, ok := e.Upstream("llm")
	if !ok || up.Kind != spec.UpstreamLLM || up.Designation != spec.DesignationModelProvider {
		t.Fatalf("llm upstream = %+v", up)
	}
	cal, _ := e.Upstream("calendar")
	if cal.Kind != spec.UpstreamHTTP {
		t.Errorf("calendar kind default = %q", cal.Kind)
	}
}

func TestUnknownFieldIsPositioned(t *testing.T) {
	_, err := spec.LoadScenarioFile(filepath.Join("testdata", "unknown_field.yaml"), nil)
	ds := diagnostics(t, err)
	if len(ds) != 1 {
		t.Fatalf("diagnostics = %v", ds)
	}
	d := ds[0]
	if d.Line != 9 || d.Col == 0 || !strings.Contains(d.Msg, "inputs") {
		t.Errorf("diagnostic = %+v, want line 9 mentioning inputs", d)
	}
}

func TestStructuralValidation(t *testing.T) {
	_, err := spec.LoadScenarioFile(filepath.Join("testdata", "invalid.yaml"), nil)
	ds := diagnostics(t, err)
	want := map[string]bool{
		"$.metadata.name":                 false,
		"$.spec.faults[0].match.upstream": false,
		"$.spec.faults[0].occurrence":     false,
		"$.spec.faults[0].action.delay":   false,
		"$.spec.trials.sequential":        false,
	}
	for _, d := range ds {
		if d.Line == 0 {
			t.Errorf("diagnostic without position: %v", d)
		}
		for p := range want {
			if strings.HasPrefix(d.Path, p) {
				want[p] = true
			}
		}
	}
	for p, seen := range want {
		if !seen {
			t.Errorf("no diagnostic for %s; got:\n%v", p, ds)
		}
	}
}

func TestWrongKindAndMultiDocument(t *testing.T) {
	env, _ := os.ReadFile(filepath.Join("testdata", "local.yaml"))
	if _, err := spec.ParseScenario("env.yaml", env, nil); err == nil {
		t.Error("environment parsed as scenario")
	}
	scen, _ := os.ReadFile(filepath.Join("testdata", "booking.yaml"))
	multi := append(append(append([]byte{}, scen...), []byte("---\n")...), scen...)
	if _, err := spec.ParseScenario("multi.yaml", multi, nil); err == nil {
		t.Error("multi-document file accepted")
	}
}

// TestSchemaAcceptsFixtures checks that the generated JSON Schema accepts the
// fixtures the loader accepts and rejects the unknown field the loader
// rejects, so editor validation and CLI validation agree.
func TestSchemaAcceptsFixtures(t *testing.T) {
	cases := []struct {
		kind, file string
		valid      bool
	}{
		{spec.KindScenario, "booking.yaml", true},
		{spec.KindEnvironment, "local.yaml", true},
		{spec.KindProject, "crucible.yaml", true},
		{spec.KindScenario, "unknown_field.yaml", false},
	}
	for _, c := range cases {
		t.Run(c.file, func(t *testing.T) {
			raw, err := spec.JSONSchema(c.kind)
			if err != nil {
				t.Fatal(err)
			}
			doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			comp := jsonschema.NewCompiler()
			if err := comp.AddResource("schema.json", doc); err != nil {
				t.Fatal(err)
			}
			sch, err := comp.Compile("schema.json")
			if err != nil {
				t.Fatalf("compile schema: %v", err)
			}
			data, _ := os.ReadFile(filepath.Join("testdata", c.file))
			var v any
			if err := yaml.Unmarshal(data, &v); err != nil {
				t.Fatal(err)
			}
			// Round-trip through JSON so numbers and maps have JSON types.
			j, _ := json.Marshal(v)
			inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(j))
			if err != nil {
				t.Fatal(err)
			}
			err = sch.Validate(inst)
			if c.valid && err != nil {
				t.Errorf("schema rejected valid fixture: %v", err)
			}
			if !c.valid && err == nil {
				t.Error("schema accepted invalid fixture")
			}
		})
	}
}

func TestBundleDigestIsOrderIndependent(t *testing.T) {
	env, err := spec.LoadEnvironmentFile(filepath.Join("testdata", "local.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	a, err := spec.LoadScenarioFile(filepath.Join("testdata", "booking.yaml"), nil)
	if err != nil {
		t.Fatal(err)
	}
	other := bytes.Replace(a.Source.Bytes, []byte("name: concurrent-booking"), []byte("name: second"), 1)
	b, err := spec.ParseScenario("second.yaml", other, nil)
	if err != nil {
		t.Fatal(err)
	}
	b1, err := spec.NewBundle(env, []*spec.Scenario{a, b}, nil)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := spec.NewBundle(env, []*spec.Scenario{b, a}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if b1.Digest() != b2.Digest() {
		t.Error("bundle digest depends on scenario order")
	}
	if _, err := spec.NewBundle(env, []*spec.Scenario{a, a}, nil); err == nil {
		t.Error("duplicate scenario names accepted")
	}
	gotEnv, scenarios, _, err := b1.Load()
	if err != nil {
		t.Fatalf("bundle load: %v", err)
	}
	if gotEnv.Metadata.Name != "local" || len(scenarios) != 2 {
		t.Errorf("bundle load = %s, %d scenarios", gotEnv.Metadata.Name, len(scenarios))
	}
}

func TestPathPatterns(t *testing.T) {
	cases := []struct {
		pattern, path string
		want          bool
	}{
		{"", "/anything", true},
		{"/v1/events", "/v1/events", true},
		{"/v1/events", "/v1/events/1", false},
		{"/v1/calendars/*/events", "/v1/calendars/team/events", true},
		{"/v1/calendars/*/events", "/v1/calendars/a/b/events", false},
		{"/v1/**", "/v1/a/b/c", true},
		{"/v1/**/events", "/v1/events", true},
		{"/v1/**/events", "/v1/a/b/events", true},
		{"~/v1/events/[0-9]+", "/v1/events/42", true},
		{"~/v1/events/[0-9]+", "/v1/events/42/x", false},
	}
	for _, c := range cases {
		m, err := spec.CompilePathPattern(c.pattern)
		if err != nil {
			t.Fatalf("%q: %v", c.pattern, err)
		}
		if got := m(c.path); got != c.want {
			t.Errorf("%q matches %q = %v, want %v", c.pattern, c.path, got, c.want)
		}
	}
	if _, err := spec.CompilePathPattern("~(["); err == nil {
		t.Error("invalid regexp accepted")
	}
}
