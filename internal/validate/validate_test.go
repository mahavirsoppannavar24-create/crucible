package validate

import (
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/spec"
)

func load(t *testing.T) (*spec.Environment, *spec.Scenario, *spec.Scenario) {
	t.Helper()
	env, err := spec.LoadEnvironmentFile("testdata/env.yaml")
	if err != nil {
		t.Fatal(err)
	}
	good, err := spec.LoadScenarioFile("testdata/good.yaml", nil)
	if err != nil {
		t.Fatal(err)
	}
	bad, err := spec.LoadScenarioFile("testdata/bad.yaml", nil)
	if err != nil {
		t.Fatal(err)
	}
	return env, good, bad
}

type want struct {
	line  int
	level string
	path  string
	msg   string // substring
	hint  string // exact
}

func expect(t *testing.T, got spec.Diagnostics, file string, wants []want) {
	t.Helper()
	if len(got) != len(wants) {
		for _, d := range got {
			t.Log(d.String())
		}
		t.Fatalf("got %d diagnostics, want %d", len(got), len(wants))
	}
	for i, w := range wants {
		d := got[i]
		if d.File != file || d.Line != w.line || d.Col == 0 || d.Level != w.level || d.Path != w.path || !strings.Contains(d.Msg, w.msg) || d.Hint != w.hint {
			t.Errorf("diagnostic %d:\n got  %s:%d:%d %s %s %q hint %q\n want %s:%d %s %s ~%q hint %q",
				i, d.File, d.Line, d.Col, d.Level, d.Path, d.Msg, d.Hint, file, w.line, w.level, w.path, w.msg, w.hint)
		}
	}
}

func TestCleanScenario(t *testing.T) {
	env, good, _ := load(t)
	if ds := Check(env, []*spec.Scenario{good}, nil); len(ds) != 0 {
		t.Fatalf("diagnostics for a clean scenario:\n%s", ds.Error())
	}
}

func TestPositionedDiagnostics(t *testing.T) {
	env, _, bad := load(t)
	const E, W = spec.LevelError, spec.LevelWarning
	expect(t, Check(env, []*spec.Scenario{bad}, nil), "testdata/bad.yaml", []want{
		{8, E, "$.spec.upstreams[2]", `upstream "calender-v2" is not declared in environment "local"`, "declare it under spec.upstreams in testdata/env.yaml"},
		{12, E, "$.spec.setup[0].sql.database", `database "calendar_db" is not declared in environment "local"`, `did you mean "calendar-db"?`},
		{18, E, "$.spec.sessions[0].input.request", "template ${vars.calender} refers to an undeclared vars value", `did you mean "calendar"?`},
		{18, E, "$.spec.sessions[0].input.request", "template ${environment.regin} refers to an undeclared environment value", `did you mean "region"?`},
		{26, W, "$.spec.faults[0].scope", `fault "first-create-fails" counts occurrences per trial across 2 concurrent sessions`,
			"set scope: session to count per session, or enable concurrency.strategy and hold this upstream so the order is scheduled"},
		{27, E, "$.spec.faults[0].match.when", "undeclared reference to 'reqest'", `did you mean "request"?`},
		{31, W, "$.spec.probes[0]", `probe "events" returns an id column but declares no key`, "add key: [id]"},
		{35, W, "$.spec.probes[1]", `probe "remote" returns an id column but declares no key`, "add key: [id]"},
		{42, E, "$.spec.claims.plugin.plugin", `plugin "parsr" is not declared in environment "local"`, `did you mean "parser"?`},
		{45, E, "$.spec.assertions[0].expr", "undeclared reference to 'traces'", `did you mean "trace"?`},
		{46, E, "$.spec.assertions[0].message", "template ${trial.idx} refers to an undeclared trial value", `did you mean "index"?`},
		{46, E, "$.spec.assertions[0].message", "${session.key} is not available here",
			"session values are available only in sessions[].input and session-scope assertion messages"},
		{55, W, "$.spec.trials.count", "needs at least 10 consecutive passes to accept, more than count 8", "raise trials.count to at least 10, or widen p0/p1"},
		{56, W, "$.spec.trials.parallel", "exhaustive exploration", "set trials.parallel: 1 for exhaustive exploration"},
	})
}

func TestWithoutEnvironmentSkipsEnvironmentChecks(t *testing.T) {
	_, _, bad := load(t)
	ds := Check(nil, []*spec.Scenario{bad}, nil)
	for _, d := range ds {
		if strings.Contains(d.Msg, "environment") && !strings.Contains(d.Msg, "exhaustive") {
			t.Errorf("environment check ran without an environment: %s", d)
		}
	}
	// CEL and scenario-local template errors remain.
	var paths []string
	for _, d := range ds {
		if d.Level == spec.LevelError {
			paths = append(paths, d.Path)
		}
	}
	got := strings.Join(paths, " ")
	for _, p := range []string{"$.spec.faults[0].match.when", "$.spec.assertions[0].expr", "$.spec.sessions[0].input.request"} {
		if !strings.Contains(got, p) {
			t.Errorf("missing error at %s (got %s)", p, got)
		}
	}
	// Without an environment the default hold set is unknown and assumed to
	// include every upstream, but this scenario holds only llm.
	if !strings.Contains(ds.Error(), "not ordered by the scheduler") {
		t.Error("fault determinism warning missing")
	}
}

func TestDuplicateScenarioNames(t *testing.T) {
	env, good, _ := load(t)
	again, err := spec.LoadScenarioFile("testdata/good.yaml", nil)
	if err != nil {
		t.Fatal(err)
	}
	again.Source.Path = "testdata/copy.yaml"
	ds := Check(env, []*spec.Scenario{good, again}, nil)
	if len(ds) != 1 || ds[0].File != "testdata/copy.yaml" || ds[0].Line != 4 || ds[0].Path != "$.metadata.name" ||
		!strings.Contains(ds[0].Msg, `"good-booking" is also declared in testdata/good.yaml`) {
		t.Fatalf("diagnostics = %v", ds)
	}
}

// Scenarios built in code (no source) still get reference checks with
// suggestions; positions are absent.
func TestIntraScenarioReferences(t *testing.T) {
	s := &spec.Scenario{Metadata: spec.Metadata{Name: "code"}}
	s.Spec.Upstreams = []string{"calendar"}
	s.Spec.Sessions = []spec.SessionSpec{{Name: "booker", Replicas: 1}}
	s.Spec.Operations = []spec.Operation{{Name: "create-event", Upstream: "calendar", Method: "POST", Path: "/e", Effect: spec.EffectCreate, CompensatedBy: "delete-evnt"}}
	s.Spec.Faults = []spec.FaultRule{{Name: "f", Scope: spec.ScopeSession, Match: spec.RequestMatch{Upstream: "calendr", Operation: "create-events", Session: "bookr#0"}, Occurrence: spec.Occurrence{Always: true}}}
	s.Spec.Setup = []spec.Step{{Name: "s", HTTP: &spec.HTTPCall{Upstream: "billing", Method: "PUT", Path: "/x"}}}
	s.Spec.Assertions = []spec.Assertion{{Name: "a", Expr: "true", Scope: spec.AssertSession, Session: "boker"}}
	s.Spec.Concurrency = &spec.Concurrency{Strategy: spec.StrategyPCT, Hold: []string{"calendars"}}
	ds := Check(nil, []*spec.Scenario{s}, nil)
	want := map[string]string{
		"$.spec.faults[0].match.upstream":    `did you mean "calendar"?`,
		"$.spec.faults[0].match.operation":   `did you mean "create-event"?`,
		"$.spec.faults[0].match.session":     `did you mean "booker"?`,
		"$.spec.setup[0].http.upstream":      "declare it under spec.upstreams",
		"$.spec.operations[0].compensatedBy": "declare it under spec.operations",
		"$.spec.assertions[0].session":       `did you mean "booker"?`,
		"$.spec.concurrency.hold[0]":         `did you mean "calendar"?`,
	}
	if len(ds) != len(want) {
		t.Fatalf("diagnostics:\n%s", ds.Error())
	}
	for _, d := range ds {
		if h, ok := want[d.Path]; !ok || d.Hint != h || d.Level != spec.LevelError || d.Line != 0 {
			t.Errorf("unexpected %+v", d)
		}
	}
}

func TestSequentialWithoutHeadroom(t *testing.T) {
	s := &spec.Scenario{Metadata: spec.Metadata{Name: "seq"}}
	s.Spec.Upstreams = []string{"calendar"}
	s.Spec.Sessions = []spec.SessionSpec{{Name: "a", Replicas: 1}}
	s.Spec.Trials = spec.Trials{Count: 20, Parallel: 1, Sequential: &spec.Sequential{P0: 0.95, P1: 0.75, Alpha: 0.05, Beta: 0.1, MinTrials: 20}}
	ds := Check(nil, []*spec.Scenario{s}, nil)
	if len(ds) != 1 || ds[0].Path != "$.spec.trials.sequential.minTrials" || !strings.Contains(ds[0].Msg, "no room for early stopping") {
		t.Fatalf("diagnostics = %v", ds)
	}
	s.Spec.Trials.Sequential.MinTrials = 5
	if ds := Check(nil, []*spec.Scenario{s}, nil); len(ds) != 0 {
		t.Fatalf("headroom diagnostics = %v", ds)
	}
}

func TestFaultDeterminismCases(t *testing.T) {
	base := func() *spec.Scenario {
		s := &spec.Scenario{Metadata: spec.Metadata{Name: "f"}}
		s.Spec.Upstreams = []string{"calendar"}
		s.Spec.Sessions = []spec.SessionSpec{{Name: "a", Replicas: 2}, {Name: "b", Replicas: 1}}
		s.Spec.Faults = []spec.FaultRule{{Name: "f", Scope: spec.ScopeTrial, Match: spec.RequestMatch{Upstream: "calendar"}, Occurrence: spec.Occurrence{Nth: 2}}}
		return s
	}
	count := func(s *spec.Scenario) int { return len(Check(nil, []*spec.Scenario{s}, nil)) }
	if n := count(base()); n != 1 {
		t.Errorf("unscheduled trial-scope fault: %d diagnostics", n)
	}
	s := base()
	s.Spec.Concurrency = &spec.Concurrency{Strategy: spec.StrategyPCT}
	if n := count(s); n != 0 {
		t.Errorf("scheduled (default hold): %d", n)
	}
	s = base()
	s.Spec.Faults[0].Match.Session = "b"
	if n := count(s); n != 0 {
		t.Errorf("single-replica session: %d", n)
	}
	s = base()
	s.Spec.Faults[0].Occurrence = spec.Occurrence{Always: true}
	if n := count(s); n != 0 {
		t.Errorf("always: %d", n)
	}
}

func TestDidYouMean(t *testing.T) {
	cases := []struct {
		name  string
		cands []string
		want  string
	}{
		{"calender", []string{"calendar", "llm"}, `did you mean "calendar"?`},
		{"trace", []string{"trace"}, ""},
		{"zzz", []string{"calendar"}, ""},
		{"ab", []string{"abc", "abd"}, `did you mean "abc"?`},
	}
	for _, c := range cases {
		if got := didYouMean(c.name, c.cands); got != c.want {
			t.Errorf("didYouMean(%q) = %q, want %q", c.name, got, c.want)
		}
	}
	if levenshtein("kitten", "sitting") != 3 || levenshtein("", "ab") != 2 {
		t.Error("levenshtein")
	}
}

func TestColumnName(t *testing.T) {
	for in, want := range map[string]string{"id": "id", "e.id": "id", `"ID"`: "id", "x AS id": "id", "uuid id": "id", "count(*)": "count(*)", "a + b": ""} {
		if got := columnName(in); got != want {
			t.Errorf("columnName(%q) = %q, want %q", in, got, want)
		}
	}
}

// A fixed listen address under header attribution is bound by every trial;
// overlapping trials lose the port and end as errors, which the scenario
// verdict does not count. Validation must refuse that configuration.
func TestFixedListenAddresses(t *testing.T) {
	env, err := spec.LoadEnvironmentFile("testdata/listen-env.yaml")
	if err != nil {
		t.Fatal(err)
	}
	sc, err := spec.LoadScenarioFile("testdata/listen.yaml", nil)
	if err != nil {
		t.Fatal(err)
	}
	const E, W = spec.LevelError, spec.LevelWarning
	const serialize = "set limits.maxConcurrentTrials: 1 so trials using this environment never overlap, locally or across workers"
	var envDs, scDs spec.Diagnostics
	for _, d := range Check(env, []*spec.Scenario{sc}, nil) {
		if d.File == "testdata/listen-env.yaml" {
			envDs = append(envDs, d)
		} else {
			scDs = append(scDs, d)
		}
	}
	// The llm upstream listens on port 0 (ephemeral) and is not reported.
	expect(t, envDs, "testdata/listen-env.yaml", []want{
		{12, W, "$.spec.upstreams[0].listen", `every trial binds 127.0.0.1:18298 for upstream "calendar"`, serialize},
		{15, W, "$.spec.upstreams[1].listen", `every trial binds 0.0.0.0:18298 for upstream "billing"`, serialize},
	})
	expect(t, scDs, "testdata/listen.yaml", []want{
		{6, E, "$.spec.upstreams[2]", `upstreams "calendar" (127.0.0.1:18298) and "billing" (0.0.0.0:18298) are both bound`, "give each upstream its own listen port in the environment"},
		{11, E, "$.spec.trials.parallel", `2 trials would run at once, but environment "staging" uses header attribution with a fixed listen address ("calendar" on 127.0.0.1:18298, "billing" on 0.0.0.0:18298)`,
			"set limits.maxConcurrentTrials: 1 in the environment, set trials.parallel: 1, or remove listen so each trial gets an ephemeral port"},
	})
}

func TestFixedListenCases(t *testing.T) {
	envWith := func(attr spec.Attribution, listen string, maxConc int) *spec.Environment {
		e := &spec.Environment{Metadata: spec.Metadata{Name: "e"}}
		e.Spec.Proxy.Attribution = attr
		e.Spec.Limits.MaxConcurrentTrials = maxConc
		e.Spec.Upstreams = []spec.Upstream{{Name: "calendar", URL: "http://127.0.0.1:18250", Kind: spec.UpstreamHTTP, Listen: listen}}
		return e
	}
	scenario := func(parallel int) *spec.Scenario {
		s := &spec.Scenario{Metadata: spec.Metadata{Name: "s"}}
		s.Spec.Upstreams = []string{"calendar"}
		s.Spec.Sessions = []spec.SessionSpec{{Name: "a", Replicas: 1}}
		s.Spec.Trials = spec.Trials{Count: 10, Parallel: parallel}
		return s
	}
	summary := func(ds spec.Diagnostics) string {
		var out []string
		for _, d := range ds {
			out = append(out, d.Level+" "+d.Path)
		}
		return strings.Join(out, "; ")
	}
	exhaustive := scenario(4)
	exhaustive.Spec.Concurrency = &spec.Concurrency{Strategy: spec.StrategyExhaustive}
	cases := []struct {
		name string
		env  *spec.Environment
		sc   *spec.Scenario
		want string
	}{
		{"parallel with unlimited concurrency", envWith(spec.AttributionHeader, "127.0.0.1:18298", 0), scenario(2),
			"warning $.spec.upstreams[0].listen; error $.spec.trials.parallel"},
		{"maxConcurrentTrials 1 serializes everywhere", envWith(spec.AttributionHeader, "127.0.0.1:18298", 1), scenario(4), ""},
		{"maxConcurrentTrials above 1 still overlaps", envWith(spec.AttributionHeader, "127.0.0.1:18298", 3), scenario(4),
			"warning $.spec.upstreams[0].listen; error $.spec.trials.parallel"},
		{"serial locally, unbounded across workers", envWith(spec.AttributionHeader, "127.0.0.1:18298", 0), scenario(1),
			"warning $.spec.upstreams[0].listen"},
		{"exhaustive exploration runs one trial at a time", envWith(spec.AttributionHeader, "127.0.0.1:18298", 1), exhaustive,
			"warning $.spec.trials.parallel"}, // the pre-existing exhaustive/parallel warning only
		{"ephemeral port", envWith(spec.AttributionHeader, "127.0.0.1:0", 0), scenario(4), ""},
		{"listen ignored under listener attribution", envWith(spec.AttributionListener, "127.0.0.1:18298", 0), scenario(4),
			"warning $.spec.upstreams[0].listen"},
		{"default attribution is listener", envWith("", "127.0.0.1:18298", 0), scenario(4),
			"warning $.spec.upstreams[0].listen"},
		{"no listen", envWith(spec.AttributionHeader, "", 0), scenario(4), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := summary(Check(tc.env, []*spec.Scenario{tc.sc}, nil)); got != tc.want {
				t.Errorf("diagnostics = %q, want %q", got, tc.want)
			}
		})
	}
	ds := Check(envWith(spec.AttributionListener, "127.0.0.1:18298", 0), nil, nil)
	if len(ds) != 1 || !strings.Contains(ds[0].Msg, "listen has no effect under listener attribution") {
		t.Errorf("listener attribution diagnostics = %v", ds)
	}
}

func TestHostsOverlap(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"127.0.0.1", "127.0.0.1", true},
		{"127.0.0.1", "0.0.0.0", true},
		{"", "127.0.0.1", true},
		{"::", "::1", true},
		{"127.0.0.1", "127.0.0.2", false},
		{"127.0.0.1", "::1", false},
	}
	for _, c := range cases {
		if got := hostsOverlap(c.a, c.b); got != c.want {
			t.Errorf("hostsOverlap(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// Probability rules count occurrences too (the draw depends on the counter),
// so an unscheduled trial-scope probability rule across concurrent sessions
// is warned about; under any scheduling strategy, race included, the order
// is scheduled and there is no warning. Only an unbounded always rule is
// independent of the count.
func TestFaultDeterminismCoversProbabilityAndRace(t *testing.T) {
	build := func(occ spec.Occurrence, strategy spec.Strategy) *spec.Scenario {
		s := &spec.Scenario{Metadata: spec.Metadata{Name: "code"}}
		s.Spec.Upstreams = []string{"calendar"}
		s.Spec.Sessions = []spec.SessionSpec{{Name: "booker", Replicas: 2}}
		s.Spec.Faults = []spec.FaultRule{{Name: "flaky", Scope: spec.ScopeTrial, Match: spec.RequestMatch{Upstream: "calendar"},
			Occurrence: occ, Action: spec.FaultActionSpec{Type: spec.FaultError}}}
		if strategy != "" {
			s.Spec.Concurrency = &spec.Concurrency{Strategy: strategy}
		}
		return s
	}
	warned := func(s *spec.Scenario) bool {
		return strings.Contains(Check(nil, []*spec.Scenario{s}, nil).Error(), "not ordered by the scheduler")
	}
	if !warned(build(spec.Occurrence{Probability: 0.3}, "")) {
		t.Error("unscheduled probability rule: no warning")
	}
	if !warned(build(spec.Occurrence{Always: true, Max: 1}, "")) {
		t.Error("unscheduled always rule with max: no warning")
	}
	if warned(build(spec.Occurrence{Always: true}, "")) {
		t.Error("unbounded always rule: unexpected warning")
	}
	for _, st := range []spec.Strategy{spec.StrategyRace, spec.StrategyPCT} {
		if warned(build(spec.Occurrence{Probability: 0.3}, st)) {
			t.Errorf("strategy %s: unexpected warning", st)
		}
	}
}

// Scenario documents are portable and never read secrets: a secret
// reference in any template-bearing field is an error at validate time
// (probes and steps would refuse it at run time; session input would carry
// it as literal text), and the $${ escape keeps a literal.
func TestSecretReferencesInScenarioAreErrors(t *testing.T) {
	s := &spec.Scenario{Metadata: spec.Metadata{Name: "sec"}}
	s.Spec.Upstreams = []string{"calendar"}
	s.Spec.Sessions = []spec.SessionSpec{{Name: "booker", Replicas: 1, Input: map[string]any{"token": "${env:CAL_TOKEN}", "literal": "$${env:NOT_A_REF}"}}}
	s.Spec.Setup = []spec.Step{{Name: "s", HTTP: &spec.HTTPCall{Upstream: "calendar", Method: "PUT", Path: "/x",
		Headers: map[string]string{"Authorization": "Bearer ${file:/etc/token}"}}}}
	ds := Check(nil, []*spec.Scenario{s}, nil)
	paths := map[string]bool{}
	for _, d := range ds {
		if d.Level != spec.LevelError || !strings.Contains(d.Msg, "scenario documents cannot read secrets") {
			t.Errorf("unexpected %+v", d)
		}
		paths[d.Path] = true
	}
	if len(ds) != 2 || !paths["$.spec.sessions[0].input.token"] || !paths["$.spec.setup[0].http.headers.Authorization"] {
		t.Fatalf("diagnostics:\n%s", ds.Error())
	}
}
