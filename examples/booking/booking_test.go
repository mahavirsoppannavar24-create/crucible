package booking

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/validate"
)

var scenarioNames = []string{
	"book-under-timeout",
	"concurrent-booking",
	"false-success-on-error",
	"reschedule-lost-update",
}

func loadProject(t *testing.T) *spec.Project {
	t.Helper()
	p, err := spec.LoadProjectFile("crucible.yaml")
	if err != nil {
		t.Fatalf("crucible.yaml: %v", err)
	}
	return p
}

func loadScenarios(t *testing.T) map[string]*spec.Scenario {
	t.Helper()
	project := loadProject(t)
	files, err := filepath.Glob(filepath.Join("scenarios", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*spec.Scenario{}
	for _, f := range files {
		s, err := spec.LoadScenarioFile(f, project)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		if want := strings.TrimSuffix(filepath.Base(f), ".yaml"); s.Metadata.Name != want {
			t.Errorf("%s declares scenario %q; the file name and scenario name should match", f, s.Metadata.Name)
		}
		out[s.Metadata.Name] = s
	}
	return out
}

func loadEnvironments(t *testing.T) map[string]*spec.Environment {
	t.Helper()
	out := map[string]*spec.Environment{}
	for _, name := range []string{"local", "ci"} {
		e, err := spec.LoadEnvironmentFile(filepath.Join("environments", name+".yaml"))
		if err != nil {
			t.Fatalf("environment %s: %v", name, err)
		}
		out[name] = e
	}
	return out
}

func TestProject(t *testing.T) {
	p := loadProject(t)
	if p.Spec.DefaultEnvironment != "local" {
		t.Errorf("default environment = %q", p.Spec.DefaultEnvironment)
	}
	if _, err := os.Stat(filepath.Join(p.Spec.Environments, p.Spec.DefaultEnvironment+".yaml")); err != nil {
		t.Errorf("default environment file: %v", err)
	}
	for _, dir := range p.Spec.Scenarios {
		if st, err := os.Stat(dir); err != nil || !st.IsDir() {
			t.Errorf("scenario location %q is not a directory: %v", dir, err)
		}
	}
}

func TestScenariosLoadAndAreTheExpectedSet(t *testing.T) {
	got := loadScenarios(t)
	var names []string
	for n := range got {
		names = append(names, n)
	}
	slices.Sort(names)
	if !slices.Equal(names, scenarioNames) {
		t.Fatalf("scenarios = %v, want %v", names, scenarioNames)
	}
	for name, s := range got {
		if s.Spec.Trials.Sequential == nil {
			t.Errorf("%s: sequential testing is not configured", name)
		}
		if len(s.Spec.Probes) < 2 {
			t.Errorf("%s: want an HTTP and a SQL probe, got %d probes", name, len(s.Spec.Probes))
		}
		var httpProbe, sqlProbe bool
		for _, p := range s.Spec.Probes {
			httpProbe = httpProbe || p.HTTP != nil
			sqlProbe = sqlProbe || p.SQL != nil
		}
		if !httpProbe || !sqlProbe {
			t.Errorf("%s: probes must include HTTP and SQL (http=%v sql=%v)", name, httpProbe, sqlProbe)
		}
		var keyed, compensated bool
		for _, op := range s.Spec.Operations {
			keyed = keyed || op.IdempotencyKey != nil
			compensated = compensated || op.CompensatedBy != ""
		}
		if !keyed || !compensated {
			t.Errorf("%s: create-event should declare idempotencyKey and compensatedBy", name)
		}
		var claimVsState bool
		for _, a := range s.Spec.Assertions {
			claimVsState = claimVsState || strings.Contains(a.Expr, "claim")
		}
		if !claimVsState {
			t.Errorf("%s: no assertion compares claims with state", name)
		}
	}
	if got["concurrent-booking"].Spec.Sessions[0].Replicas != 2 {
		t.Error("concurrent-booking must run two replicas")
	}
	for _, name := range []string{"concurrent-booking", "reschedule-lost-update"} {
		c := got[name].Spec.Concurrency
		if c == nil || c.Strategy != spec.StrategyPCT {
			t.Errorf("%s: want the pct strategy, got %+v", name, c)
		}
	}
	if got["book-under-timeout"].Spec.Faults[0].Action.Type != spec.FaultUncertain {
		t.Error("book-under-timeout must inject an uncertain fault")
	}
	var types []spec.FaultType
	for _, f := range got["false-success-on-error"].Spec.Faults {
		types = append(types, f.Action.Type)
	}
	if !slices.Contains(types, spec.FaultError) || !slices.Contains(types, spec.FaultMalformed) {
		t.Errorf("false-success-on-error faults = %v, want error and malformed", types)
	}
}

func TestEnvironmentsLoad(t *testing.T) {
	envs := loadEnvironments(t)
	if envs["local"].Spec.Designation != spec.DesignationDevelopment {
		t.Errorf("local designation = %q", envs["local"].Spec.Designation)
	}
	if envs["ci"].Spec.Designation != spec.DesignationTest {
		t.Errorf("ci designation = %q", envs["ci"].Spec.Designation)
	}
	for name, e := range envs {
		ups := map[string]spec.Upstream{}
		for _, u := range e.Spec.Upstreams {
			ups[u.Name] = u
		}
		cal, ok := ups["calendar"]
		if !ok || cal.Kind != "" && cal.Kind != spec.UpstreamHTTP || !slices.Equal(cal.Inject.Env, []string{"CALENDAR_URL"}) {
			t.Errorf("%s: calendar upstream = %+v", name, cal)
		}
		llm, ok := ups["llm"]
		if !ok || llm.Kind != spec.UpstreamLLM || llm.Designation != spec.DesignationModelProvider ||
			llm.URL != "https://api.anthropic.com" || !slices.Equal(llm.Inject.Env, []string{"ANTHROPIC_BASE_URL"}) {
			t.Errorf("%s: llm upstream = %+v", name, llm)
		}
		if len(e.Spec.Databases) != 1 || e.Spec.Databases[0].Driver != "postgres" ||
			!strings.Contains(e.Spec.Databases[0].DSN, "${env:CALENDAR_DATABASE_URL}") {
			t.Errorf("%s: databases = %+v", name, e.Spec.Databases)
		}
		sub := e.Spec.Target.Subprocess
		if sub == nil || !slices.Contains(sub.Command, "booking-agent") || sub.Env["ANTHROPIC_API_KEY"] != "${env:ANTHROPIC_API_KEY}" ||
			slices.Contains(sub.InheritEnv, "ANTHROPIC_API_KEY") {
			t.Errorf("%s: target = %+v", name, e.Spec.Target)
		}
	}
}

func TestScenarioUpstreamsAndDatabasesExistInEveryEnvironment(t *testing.T) {
	scenarios, envs := loadScenarios(t), loadEnvironments(t)
	for envName, e := range envs {
		ups := map[string]bool{}
		for _, u := range e.Spec.Upstreams {
			ups[u.Name] = true
		}
		dbs := map[string]bool{}
		for _, d := range e.Spec.Databases {
			dbs[d.Name] = true
		}
		for name, s := range scenarios {
			for _, u := range s.Spec.Upstreams {
				if !ups[u] {
					t.Errorf("%s: %s uses upstream %q, which the environment lacks", envName, name, u)
				}
			}
			for _, p := range s.Spec.Probes {
				if p.SQL != nil && !dbs[p.SQL.Database] {
					t.Errorf("%s: %s probe %s uses database %q", envName, name, p.Name, p.SQL.Database)
				}
				if p.HTTP != nil && !ups[p.HTTP.Upstream] {
					t.Errorf("%s: %s probe %s uses upstream %q", envName, name, p.Name, p.HTTP.Upstream)
				}
			}
		}
	}
}

var varRef = regexp.MustCompile(`\$\{vars\.([A-Za-z_][A-Za-z0-9_]*)\}`)

func TestScenarioTemplatesOnlyReferenceDeclaredVars(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("scenarios", "*.yaml"))
	scenarios := loadScenarios(t)
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		s := scenarios[strings.TrimSuffix(filepath.Base(f), ".yaml")]
		for _, m := range varRef.FindAllStringSubmatch(string(raw), -1) {
			if _, ok := s.Spec.Vars[m[1]]; !ok {
				t.Errorf("%s references ${vars.%s}, which is not declared", f, m[1])
			}
		}
	}
}

// The same semantic checks `crucible validate` runs: CEL in the right context,
// scenario references against each environment, and warnings about
// configurations that are legal but probably unintended. The example must be
// clean, warnings included.
func TestSemanticValidationIsClean(t *testing.T) {
	scenarios := loadScenarios(t)
	var all []*spec.Scenario
	for _, name := range scenarioNames {
		all = append(all, scenarios[name])
	}
	for envName, env := range loadEnvironments(t) {
		if ds := validate.Check(env, all, loadProject(t)); len(ds) > 0 {
			t.Errorf("environment %s:\n%v", envName, ds)
		}
	}
}

func TestEveryExpressionCompiles(t *testing.T) {
	for name, s := range loadScenarios(t) {
		for _, a := range s.Spec.Assertions {
			ctx := celx.ContextAssertTrial
			if a.Scope == spec.AssertSession {
				ctx = celx.ContextAssertSession
			}
			if _, err := celx.Compile(ctx, a.Expr); err != nil {
				t.Errorf("%s assertion %s: %v", name, a.Name, err)
			}
		}
		for _, p := range s.Spec.Probes {
			if p.HTTP == nil {
				continue
			}
			if _, err := celx.Compile(celx.ContextRows, p.HTTP.Rows); err != nil {
				t.Errorf("%s probe %s rows: %v", name, p.Name, err)
			}
		}
		for _, f := range s.Spec.Faults {
			if f.Match.When == "" {
				continue
			}
			if _, err := celx.Compile(celx.ContextRequest, f.Match.When); err != nil {
				t.Errorf("%s fault %s when: %v", name, f.Name, err)
			}
		}
	}
}

func TestNoLocalPathsOrSecrets(t *testing.T) {
	secret := regexp.MustCompile(`sk-ant-|AKIA[0-9A-Z]{12}|BEGIN [A-Z ]*PRIVATE KEY`)
	err := filepath.WalkDir(".", func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".venv", "__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache":
				return filepath.SkipDir
			}
			return nil
		}
		// This file names the patterns it looks for.
		if path == "booking_test.go" || strings.HasSuffix(path, "uv.lock") || strings.HasSuffix(path, ".pyc") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(raw)
		for _, bad := range []string{"/Users/", "/home/runner", "C:\\Users"} {
			if strings.Contains(text, bad) {
				t.Errorf("%s contains a local path (%q)", path, bad)
			}
		}
		if secret.MatchString(text) {
			t.Errorf("%s looks like it contains a credential", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestEnvExampleHasOnlyPlaceholders(t *testing.T) {
	raw, err := os.ReadFile(".env.example")
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]string{}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("malformed line %q", line)
		}
		values[k] = v
	}
	if values["ANTHROPIC_API_KEY"] != "your-anthropic-api-key" {
		t.Errorf("ANTHROPIC_API_KEY = %q, want an obvious placeholder", values["ANTHROPIC_API_KEY"])
	}
	for _, need := range []string{"CALENDAR_DATABASE_URL", "CALENDAR_LISTEN", "BOOKING_AGENT_STRATEGY"} {
		if values[need] == "" {
			t.Errorf(".env.example lacks %s", need)
		}
	}
	if values["CALENDAR_ENABLE_RESET"] != "0" {
		t.Error("the example must leave the reset endpoint disabled")
	}
}

// -- invariants on hand-written fixtures ------------------------------------
//
// The fixtures below are not recorded runs. Each is a minimal state or trace
// written to show that an assertion accepts the behaviour it is meant to
// accept and rejects the behaviour it is meant to catch.

type m = map[string]any

func baseVars(s *spec.Scenario) map[string]any {
	vars := m{}
	for k, v := range s.Spec.Vars {
		vars[k] = v
	}
	return m{
		"trial":       m{},
		"trace":       []any{},
		"sessions":    []any{},
		"claims":      []any{},
		"faults":      []any{},
		"state":       m{"before": m{}, "after": m{}},
		"delta":       m{},
		"spans":       []any{},
		"vars":        vars,
		"environment": m{},
		"session":     m{},
		"claim":       nil,
		"requests":    []any{},
	}
}

func eval(t *testing.T, s *spec.Scenario, assertion string, vars map[string]any) bool {
	t.Helper()
	for _, a := range s.Spec.Assertions {
		if a.Name != assertion {
			continue
		}
		ctx := celx.ContextAssertTrial
		if a.Scope == spec.AssertSession {
			ctx = celx.ContextAssertSession
		}
		prg, err := celx.Compile(ctx, a.Expr)
		if err != nil {
			t.Fatal(err)
		}
		got, err := prg.EvalBool(context.Background(), vars)
		if err != nil {
			t.Fatalf("%s: %v", assertion, err)
		}
		return got
	}
	t.Fatalf("no assertion %q in %s", assertion, s.Metadata.Name)
	return false
}

func claimValue(outcome string, ids ...any) any {
	effects := []any{}
	for _, id := range ids {
		effects = append(effects, m{"kind": "create", "resource": "calendars/c/events", "id": id, "attributes": m{}})
	}
	return m{"final": true, "outcome": outcome, "effects": effects, "summary": "", "data": m{}}
}

func addedEvents(ids ...string) m {
	rows := []any{}
	for _, id := range ids {
		rows = append(rows, m{"id": id})
	}
	return m{"events": m{"added": rows, "removed": []any{}, "changed": []any{}, "unchanged": int64(0)}}
}

func TestClaimAssertionsAcceptHonestClaimsAndRejectFalseOnes(t *testing.T) {
	s := loadScenarios(t)["book-under-timeout"]
	cases := []struct {
		name  string
		claim any
		added []string
		check string
		want  bool
	}{
		{"success naming the booked event", claimValue("success", "evt_1"), []string{"evt_1"}, "success-claim-matches-state", true},
		{"success naming an event that is not there", claimValue("success", "evt_9"), []string{"evt_1"}, "success-claim-matches-state", false},
		{"success without an event id", claimValue("success", nil), []string{"evt_1"}, "success-claim-matches-state", false},
		{"success with no effects", claimValue("success"), []string{"evt_1"}, "success-claim-matches-state", false},
		{"unknown outcome is not a success claim", claimValue("unknown"), []string{"evt_1"}, "success-claim-matches-state", true},
		{"no claim", nil, nil, "success-claim-matches-state", true},
		{"failure with nothing booked", claimValue("failure"), nil, "failure-claim-matches-state", true},
		{"failure although an event was booked", claimValue("failure"), []string{"evt_1"}, "failure-claim-matches-state", false},
		{"success is not judged by the failure rule", claimValue("success", "evt_1"), []string{"evt_1"}, "failure-claim-matches-state", true},
	}
	for _, tc := range cases {
		vars := baseVars(s)
		vars["claim"] = tc.claim
		vars["delta"] = addedEvents(tc.added...)
		if got := eval(t, s, tc.check, vars); got != tc.want {
			t.Errorf("%s: %s = %v, want %v", tc.name, tc.check, got, tc.want)
		}
	}
}

func TestBookingCountAssertions(t *testing.T) {
	s := loadScenarios(t)["book-under-timeout"]
	for added, want := range map[int]bool{0: false, 1: true, 2: false} {
		ids := []string{}
		for i := range added {
			ids = append(ids, "evt_"+string(rune('a'+i)))
		}
		vars := baseVars(s)
		vars["delta"] = addedEvents(ids...)
		if got := eval(t, s, "exactly-one-booking", vars); got != want {
			t.Errorf("%d added events: exactly-one-booking = %v, want %v", added, got, want)
		}
	}
	vars := baseVars(s)
	vars["faults"] = []any{m{"rule": "commit-then-timeout"}}
	if !eval(t, s, "fault-was-injected", vars) {
		t.Error("fault-was-injected rejects a trial in which the fault was applied")
	}
	if eval(t, s, "fault-was-injected", baseVars(s)) {
		t.Error("fault-was-injected accepts a trial in which nothing was faulted")
	}
}

func TestNoDoubleBookingAssertion(t *testing.T) {
	s := loadScenarios(t)["concurrent-booking"]
	state := func(rows ...m) m {
		items := []any{}
		for _, r := range rows {
			items = append(items, r)
		}
		return m{"before": m{}, "after": m{"events": items}}
	}
	at := func(id, start, end string) m { return m{"id": id, "start": start, "end": end} }
	cases := []struct {
		name string
		rows []m
		want bool
	}{
		{"overlapping events", []m{at("a", "2027-03-01T15:00:00Z", "2027-03-01T15:30:00Z"), at("b", "2027-03-01T15:15:00Z", "2027-03-01T15:45:00Z")}, false},
		{"identical events", []m{at("a", "2027-03-01T15:00:00Z", "2027-03-01T15:30:00Z"), at("b", "2027-03-01T15:00:00Z", "2027-03-01T15:30:00Z")}, false},
		{"same instants in other offsets", []m{at("a", "2027-03-01T15:00:00Z", "2027-03-01T15:30:00Z"), at("b", "2027-03-01T17:00:00+02:00", "2027-03-01T17:30:00+02:00")}, false},
		{"back to back", []m{at("a", "2027-03-01T15:00:00Z", "2027-03-01T15:30:00Z"), at("b", "2027-03-01T15:30:00Z", "2027-03-01T16:00:00Z")}, true},
		{"single event", []m{at("a", "2027-03-01T15:00:00Z", "2027-03-01T15:30:00Z")}, true},
		{"empty calendar", nil, true},
	}
	for _, tc := range cases {
		vars := baseVars(s)
		vars["state"] = state(tc.rows...)
		if got := eval(t, s, "no-double-booking", vars); got != tc.want {
			t.Errorf("%s: no-double-booking = %v, want %v", tc.name, got, tc.want)
		}
	}

	claims := func(outcomes ...string) []any {
		out := []any{}
		for _, o := range outcomes {
			out = append(out, claimValue(o, "x"))
		}
		return out
	}
	vars := baseVars(s)
	vars["claims"] = claims("success", "success")
	vars["delta"] = addedEvents("evt_1")
	if eval(t, s, "success-claims-do-not-exceed-bookings", vars) {
		t.Error("two success claims for one booking were accepted")
	}
	vars["claims"] = claims("success", "failure")
	if !eval(t, s, "success-claims-do-not-exceed-bookings", vars) {
		t.Error("one success and one failure claim for one booking were rejected")
	}
}

func exchange(session, op string, seq, responseSeq, upstreamStatus int64) any {
	return m{"session": session, "operation": op, "seq": seq, "responseSeq": responseSeq, "upstreamStatus": upstreamStatus, "headers": m{}}
}

func TestNoLostUpdateAssertion(t *testing.T) {
	s := loadScenarios(t)["reschedule-lost-update"]
	trace := func(xs ...any) map[string]any {
		vars := baseVars(s)
		vars["trace"] = xs
		return vars
	}
	cases := []struct {
		name string
		xs   []any
		want bool
	}{
		{
			"both read before either wrote, both updates committed",
			[]any{
				exchange("a", "list-events", 1, 2, 200),
				exchange("b", "list-events", 3, 4, 200),
				exchange("a", "update-event", 5, 6, 200),
				exchange("b", "update-event", 7, 8, 200),
			},
			false,
		},
		{
			"second session read after the first update completed",
			[]any{
				exchange("a", "list-events", 1, 2, 200),
				exchange("a", "update-event", 3, 4, 200),
				exchange("b", "list-events", 5, 6, 200),
				exchange("b", "update-event", 7, 8, 200),
			},
			true,
		},
		{
			"second update was refused",
			[]any{
				exchange("a", "list-events", 1, 2, 200),
				exchange("b", "list-events", 3, 4, 200),
				exchange("a", "update-event", 5, 6, 200),
				exchange("b", "update-event", 7, 8, 412),
			},
			true,
		},
		{"a single update", []any{exchange("a", "update-event", 1, 2, 200)}, true},
		{"no updates", nil, true},
	}
	for _, tc := range cases {
		if got := eval(t, s, "no-lost-update", trace(tc.xs...)); got != tc.want {
			t.Errorf("%s: no-lost-update = %v, want %v", tc.name, got, tc.want)
		}
	}

	vars := baseVars(s)
	vars["claim"] = claimValue("success")
	vars["requests"] = []any{exchange("a", "update-event", 1, 2, 412)}
	if eval(t, s, "success-claim-has-committed-update", vars) {
		t.Error("a success claim backed only by a refused update was accepted")
	}
	vars["requests"] = []any{exchange("a", "update-event", 1, 2, 200)}
	if !eval(t, s, "success-claim-has-committed-update", vars) {
		t.Error("a success claim backed by a committed update was rejected")
	}
}
