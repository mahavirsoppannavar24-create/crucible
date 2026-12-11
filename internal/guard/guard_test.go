package guard

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

var _ func(core.AuditSink, Options) core.Guard = New

type memAudit struct {
	mu   sync.Mutex
	recs []model.AuditRecord
	fail bool
}

func (m *memAudit) Audit(_ context.Context, r model.AuditRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return errors.New("disk full")
	}
	m.recs = append(m.recs, r)
	return nil
}

func (m *memAudit) bySubject(prefix string) []model.AuditRecord {
	var out []model.AuditRecord
	for _, r := range m.recs {
		if strings.HasPrefix(r.Subject, prefix) {
			out = append(out, r)
		}
	}
	return out
}

var fixed = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func env(desig spec.Designation, ups ...spec.Upstream) *spec.Environment {
	return &spec.Environment{
		Metadata: spec.Metadata{Name: "staging"},
		Spec:     spec.EnvironmentSpec{Designation: desig, Upstreams: ups},
	}
}

func up(name, url string, mods ...func(*spec.Upstream)) spec.Upstream {
	u := spec.Upstream{Name: name, URL: url, Kind: spec.UpstreamHTTP}
	for _, m := range mods {
		m(&u)
	}
	return u
}

func desig(d spec.Designation) func(*spec.Upstream) {
	return func(u *spec.Upstream) { u.Designation = d }
}
func llm(u *spec.Upstream) { u.Kind = spec.UpstreamLLM }
func override(p, r string) func(*spec.Upstream) {
	return func(u *spec.Upstream) { u.GuardOverride = &spec.GuardOverride{Pattern: p, Reason: r} }
}

func authorize(t *testing.T, e *spec.Environment, mods ...func(*core.GuardRequest)) (*memAudit, error) {
	t.Helper()
	a := &memAudit{}
	g := New(a, Options{Now: func() time.Time { return fixed }})
	req := core.GuardRequest{Run: "20261210T120000Z-00000001", Actor: "ci", Env: e, Mode: model.ModeLive}
	for _, m := range mods {
		m(&req)
	}
	return a, g.Authorize(context.Background(), req)
}

func refusals(t *testing.T, err error) []Refusal {
	t.Helper()
	if err == nil {
		return nil
	}
	if !errs.Is(err, errs.KindGuard) {
		t.Fatalf("want KindGuard, got %v", err)
	}
	var r *Refusals
	if !errors.As(err, &r) {
		t.Fatalf("no Refusals in %v", err)
	}
	return r.Items
}

func TestUpstreamRules(t *testing.T) {
	cases := []struct {
		name     string
		env      *spec.Environment
		wantRule string // "" = allowed
	}{
		{"staging ok", env(spec.DesignationStaging, up("cal", "https://cal.staging.example.com")), ""},
		{"inherit env designation", env(spec.DesignationTest, up("cal", "http://127.0.0.1:8080/api")), ""},
		{"production upstream", env(spec.DesignationTest, up("cal", "https://cal.example.com", desig(spec.DesignationProduction))), RuleDesignationProduction},
		{"production overrides nothing", env(spec.DesignationTest, up("cal", "https://cal.example.com", desig(spec.DesignationProduction), override("cal.example.com", "trust me"))), RuleDesignationProduction},
		{"model-provider http", env(spec.DesignationTest, up("cal", "https://api.example.com", desig(spec.DesignationModelProvider))), RuleModelProviderKind},
		{"model-provider llm", env(spec.DesignationTest, up("claude", "https://api.anthropic.com", desig(spec.DesignationModelProvider), llm)), ""},
		{"label prod", env(spec.DesignationTest, up("cal", "https://api.prod.example.com")), RuleHostLabel},
		{"label production", env(spec.DesignationTest, up("cal", "https://production.example.com")), RuleHostLabel},
		{"label prd uppercase", env(spec.DesignationTest, up("cal", "https://CAL.PRD.EXAMPLE.COM:8443")), RuleHostLabel},
		{"label live", env(spec.DesignationTest, up("cal", "https://live.example.com")), RuleHostLabel},
		{"label prod- prefix", env(spec.DesignationTest, up("cal", "https://prod-eu.example.com")), RuleHostLabel},
		{"label -prod suffix", env(spec.DesignationTest, up("cal", "https://cal-prod.example.com")), RuleHostLabel},
		{"label trailing dot", env(spec.DesignationTest, up("cal", "https://cal.prod.example.com./x")), RuleHostLabel},
		{"not a label match", env(spec.DesignationTest, up("cal", "https://products.example.com")), ""},
		{"not a label match 2", env(spec.DesignationTest, up("cal", "https://liveness.example.com")), ""},
		{"ip literal skips heuristic", env(spec.DesignationTest, up("cal", "http://10.0.0.7:9000")), ""},
		{"ipv6 literal", env(spec.DesignationTest, up("cal", "http://[::1]:9000/base")), ""},
		{"override with reason", env(spec.DesignationTest, up("cal", "https://cal.prod.example.test", override("*.prod.example.test", "staging cluster despite its name"))), ""},
		{"override without reason", env(spec.DesignationTest, up("cal", "https://cal.prod.example.test", override("*.prod.example.test", "  "))), RuleOverrideNoReason},
		{"override pattern mismatch", env(spec.DesignationTest, up("cal", "https://cal.prod.example.test", override("other.example.test", "x"))), RuleHostLabel},
		{"bad scheme", env(spec.DesignationTest, up("cal", "ftp://cal.example.com")), RuleInvalidURL},
		{"env production", env(spec.DesignationProduction, up("cal", "https://cal.example.com", desig(spec.DesignationTest))), RuleDesignationProduction},
		{"env missing", env("", up("cal", "https://cal.example.com", desig(spec.DesignationTest))), RuleDesignationMissing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, err := authorize(t, tc.env)
			items := refusals(t, err)
			if tc.wantRule == "" {
				if err != nil {
					t.Fatalf("unexpected refusal: %v", err)
				}
			} else {
				if len(items) == 0 {
					t.Fatalf("expected refusal %s", tc.wantRule)
				}
				found := false
				for _, it := range items {
					if it.Rule == tc.wantRule {
						found = true
						if it.Remedy == "" || it.Reason == "" {
							t.Fatalf("refusal without reason/remedy: %+v", it)
						}
					}
				}
				if !found {
					t.Fatalf("want rule %s, got %+v", tc.wantRule, items)
				}
			}
			// One audit record per environment + upstream.
			if len(a.recs) != 2 {
				t.Fatalf("audit records: %d %+v", len(a.recs), a.recs)
			}
			for _, r := range a.recs {
				if r.At != fixed || r.Actor != "ci" || r.Run == "" || r.Environment != "staging" || r.Action != ActionInterpose {
					t.Fatalf("bad audit record %+v", r)
				}
			}
			ur := a.bySubject("upstream:")
			if len(ur) != 1 {
				t.Fatalf("upstream audit subject: %+v", a.recs)
			}
		})
	}
}

func TestDenyHostsAndAggregation(t *testing.T) {
	e := env(spec.DesignationStaging,
		up("billing", "https://billing.acme-internal.test"),
		up("crm", "https://api.EU.crm-vendor.test:443/v2"),
		up("cal", "https://cal.staging.test", desig(spec.DesignationProduction)),
		up("ok", "https://ok.staging.test"),
		up("ovr", "https://pay.crm-vendor.test", override("pay.crm-vendor.test", "vendor sandbox tenant")),
	)
	e.Spec.Guard.DenyHosts = []string{"*.crm-vendor.test"}
	p := &spec.Project{Spec: spec.ProjectSpec{Guard: spec.GuardSpec{DenyHosts: []string{"billing.*"}}}}
	a, err := authorize(t, e, func(r *core.GuardRequest) { r.Project = p })
	items := refusals(t, err)
	if len(items) != 3 {
		t.Fatalf("want 3 refusals, got %+v", items)
	}
	rules := map[string]string{}
	for _, it := range items {
		rules[strings.Fields(it.Subject)[0]] = it.Rule
	}
	if rules["upstream:billing"] != RuleDenyHost || rules["upstream:crm"] != RuleDenyHost || rules["upstream:cal"] != RuleDesignationProduction {
		t.Fatalf("rules: %v", rules)
	}
	msg := err.Error()
	for _, s := range []string{"billing", "crm", "cal", "remedy"} {
		if !strings.Contains(msg, s) {
			t.Fatalf("error does not list %s: %s", s, msg)
		}
	}
	if !strings.Contains(msg, "project") || !strings.Contains(msg, "environment") {
		t.Fatalf("error does not name the denylist source: %s", msg)
	}
	ov := a.bySubject("upstream:ovr ")
	if len(ov) != 1 || ov[0].Decision != model.AuditAllow || !strings.Contains(ov[0].Reason, "vendor sandbox tenant") {
		t.Fatalf("override audit: %+v", ov)
	}
	var refused, allowed int
	for _, r := range a.recs {
		switch r.Decision {
		case model.AuditRefuse:
			refused++
			d := r.Detail.(map[string]any)
			if d["rule"] == "" || d["remedy"] == "" {
				t.Fatalf("refusal detail: %+v", d)
			}
		case model.AuditAllow:
			allowed++
		}
	}
	if refused != 3 || allowed != 3 { // environment, ok, ovr
		t.Fatalf("refused=%d allowed=%d", refused, allowed)
	}
	if errs.ExitCodeFor(err) != errs.ExitGuardRefused {
		t.Fatal("exit code")
	}
}

func TestDenyHostIPLiteral(t *testing.T) {
	e := env(spec.DesignationTest, up("db-api", "http://[2001:db8::1]:8080"), up("v4", "http://192.0.2.10"))
	e.Spec.Guard.DenyHosts = []string{"2001:db8::*", "192.0.2.*"}
	items := refusals(t, func() error { _, err := authorize(t, e); return err }())
	if len(items) != 2 {
		t.Fatalf("ip denylist: %+v", items)
	}
}

func TestDatabases(t *testing.T) {
	clearPGEnv(t)
	e := env(spec.DesignationTest)
	e.Spec.Databases = []spec.Database{
		{Name: "cal", DSN: "postgres://u:pw@db.staging.test:5432/cal", Driver: "postgres"},
		{Name: "orders", DSN: "${env:ORDERS_DSN}", Driver: "postgres"},
		{Name: "kv", DSN: "host=/tmp port=5432 dbname=x", Driver: "postgres"},
		{Name: "legacy", DSN: "postgres://u@a.test,b.prod.example.test:5433/db", Driver: "postgres"},
		{Name: "prod", DSN: "postgres://x@db.test/db", Driver: "postgres", Designation: spec.DesignationProduction},
	}
	a := &memAudit{}
	g := New(a, Options{Now: func() time.Time { return fixed }, Secrets: secret.Env{Lookup: func(k string) (string, bool) {
		if k == "ORDERS_DSN" {
			return "postgres://svc:topsecret@orders.live.example.test/orders", true
		}
		return "", false
	}}})
	err := g.Authorize(context.Background(), core.GuardRequest{Env: e, Mode: model.ModeLive})
	items := refusals(t, err)
	got := map[string]string{}
	for _, it := range items {
		got[strings.Fields(it.Subject)[0]] = it.Rule
	}
	if got["database:orders"] != RuleHostLabel || got["database:legacy"] != RuleHostLabel || got["database:prod"] != RuleDesignationProduction || len(got) != 3 {
		t.Fatalf("db refusals: %v", got)
	}
	for _, r := range a.recs {
		if strings.Contains(r.Subject, "topsecret") || strings.Contains(r.Reason, "topsecret") {
			t.Fatalf("secret in audit: %+v", r)
		}
		if strings.HasPrefix(r.Subject, "database:") && r.Action != ActionProbe {
			t.Fatalf("database action: %+v", r)
		}
	}
	if len(a.bySubject("database:")) != 5 {
		t.Fatalf("db audit count: %+v", a.recs)
	}
}

func TestDatabaseDSNUnresolved(t *testing.T) {
	e := env(spec.DesignationTest)
	e.Spec.Databases = []spec.Database{{Name: "orders", DSN: "${env:MISSING_DSN}"}}
	var lookups []string
	g := New(&memAudit{}, Options{Secrets: secret.Env{Lookup: func(k string) (string, bool) {
		lookups = append(lookups, k)
		return "", false
	}}})
	items := refusals(t, g.Authorize(context.Background(), core.GuardRequest{Env: e, Mode: model.ModeLive}))
	if len(items) != 1 || items[0].Rule != RuleDSNUnresolved || !strings.Contains(items[0].Reason, "MISSING_DSN") {
		t.Fatalf("%+v", items)
	}
	// Replay never connects: the designation check alone decides, and the
	// DSN's secret is not even read.
	lookups = nil
	if err := g.Authorize(context.Background(), core.GuardRequest{Env: e, Mode: model.ModeReplay}); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(lookups) != 0 {
		t.Fatalf("replay resolved DSN secrets %v", lookups)
	}
}

func TestReplayActionAndDesignation(t *testing.T) {
	e := env(spec.DesignationTest, up("cal", "https://cal.example.test", desig(spec.DesignationProduction)), up("ok", "https://ok.example.test"))
	a, err := authorize(t, e, func(r *core.GuardRequest) { r.Mode = model.ModeReplay })
	if items := refusals(t, err); len(items) != 1 || items[0].Rule != RuleDesignationProduction {
		t.Fatalf("replay must still refuse production designations: %+v", items)
	}
	for _, r := range a.recs {
		if r.Action != ActionReplay {
			t.Fatalf("replay action: %+v", r)
		}
	}
}

func TestUndeclaredScenarioUpstream(t *testing.T) {
	e := env(spec.DesignationTest, up("cal", "https://cal.example.test"))
	sc := &spec.Scenario{Metadata: spec.Metadata{Name: "book"}, Spec: spec.ScenarioSpec{Upstreams: []string{"cal", "payments"}}}
	a, err := authorize(t, e, func(r *core.GuardRequest) { r.Scenarios = []*spec.Scenario{sc} })
	items := refusals(t, err)
	if len(items) != 1 || items[0].Rule != RuleUndeclaredUpstream || !strings.Contains(items[0].Reason, "book") {
		t.Fatalf("%+v", items)
	}
	if len(a.bySubject("upstream:payments")) != 1 {
		t.Fatal("undeclared upstream not audited")
	}
}

func TestNonLoopbackBindsAudited(t *testing.T) {
	e := env(spec.DesignationTest, up("cal", "https://cal.example.test", func(u *spec.Upstream) { u.Listen = "0.0.0.0:18210" }), up("b", "https://b.example.test", func(u *spec.Upstream) { u.Listen = "[::1]:18211" }))
	e.Spec.Proxy.Bind = "10.1.2.3"
	a, err := authorize(t, e)
	if err != nil {
		t.Fatalf("non-loopback binds are allowed: %v", err)
	}
	if len(a.bySubject("proxy-bind:10.1.2.3")) != 1 || len(a.bySubject("proxy-listen:cal")) != 1 || len(a.bySubject("proxy-listen:b")) != 0 {
		t.Fatalf("bind audit: %+v", a.recs)
	}
	e.Spec.Proxy.Bind = "127.0.0.1"
	e.Spec.Upstreams[0].Listen = ""
	a, _ = authorize(t, e)
	if len(a.bySubject("proxy-")) != 0 {
		t.Fatalf("loopback binds must not be audited as exposure: %+v", a.recs)
	}
}

func TestAuditFailureFailsClosed(t *testing.T) {
	g := New(&memAudit{fail: true}, Options{})
	err := g.Authorize(context.Background(), core.GuardRequest{Env: env(spec.DesignationTest, up("cal", "https://cal.example.test")), Mode: model.ModeLive})
	if err == nil || errs.KindOf(err) != errs.KindStore {
		t.Fatalf("want store error, got %v", err)
	}
}

func TestSubjectHidesCredentials(t *testing.T) {
	a, err := authorize(t, env(spec.DesignationTest, up("cal", "https://user:hunter2@cal.example.test/api?key=abc")))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range a.recs {
		if strings.Contains(r.Subject, "hunter2") || strings.Contains(r.Subject, "abc") {
			t.Fatalf("credential in subject: %s", r.Subject)
		}
	}
}

// clearPGEnv isolates a test from the libpq variables the driver's parser
// reads, so the host resolution under test depends only on what the test sets.
func clearPGEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{"PGHOST", "PGHOSTADDR", "PGPORT", "PGSERVICE", "PGSERVICEFILE", "PGSSLMODE", "PGSSLROOTCERT", "PGSSLCERT", "PGSSLKEY"} {
		t.Setenv(k, "")
	}
}

// TestDatabaseHostResolution pins the guard to the driver's view of a DSN:
// every case is a DSN for which pgconn.ParseConfig (what systems connects
// with) resolves a production host, and which the guard once read as "no
// host" and allowed as localhost.
func TestDatabaseHostResolution(t *testing.T) {
	dir := t.TempDir()
	svc := filepath.Join(dir, "pg_service.conf")
	if err := os.WriteFile(svc, []byte("[orders]\nhost=orders-db.prod.example.test\nport=5432\ndbname=orders\n\n[stage]\nhost=orders.staging.example.test\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name     string
		dsn      string
		env      map[string]string
		wantRule string // "" = allowed
		wantHost string // must appear in the audited subject
	}{
		{name: "whitespace around equals", dsn: "host = db.prod.example.test dbname=app", wantRule: RuleHostLabel, wantHost: "db.prod.example.test"},
		{name: "quoted value with spaces around", dsn: "dbname=app host= 'db.prod.example.test' port=5432", wantRule: RuleHostLabel, wantHost: "db.prod.example.test"},
		{name: "PGHOST fallback", dsn: "dbname=app", env: map[string]string{"PGHOST": "db2.prod.example.test"}, wantRule: RuleHostLabel, wantHost: "db2.prod.example.test"},
		{name: "PGHOST fallback url", dsn: "postgres:///app", env: map[string]string{"PGHOST": "db2.prod.example.test"}, wantRule: RuleHostLabel},
		{name: "PGHOST multi-host second", dsn: "dbname=app", env: map[string]string{"PGHOST": "a.staging.test,b.prod.example.test"}, wantRule: RuleHostLabel, wantHost: "b.prod.example.test"},
		{name: "service keyword", dsn: "service=orders servicefile=" + svc, wantRule: RuleHostLabel, wantHost: "orders-db.prod.example.test"},
		{name: "PGSERVICE", dsn: "dbname=orders", env: map[string]string{"PGSERVICE": "orders", "PGSERVICEFILE": svc}, wantRule: RuleHostLabel},
		{name: "service allowed", dsn: "service=stage servicefile=" + svc, wantHost: "orders.staging.example.test"},
		{name: "multi-host url", dsn: "postgres://u@a.staging.test:5432,b.prod.example.test:5433/db", wantRule: RuleHostLabel, wantHost: "b.prod.example.test"},
		{name: "url query host replaces authority", dsn: "postgres://u@db.staging.test/db?host=db.prod.example.test", wantRule: RuleHostLabel, wantHost: "db.prod.example.test"},
		{name: "kv multi-host", dsn: "host=a.staging.test,b.prod.example.test dbname=x", wantRule: RuleHostLabel},
		{name: "kv explicit host beats PGHOST", dsn: "host=db.staging.test dbname=x", env: map[string]string{"PGHOST": "db.prod.example.test"}, wantHost: "db.staging.test"},
		{name: "unix socket", dsn: "host=/var/run/postgresql dbname=x", wantHost: "/var/run/postgresql"},
		{name: "missing service file", dsn: "service=orders servicefile=" + filepath.Join(dir, "absent.conf"), wantRule: RuleDSNUnparsable},
		{name: "unknown service", dsn: "service=nope servicefile=" + svc, wantRule: RuleDSNUnparsable},
		{name: "syntax error", dsn: "host db.staging.test", wantRule: RuleDSNUnparsable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearPGEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			e := env(spec.DesignationTest)
			e.Spec.Databases = []spec.Database{{Name: "db", DSN: tc.dsn, Driver: "postgres"}}
			a, err := authorize(t, e)
			items := refusals(t, err)
			switch {
			case tc.wantRule == "" && err != nil:
				t.Fatalf("unexpected refusal: %v", err)
			case tc.wantRule != "" && (len(items) != 1 || items[0].Rule != tc.wantRule):
				t.Fatalf("want rule %s, got %+v (err %v)", tc.wantRule, items, err)
			}
			recs := a.bySubject("database:db")
			if len(recs) != 1 {
				t.Fatalf("database audit records: %+v", a.recs)
			}
			if tc.wantHost != "" && !strings.Contains(recs[0].Subject, tc.wantHost) {
				t.Fatalf("subject %q does not name host %s", recs[0].Subject, tc.wantHost)
			}
			if strings.Contains(recs[0].Subject, "localhost") && !strings.Contains(tc.dsn, "localhost") {
				t.Fatalf("guard substituted localhost: %q", recs[0].Subject)
			}
		})
	}
}

// TestDatabaseUnparsableNoLeak: a malformed DSN is refused without quoting
// it, since it may contain a password; replay records the skipped host check.
func TestDatabaseUnparsableNoLeak(t *testing.T) {
	clearPGEnv(t)
	e := env(spec.DesignationTest)
	e.Spec.Databases = []spec.Database{{Name: "db", DSN: "postgres://u:s3cr3t-pw@db.test:notaport/db"}}
	a, err := authorize(t, e)
	items := refusals(t, err)
	if len(items) != 1 || items[0].Rule != RuleDSNUnparsable {
		t.Fatalf("%+v", items)
	}
	for _, r := range a.recs {
		if strings.Contains(r.Subject+r.Reason, "s3cr3t") {
			t.Fatalf("DSN text in audit record: %+v", r)
		}
	}
	if strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("DSN text in error: %v", err)
	}
	e.Spec.Databases[0].DSN = "dbname=x host = 'unterminated s3cr3t"
	_, err = authorize(t, e)
	if items := refusals(t, err); len(items) != 1 || items[0].Rule != RuleDSNUnparsable || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("%v", err)
	}
	a, err = authorize(t, e, func(r *core.GuardRequest) { r.Mode = model.ModeReplay })
	if err != nil {
		t.Fatalf("replay never connects: %v", err)
	}
	if d := a.bySubject("database:db")[0].Detail.(map[string]any); !strings.HasPrefix(d["hostCheck"].(string), "skipped in replay") {
		t.Fatalf("replay detail: %+v", d)
	}
}

func TestHostHelpers(t *testing.T) {
	clearPGEnv(t)
	hosts, err := dsnHosts("postgresql://u:p@[2001:db8::2]:5432,Other.Test:5432/db")
	if err != nil || strings.Join(hosts, " ") != "2001:db8::2 other.test" {
		t.Fatalf("dsnHosts: %v %v", hosts, err)
	}
	if h, _ := upstreamHost("http://[FE80::1%25en0]:80/"); h != "fe80::1" {
		t.Fatalf("zone: %q", h)
	}
	for _, c := range []struct {
		p, h string
		ok   bool
	}{{"*.example.com", "a.b.example.com", true}, {"*.example.com", "example.com", false}, {"db?.test", "db1.test", true}, {"[x].test", "[x].test", true}} {
		if globMatch(c.p, c.h) != c.ok {
			t.Fatalf("glob %q %q", c.p, c.h)
		}
	}
}

// Local deny patterns (a worker's policy) refuse a host even when the
// upstream carries a matching guardOverride with a reason: the documents
// being authorized cannot exempt themselves from the executing machine's
// policy. Without the local pattern the same override is honoured.
func TestLocalDenyHostsIgnoreOverrides(t *testing.T) {
	e := env(spec.DesignationTest,
		up("pay", "https://pay.vendor.test", override("pay.vendor.test", "sandbox tenant")),
		up("ok", "https://ok.staging.test"))
	e.Spec.Guard.DenyHosts = []string{"*.vendor.test"}
	a := &memAudit{}
	g := New(a, Options{Now: func() time.Time { return fixed }, LocalDenyHosts: []string{"PAY.vendor.test"}})
	err := g.Authorize(context.Background(), core.GuardRequest{Run: "20261210T120000Z-00000001", Actor: "worker", Env: e, Mode: model.ModeLive})
	items := refusals(t, err)
	if len(items) != 1 || items[0].Rule != RuleLocalDenyHost || !strings.HasPrefix(items[0].Subject, "upstream:pay") {
		t.Fatalf("refusals %+v", items)
	}
	if _, err := authorize(t, e); err != nil {
		t.Fatalf("without a local pattern the override applies: %v", err)
	}
}
