package fault

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

func trialEnv(s seed.Seed, faults ...spec.FaultRule) *core.TrialEnv {
	return &core.TrialEnv{
		Seed:     s,
		Scenario: &spec.Scenario{Spec: spec.ScenarioSpec{Faults: faults}},
		Vars: tmpl.Vars{
			"vars":        {"calendar": "team-a"},
			"environment": {"region": "eu"},
		},
	}
}

func planner(t testing.TB, s seed.Seed, faults ...spec.FaultRule) *Planner {
	t.Helper()
	p, err := NewPlanner(trialEnv(s, faults...))
	if err != nil {
		t.Fatal(err)
	}
	return p.(*Planner)
}

func req(session, method, path string) *interpose.Request {
	u, _ := url.Parse(path)
	return &interpose.Request{Session: session, Upstream: "calendar", Method: method, URL: u, Header: http.Header{}}
}

func mkRule(name string, occ spec.Occurrence, mods ...func(*spec.FaultRule)) spec.FaultRule {
	r := spec.FaultRule{Name: name, Match: spec.RequestMatch{Upstream: "calendar"}, Occurrence: occ,
		Scope: spec.ScopeTrial, Action: spec.FaultActionSpec{Type: spec.FaultError}}
	for _, m := range mods {
		m(&r)
	}
	return r
}

func fireSeq(t *testing.T, p *Planner, reqs ...*interpose.Request) []string {
	t.Helper()
	var out []string
	for _, r := range reqs {
		a, err := p.Plan(context.Background(), r)
		if err != nil {
			t.Fatal(err)
		}
		if a == nil {
			out = append(out, "-")
		} else {
			out = append(out, fmt.Sprintf("%s@%d", a.Rule, a.Occurrence))
		}
	}
	return out
}

func repeat(n int, r func() *interpose.Request) []*interpose.Request {
	out := make([]*interpose.Request, n)
	for i := range out {
		out[i] = r()
	}
	return out
}

func TestNoFaultsReturnsNil(t *testing.T) {
	p, err := NewPlanner(trialEnv(1))
	if p != nil || err != nil {
		t.Fatalf("want nil, nil; got %v, %v", p, err)
	}
	var _ core.FaultPlannerFactory = NewPlanner
}

func TestOccurrenceKinds(t *testing.T) {
	post := func() *interpose.Request { return req("a#0", "POST", "/v1/events") }
	cases := []struct {
		name string
		occ  spec.Occurrence
		want string
	}{
		{"nth", spec.Occurrence{Nth: 3}, "- - r@3 - - -"},
		{"first", spec.Occurrence{First: 2}, "r@1 r@2 - - - -"},
		{"every", spec.Occurrence{Every: 2}, "- r@2 - r@4 - r@6"},
		{"every max", spec.Occurrence{Every: 2, Max: 2}, "- r@2 - r@4 - -"},
		{"always", spec.Occurrence{Always: true}, "r@1 r@2 r@3 r@4 r@5 r@6"},
		{"always max", spec.Occurrence{Always: true, Max: 1}, "r@1 - - - - -"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := planner(t, 7, mkRule("r", tc.occ))
			got := strings.Join(fireSeq(t, p, repeat(6, post)...), " ")
			if got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}

func TestProbabilityMax(t *testing.T) {
	p := planner(t, 11, mkRule("r", spec.Occurrence{Probability: 0.5, Max: 3}))
	fired := 0
	for _, d := range fireSeq(t, p, repeat(200, func() *interpose.Request { return req("a#0", "GET", "/x") })...) {
		if d != "-" {
			fired++
		}
	}
	if fired != 3 {
		t.Fatalf("max not honoured: %d", fired)
	}
}

func TestFirstFiringRuleWinsButAllCount(t *testing.T) {
	p := planner(t, 1,
		mkRule("a", spec.Occurrence{Nth: 1}),
		mkRule("b", spec.Occurrence{Nth: 2}),
	)
	// Request 1: a fires (b counts 1). Request 2: a does not fire, b fires
	// at its own count 2.
	got := strings.Join(fireSeq(t, p, req("s#0", "GET", "/x"), req("s#0", "GET", "/x"), req("s#0", "GET", "/x")), " ")
	if got != "a@1 b@2 -" {
		t.Fatalf("got %q", got)
	}
}

func TestSessionScope(t *testing.T) {
	p := planner(t, 1, mkRule("r", spec.Occurrence{Nth: 2}, func(r *spec.FaultRule) { r.Scope = spec.ScopeSession }))
	got := strings.Join(fireSeq(t, p,
		req("a#0", "GET", "/x"), req("b#0", "GET", "/x"), req("a#0", "GET", "/x"), req("b#0", "GET", "/x"), req("a#0", "GET", "/x"),
	), " ")
	if got != "- - r@2 r@2 -" {
		t.Fatalf("got %q", got)
	}
	tp := planner(t, 1, mkRule("r", spec.Occurrence{Nth: 2}))
	got = strings.Join(fireSeq(t, tp, req("a#0", "GET", "/x"), req("b#0", "GET", "/x"), req("a#0", "GET", "/x")), " ")
	if got != "- r@2 -" {
		t.Fatalf("trial scope got %q", got)
	}
}

func TestMatchFields(t *testing.T) {
	r := mkRule("r", spec.Occurrence{Always: true}, func(r *spec.FaultRule) {
		r.Match = spec.RequestMatch{
			Upstream:  "calendar",
			Operation: "create-event",
			Method:    "POST",
			Path:      "/v1/calendars/*/events",
			Headers:   map[string]string{"x-tenant": "acme", "Idempotency-Key": "~[a-f0-9-]{8,}"},
			Session:   "booker",
			When:      `request.json.summary.startsWith("Dentist") && request.query.dry == "0" && vars.calendar == "team-a" && environment.region == "eu" && upstream == "calendar" && session.startsWith("booker")`,
		}
	})
	p := planner(t, 1, r)
	good := func() *interpose.Request {
		u, _ := url.Parse("/v1/calendars/c1/events?dry=0")
		return &interpose.Request{
			Session: "booker#1", Upstream: "calendar", Method: "post", URL: u, Operation: "create-event",
			Header: http.Header{"X-Tenant": {"acme"}, "Idempotency-Key": {"0f3a9c21-77"}},
			Body:   []byte(`{"summary":"Dentist appointment"}`),
		}
	}
	if a, err := p.Plan(context.Background(), good()); err != nil || a == nil {
		t.Fatalf("expected match: %v %v", a, err)
	}
	mutations := map[string]func(*interpose.Request){
		"upstream":     func(r *interpose.Request) { r.Upstream = "billing" },
		"operation":    func(r *interpose.Request) { r.Operation = "" },
		"method":       func(r *interpose.Request) { r.Method = "PUT" },
		"path":         func(r *interpose.Request) { r.URL.Path = "/v1/calendars/c1/events/e1" },
		"header":       func(r *interpose.Request) { r.Header.Set("X-Tenant", "other") },
		"header regex": func(r *interpose.Request) { r.Header.Set("Idempotency-Key", "XYZ") },
		"header gone":  func(r *interpose.Request) { r.Header.Del("X-Tenant") },
		"session":      func(r *interpose.Request) { r.Session = "canceller#0" },
		"unattributed": func(r *interpose.Request) { r.Session = "" },
		"when":         func(r *interpose.Request) { r.Body = []byte(`{"summary":"Haircut"}`) },
	}
	for name, mut := range mutations {
		rq := good()
		mut(rq)
		a, _ := p.Plan(context.Background(), rq)
		if a != nil {
			t.Fatalf("%s: should not match", name)
		}
	}
	// Session by exact key.
	pk := planner(t, 1, mkRule("r", spec.Occurrence{Always: true}, func(r *spec.FaultRule) { r.Match.Session = "booker#1" }))
	if a, _ := pk.Plan(context.Background(), req("booker#1", "GET", "/")); a == nil {
		t.Fatal("exact key")
	}
	if a, _ := pk.Plan(context.Background(), req("booker#10", "GET", "/")); a != nil {
		t.Fatal("key prefix must not match")
	}
}

func TestWhenRuntimeErrorIsNonMatchAndReported(t *testing.T) {
	p := planner(t, 1,
		mkRule("needs-json", spec.Occurrence{Always: true}, func(r *spec.FaultRule) { r.Match.When = `request.json.amount > 100` }),
		mkRule("fallback", spec.Occurrence{Always: true}),
	)
	r := req("a#0", "POST", "/pay")
	r.Body = []byte("not json")
	a, err := p.Plan(context.Background(), r)
	if a == nil || a.Rule != "fallback" {
		t.Fatalf("later rule should fire: %+v", a)
	}
	if err == nil || !strings.Contains(err.Error(), "needs-json") {
		t.Fatalf("eval error not reported: %v", err)
	}
}

func TestCompileErrors(t *testing.T) {
	bad := []spec.FaultRule{
		mkRule("w", spec.Occurrence{Always: true}, func(r *spec.FaultRule) { r.Match.When = `request.nope(` }),
		mkRule("h", spec.Occurrence{Always: true}, func(r *spec.FaultRule) { r.Match.Headers = map[string]string{"x": "~("} }),
		mkRule("p", spec.Occurrence{Always: true}, func(r *spec.FaultRule) { r.Match.Path = "~(" }),
		mkRule("o", spec.Occurrence{Always: true, Nth: 2}),
		mkRule("q", spec.Occurrence{Probability: 1.5}),
	}
	for _, b := range bad {
		if _, err := NewPlanner(trialEnv(1, b)); !errs.Is(err, errs.KindInvalidSpec) {
			t.Fatalf("%s: want invalid spec, got %v", b.Name, err)
		}
	}
}

func TestActionResolution(t *testing.T) {
	cases := []struct {
		a    spec.FaultActionSpec
		want model.FaultAction
	}{
		{spec.FaultActionSpec{Type: spec.FaultError}, model.FaultAction{Status: 503}},
		{spec.FaultActionSpec{Type: spec.FaultThrottle}, model.FaultAction{Status: 429, RetryAfter: time.Second, RetryAfterFormat: "seconds"}},
		{spec.FaultActionSpec{Type: spec.FaultThrottle, Status: 503, RetryAfter: "30s", RetryAfterFormat: "http-date"}, model.FaultAction{Status: 503, RetryAfter: 30 * time.Second, RetryAfterFormat: "http-date"}},
		{spec.FaultActionSpec{Type: spec.FaultTimeout}, model.FaultAction{HoldFor: 60 * time.Second}},
		{spec.FaultActionSpec{Type: spec.FaultUncertain}, model.FaultAction{Mode: "timeout", HoldFor: 60 * time.Second}},
		{spec.FaultActionSpec{Type: spec.FaultUncertain, Mode: "error"}, model.FaultAction{Mode: "error", Status: 504}},
		{spec.FaultActionSpec{Type: spec.FaultMalformed}, model.FaultAction{Mode: "invalid-json"}},
		{spec.FaultActionSpec{Type: spec.FaultTruncate}, model.FaultAction{Bytes: -1}},
		{spec.FaultActionSpec{Type: spec.FaultTruncate, Bytes: 10}, model.FaultAction{Bytes: 10}},
		{spec.FaultActionSpec{Type: spec.FaultStreamCut, Events: 2}, model.FaultAction{Events: 2}},
		{spec.FaultActionSpec{Type: spec.FaultLatency, Delay: "250ms"}, model.FaultAction{Delay: 250 * time.Millisecond, Phase: "request"}},
	}
	for _, tc := range cases {
		p := planner(t, 3, mkRule("r", spec.Occurrence{Always: true}, func(r *spec.FaultRule) { r.Action = tc.a }))
		a, err := p.Plan(context.Background(), req("a#0", "GET", "/"))
		if err != nil {
			t.Fatal(err)
		}
		tc.want.Rule, tc.want.Type, tc.want.Occurrence = "r", tc.a.Type, 1
		if fmt.Sprintf("%+v", *a) != fmt.Sprintf("%+v", tc.want) {
			t.Fatalf("%s:\n got %+v\nwant %+v", tc.a.Type, *a, tc.want)
		}
	}
}

func TestJitterDeterministicAndBounded(t *testing.T) {
	r := mkRule("lat", spec.Occurrence{Always: true}, func(r *spec.FaultRule) {
		r.Action = spec.FaultActionSpec{Type: spec.FaultLatency, Delay: "100ms", Jitter: "50ms", Phase: "response"}
	})
	p1, p2 := planner(t, 99, r), planner(t, 99, r)
	distinct := map[time.Duration]bool{}
	for i := 1; i <= 50; i++ {
		a1, _ := p1.Plan(context.Background(), req("a#0", "GET", "/"))
		a2, _ := p2.Plan(context.Background(), req("a#0", "GET", "/"))
		if a1.Delay != a2.Delay {
			t.Fatal("jitter not deterministic")
		}
		if a1.Delay < 100*time.Millisecond || a1.Delay >= 150*time.Millisecond {
			t.Fatalf("delay out of range: %v", a1.Delay)
		}
		want := 100*time.Millisecond + time.Duration(seed.FaultJitter(99, "lat", "", i)*float64(50*time.Millisecond))
		if a1.Delay != want || a1.Phase != "response" {
			t.Fatalf("delay %v want %v", a1.Delay, want)
		}
		distinct[a1.Delay] = true
	}
	if len(distinct) < 40 {
		t.Fatalf("jitter barely varies: %d distinct", len(distinct))
	}
}

// Probability rules fire at the configured rate: over n independent
// occurrences the count is Binomial(n, p); the check allows 5 standard
// deviations, and runs for several trial seeds.
func TestProbabilityFrequency(t *testing.T) {
	const n = 20000
	for _, prob := range []float64{0.05, 0.3, 0.9} {
		for _, s := range []seed.Seed{1, 0xdeadbeef, 424242} {
			p := planner(t, s, mkRule("r", spec.Occurrence{Probability: prob}))
			fired := 0
			for i := 0; i < n; i++ {
				if a, _ := p.Plan(context.Background(), req("a#0", "GET", "/")); a != nil {
					fired++
				}
			}
			mean, sd := n*prob, math.Sqrt(n*prob*(1-prob))
			if math.Abs(float64(fired)-mean) > 5*sd {
				t.Fatalf("p=%v seed=%v: fired %d, expected %.0f +- %.0f", prob, s, fired, mean, 5*sd)
			}
		}
	}
}

type planReq struct {
	Session string
	Method  string
	Path    string
}

func genRules(t *rapid.T, sessionOnly bool) []spec.FaultRule {
	n := rapid.IntRange(1, 4).Draw(t, "rules")
	var out []spec.FaultRule
	for i := 0; i < n; i++ {
		var occ spec.Occurrence
		switch rapid.IntRange(0, 4).Draw(t, "kind") {
		case 0:
			occ.Nth = rapid.IntRange(1, 5).Draw(t, "nth")
		case 1:
			occ.First = rapid.IntRange(1, 3).Draw(t, "first")
		case 2:
			occ.Every = rapid.IntRange(1, 3).Draw(t, "every")
			occ.Max = rapid.IntRange(0, 3).Draw(t, "max")
		case 3:
			occ.Probability = rapid.Float64Range(0.01, 1).Draw(t, "p")
			occ.Max = rapid.IntRange(0, 3).Draw(t, "max")
		case 4:
			occ.Always = true
			occ.Max = rapid.IntRange(0, 3).Draw(t, "max")
		}
		r := mkRule(fmt.Sprintf("r%d", i), occ)
		if sessionOnly || rapid.Bool().Draw(t, "sessionScope") {
			r.Scope = spec.ScopeSession
		}
		r.Match.Method = rapid.SampledFrom([]string{"", "GET", "POST"}).Draw(t, "method")
		r.Match.Path = rapid.SampledFrom([]string{"", "/a", "/b/*"}).Draw(t, "path")
		r.Action = spec.FaultActionSpec{Type: spec.FaultLatency, Delay: "1ms", Jitter: "10ms"}
		out = append(out, r)
	}
	return out
}

func genReqs(t *rapid.T) []planReq {
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) planReq {
		return planReq{
			Session: rapid.SampledFrom([]string{"a#0", "a#1", "b#0"}).Draw(t, "s"),
			Method:  rapid.SampledFrom([]string{"GET", "POST"}).Draw(t, "m"),
			Path:    rapid.SampledFrom([]string{"/a", "/b/1", "/c"}).Draw(t, "p"),
		}
	}), 0, 40).Draw(t, "reqs")
}

func decide(p *Planner, rs []planReq) []string {
	out := make([]string, len(rs))
	for i, r := range rs {
		a, _ := p.Plan(context.Background(), req(r.Session, r.Method, r.Path))
		if a != nil {
			out[i] = fmt.Sprintf("%s/%d/%d", a.Rule, a.Occurrence, a.Delay)
		}
	}
	return out
}

// Property: the same trial seed and request order yield identical decisions
// (including resolved jitter).
func TestPropertyDeterministic(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := seed.Seed(rapid.Uint64().Draw(t, "seed"))
		rules := genRules(t, false)
		rs := genReqs(t)
		p1, err := NewPlanner(trialEnv(s, rules...))
		if err != nil {
			t.Fatal(err)
		}
		p2, _ := NewPlanner(trialEnv(s, rules...))
		d1, d2 := decide(p1.(*Planner), rs), decide(p2.(*Planner), rs)
		if strings.Join(d1, ",") != strings.Join(d2, ",") {
			t.Fatalf("nondeterministic:\n%v\n%v", d1, d2)
		}
	})
}

// Property: with session-scoped rules only, each session's decisions depend
// only on its own request order, not on how sessions interleave.
func TestPropertySessionScopeInterleavingIndependent(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := seed.Seed(rapid.Uint64().Draw(t, "seed"))
		rules := genRules(t, true)
		rs := genReqs(t)
		// A different interleaving that preserves each session's order:
		// stable sort by session.
		sorted := append([]planReq(nil), rs...)
		idx := make([]int, len(rs))
		for i := range idx {
			idx[i] = i
		}
		for i := 1; i < len(sorted); i++ {
			for j := i; j > 0 && sorted[j].Session < sorted[j-1].Session; j-- {
				sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
				idx[j], idx[j-1] = idx[j-1], idx[j]
			}
		}
		p1, _ := NewPlanner(trialEnv(s, rules...))
		p2, _ := NewPlanner(trialEnv(s, rules...))
		d1, d2 := decide(p1.(*Planner), rs), decide(p2.(*Planner), sorted)
		for k, orig := range idx {
			if d1[orig] != d2[k] {
				t.Fatalf("request %d (%+v): %q vs %q", orig, rs[orig], d1[orig], d2[k])
			}
		}
	})
}

func TestConcurrentPlanCountsEveryRequest(t *testing.T) {
	p := planner(t, 5, mkRule("r", spec.Occurrence{Every: 10}))
	var wg sync.WaitGroup
	var mu sync.Mutex
	fired := 0
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 125; i++ {
				if a, _ := p.Plan(context.Background(), req(fmt.Sprintf("s#%d", g), "GET", "/")); a != nil {
					mu.Lock()
					fired++
					mu.Unlock()
				}
			}
		}(g)
	}
	wg.Wait()
	if fired != 100 {
		t.Fatalf("1000 requests, every 10th: fired %d", fired)
	}
}

func TestRequestValueShape(t *testing.T) {
	u, _ := url.Parse("/p?a=1&a=2&b=x")
	v := RequestValue(&interpose.Request{Method: "GET", URL: u, Header: http.Header{"X-A": {"1", "2"}}, Body: []byte(`{"n":3}`)})
	if v["query"].(map[string]any)["a"] != "1" || v["headers"].(map[string]any)["x-a"] != "1, 2" || v["json"].(map[string]any)["n"] != int64(3) {
		t.Fatalf("%+v", v)
	}
}
