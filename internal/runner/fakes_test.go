package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/testkit"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// This file holds the in-test fakes for every core.Components field. They
// implement the contracts faithfully enough for the runner's invariants to
// be observable (events journaled by the right party, blobs stored, the
// scheduler told about sessions) and nothing more.

// callLog records component calls in order.
type callLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *callLog) add(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, fmt.Sprintf(format, args...))
}

func (l *callLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

func (l *callLog) count(prefix string) int {
	n := 0
	for _, c := range l.all() {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

// sessionScript drives one session in place of a real agent.
type sessionScript func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error)

// harness wires fakes into core.Components.
type harness struct {
	t     *testing.T
	cal   *testkit.Calendar
	log   *callLog
	env   *spec.Environment
	clock *testkit.FakeClock

	guardErr error
	script   atomic.Pointer[sessionScript]
	// asserts maps an assertion name to its predicate.
	asserts   map[string]func(*core.EvalInput) (bool, error)
	findings  func(*core.EvalInput) []model.Finding
	extractor core.Extractor
	faults    func(*core.TrialEnv) (interpose.FaultPlanner, error)
	explore   core.NextSchedule
	telemetry *fakeTelemetry
	// secrets are the values the secret provider resolves; every lookup
	// is recorded in lookups.
	secrets map[string]string

	mu         sync.Mutex
	lookups    []string
	targetEnvs []*spec.Environment // environment each target was built for
	exBuilds   int                 // extractor factory calls
	forced     map[int][]string    // trial index -> forced prefix given to the scheduler factory
	rules      []*fakeRule
	sessions   []sessionSeen
	replayers  []*fakeReplayer
	systemsOpn int
	systemsCls int
	inflight   int
	maxInfl    int
}

type sessionSeen struct {
	Index int
	Mode  model.RunMode
	Key   string
	Env   map[string]string
	Now   time.Time
	Input map[string]any
}

const envTemplate = `apiVersion: crucible/v1alpha1
kind: Environment
metadata: {name: test}
spec:
  designation: test
  upstreams:
    - name: calendar
      url: %s
      inject: {env: [CALENDAR_URL]}
  target:
    http: {url: "http://127.0.0.1:9/agent"}
  vars: {region: test-region}
%s`

func newHarness(t *testing.T) *harness {
	return newHarnessEnv(t, "")
}

func newHarnessEnv(t *testing.T, extraEnv string) *harness {
	t.Helper()
	h := &harness{
		t: t, cal: testkit.NewCalendar(t, testkit.CalendarOptions{}), log: &callLog{},
		clock:   testkit.NewFakeClock(time.Date(2026, 12, 10, 16, 19, 0, 0, time.UTC)),
		asserts: map[string]func(*core.EvalInput) (bool, error){}, forced: map[int][]string{},
	}
	env, err := spec.ParseEnvironment("environments/test.yaml", []byte(fmt.Sprintf(envTemplate, h.cal.URL(), extraEnv)))
	if err != nil {
		t.Fatal(err)
	}
	h.env = env
	h.setScript(bookScript)
	h.asserts["one-event"] = func(in *core.EvalInput) (bool, error) {
		return len(in.Deltas["events"].Added) == 1, nil
	}
	return h
}

func (h *harness) setScript(s sessionScript) { h.script.Store(&s) }

func (h *harness) scenario(yaml string) *spec.Scenario {
	h.t.Helper()
	sc, err := spec.ParseScenario("scenarios/x.yaml", []byte(yaml), nil)
	if err != nil {
		h.t.Fatal(err)
	}
	return sc
}

func (h *harness) bundle(scs ...*spec.Scenario) *spec.Bundle {
	h.t.Helper()
	b, err := spec.NewBundle(h.env, scs, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	return b
}

func (h *harness) runner(opts Options) *Runner {
	h.t.Helper()
	if opts.Clock == nil {
		opts.Clock = h.clock
	}
	if opts.TempDir == "" {
		opts.TempDir = h.t.TempDir()
	}
	r, err := New(h.components(), opts)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { r.Close(context.Background()) })
	return r
}

func (h *harness) components() core.Components {
	c := core.Components{
		Guard: guardFunc(func(_ context.Context, req core.GuardRequest) error {
			h.log.add("guard %s", req.Mode)
			return h.guardErr
		}),
		Secrets: secret.Env{Lookup: func(name string) (string, bool) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.lookups = append(h.lookups, name)
			v, ok := h.secrets[name]
			return v, ok
		}},
		// Like redact.New, the redactor resolves every secret reference
		// the environment may carry (failures are ignored here: only the
		// lookups matter to the tests).
		Redactors: func(ctx context.Context, env *spec.Environment, _ *spec.Project, p secret.Provider, _ []byte) (journal.Redactor, error) {
			h.log.add("redactor")
			if p != nil {
				fields := []map[string]string{}
				for _, u := range env.Spec.Upstreams {
					fields = append(fields, u.Headers)
				}
				for _, d := range env.Spec.Databases {
					fields = append(fields, map[string]string{"dsn": d.DSN})
				}
				if t := env.Spec.Target.HTTP; t != nil {
					fields = append(fields, t.Headers)
				}
				if t := env.Spec.Target.Subprocess; t != nil {
					fields = append(fields, t.Env)
				}
				for _, pl := range env.Spec.Plugins {
					fields = append(fields, pl.Env)
				}
				for _, f := range fields {
					_, _ = secret.ExpandMap(ctx, p, f)
				}
			}
			return testkit.NopRedactor{}, nil
		},
		Proxies: func(_ context.Context, cfg interpose.SetConfig) (interpose.Set, error) {
			h.log.add("proxies")
			return newFakeSet(cfg), nil
		},
		Forwarders: func(up *spec.Upstream) (interpose.Forwarder, error) {
			h.log.add("forwarder %s", up.Name)
			return &liveForwarder{base: up.URL}, nil
		},
		Faults: func(trial *core.TrialEnv) (interpose.FaultPlanner, error) {
			if h.faults != nil {
				return h.faults(trial)
			}
			return nil, nil
		},
		Schedulers: func(trial *core.TrialEnv, forced []string) (interpose.Scheduler, error) {
			h.mu.Lock()
			h.forced[trial.Index] = append([]string(nil), forced...)
			h.mu.Unlock()
			c := trial.Scenario.Spec.Concurrency
			if c == nil || c.Strategy == spec.StrategyNone {
				return nil, nil
			}
			return &fakeScheduler{strategy: c.Strategy, forced: forced}, nil
		},
		Explore: func(prev *model.ScheduleInfo) ([]string, bool) {
			if h.explore != nil {
				return h.explore(prev)
			}
			return nil, prev == nil
		},
		Replays: func(_ context.Context, trial *core.TrialEnv, rec *core.Recording) (core.Replayer, error) {
			h.log.add("replayer %d", trial.Index)
			rp, err := newFakeReplayer(trial, rec)
			if err != nil {
				return nil, err
			}
			h.mu.Lock()
			h.replayers = append(h.replayers, rp)
			h.mu.Unlock()
			return rp, nil
		},
		Targets: func(_ context.Context, trial *core.TrialEnv) (core.Target, error) {
			h.mu.Lock()
			h.targetEnvs = append(h.targetEnvs, trial.Env)
			h.mu.Unlock()
			return &scriptedTarget{h: h, trial: trial}, nil
		},
		Systems: func(context.Context, *spec.Environment, secret.Provider) (core.Systems, error) {
			h.mu.Lock()
			h.systemsOpn++
			h.mu.Unlock()
			h.log.add("systems")
			return &fakeSystems{h: h}, nil
		},
		Plugins: func(*spec.Environment, secret.Provider) (core.PluginHost, error) {
			return nil, errs.New(errs.KindConfig, "test.plugins", "no plugins in tests")
		},
		Extractors: func(c *spec.ClaimSpec, _ secret.Provider) (core.Extractor, error) {
			h.mu.Lock()
			h.exBuilds++
			h.mu.Unlock()
			if c.Source == spec.ClaimsStructured {
				return nil, nil
			}
			return h.extractor, nil
		},
		Evaluators: func(sc *spec.Scenario) (core.Evaluator, error) { return &fakeEvaluator{h: h, sc: sc}, nil },
		Analyzers: func(*spec.Scenario) ([]core.Analyzer, error) {
			return []core.Analyzer{fakeAnalyzer{h: h}}, nil
		},
		StoppingRules: func(t *spec.Trials) (core.StoppingRule, error) {
			r := newFakeRule(t)
			h.mu.Lock()
			h.rules = append(h.rules, r)
			h.mu.Unlock()
			return r, nil
		},
	}
	if h.telemetry != nil {
		c.Telemetry = func(context.Context, *spec.Environment) (core.Telemetry, error) { return h.telemetry, nil }
	}
	return c
}

type guardFunc func(context.Context, core.GuardRequest) error

func (f guardFunc) Authorize(ctx context.Context, req core.GuardRequest) error { return f(ctx, req) }

// bookScript books one event on the calendar named by the session input,
// reports a structured claim through the sink and returns its output.
func bookScript(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
	cal, _ := s.Input["calendar"].(string)
	body := `{"summary":"sync","start":"2027-03-01T15:00:00Z","end":"2027-03-01T15:30:00Z"}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.Upstreams["calendar"]+"/v1/calendars/"+cal+"/events", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", s.Key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return &model.SessionOutcome{Status: model.SessionFailed, Error: err.Error()}, nil
	}
	defer resp.Body.Close()
	var ev struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&ev)
	if resp.StatusCode != http.StatusCreated {
		return &model.SessionOutcome{Status: model.SessionFailed, Error: resp.Status}, nil
	}
	claim := model.Claim{Outcome: model.ClaimSuccess, Final: true, Summary: "booked",
		Effects: []model.ClaimedEffect{{Kind: "create", Resource: "event", ID: ev.ID}}}
	if err := s.Claims.Claim(ctx, claim); err != nil {
		return nil, err
	}
	out, _ := json.Marshal(map[string]any{"booked": ev.ID})
	return &model.SessionOutcome{Status: model.SessionCompleted, Output: out, Claims: []model.Claim{claim}}, nil
}

// scriptedTarget runs the harness script for every session.
type scriptedTarget struct {
	h     *harness
	trial *core.TrialEnv
}

func (t *scriptedTarget) RunSession(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
	h := t.h
	h.mu.Lock()
	h.sessions = append(h.sessions, sessionSeen{Index: t.trial.Index, Mode: t.trial.Mode, Key: s.Key, Env: s.Env, Now: s.Now, Input: s.Input})
	h.inflight++
	h.maxInfl = max(h.maxInfl, h.inflight)
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.inflight--
		h.mu.Unlock()
	}()
	h.log.add("session %d %s", t.trial.Index, s.Key)
	return (*h.script.Load())(ctx, s)
}

func (t *scriptedTarget) Close(context.Context) error { return nil }

// liveForwarder forwards to the real upstream over HTTP.
type liveForwarder struct{ base string }

func (f *liveForwarder) Forward(ctx context.Context, r *interpose.Request) (*interpose.Response, error) {
	u := f.base + r.URL.Path
	if r.URL.RawQuery != "" {
		u += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, u, bytes.NewReader(r.Body))
	if err != nil {
		return nil, err
	}
	req.Header = r.Header.Clone()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	return &interpose.Response{Status: resp.StatusCode, Header: resp.Header, Body: resp.Body}, nil
}

// fakeSet is a pass-through proxy: one listener per (session, upstream)
// following the 7-step pipeline contract (attribution, http.request, hold,
// plan, forward, deliver and http.response, Done), without fault execution
// beyond synthesized errors.
type fakeSet struct {
	cfg      interpose.SetConfig
	servers  map[string]*httptest.Server
	exchange atomic.Uint64
	inflight atomic.Int64

	mu     sync.Mutex
	seqs   map[string]int
	traces map[string]string
}

func newFakeSet(cfg interpose.SetConfig) *fakeSet {
	s := &fakeSet{cfg: cfg, servers: map[string]*httptest.Server{}, seqs: map[string]int{}, traces: map[string]string{}}
	for _, sess := range cfg.Sessions {
		for _, b := range cfg.Upstreams {
			s.servers[sess+"|"+b.Spec.Name] = httptest.NewServer(s.handler(sess, b))
		}
	}
	return s
}

func (s *fakeSet) BaseURL(session, upstream string) (string, error) {
	srv, ok := s.servers[session+"|"+upstream]
	if !ok {
		return "", fmt.Errorf("no listener for %s/%s", session, upstream)
	}
	return srv.URL, nil
}

func (s *fakeSet) RegisterTrace(session, traceID string) {
	s.mu.Lock()
	s.traces[traceID] = session
	s.mu.Unlock()
}

func (s *fakeSet) InFlight() int { return int(s.inflight.Load()) }

func (s *fakeSet) Quiesce(ctx context.Context) error {
	for s.inflight.Load() > 0 {
		if !sleep(ctx, time.Millisecond) {
			return ctx.Err()
		}
	}
	return nil
}

func (s *fakeSet) Close(context.Context) error {
	for _, srv := range s.servers {
		srv.CloseClientConnections()
		srv.Close()
	}
	return nil
}

func (s *fakeSet) body(ctx context.Context, ct string, b []byte) *journal.Body {
	if len(b) == 0 {
		return nil
	}
	d, err := s.cfg.Blobs.Put(ctx, b)
	if err != nil {
		return nil
	}
	return &journal.Body{Digest: d, Size: int64(len(b)), ContentType: ct}
}

func (s *fakeSet) handler(session string, b interpose.UpstreamBinding) http.HandlerFunc {
	up := b.Spec.Name
	return func(w http.ResponseWriter, r *http.Request) {
		s.inflight.Add(1)
		defer s.inflight.Add(-1)
		ctx := r.Context()
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		seq := s.seqs[session+"|"+up]
		s.seqs[session+"|"+up] = seq + 1
		s.mu.Unlock()
		req := &interpose.Request{Exchange: s.exchange.Add(1), Session: session, Upstream: up, Method: r.Method,
			URL: &url.URL{Path: r.URL.Path, RawQuery: r.URL.RawQuery}, Header: r.Header.Clone(), Body: body, SessionSeq: seq, Arrived: time.Now()}
		ev := func(e journal.Event) {
			e.Session, e.Upstream, e.Exchange = session, up, req.Exchange
			s.cfg.Journal.Append(ctx, e)
		}
		ev(journal.Event{Kind: journal.KindHTTPRequest, Request: &journal.HTTPRequest{Method: r.Method, Path: r.URL.Path, RawQuery: r.URL.RawQuery,
			Header: s.cfg.Redactor.Header(r.Header), Body: s.body(ctx, r.Header.Get("Content-Type"), body), SessionSeq: seq, Attribution: "listener"}})
		if sc := s.cfg.Scheduler; sc != nil {
			defer sc.Done(req)
			if sc.Controls(req) {
				if err := sc.Hold(ctx, req); err != nil {
					ev(journal.Event{Kind: journal.KindHTTPResponse, Response: &journal.HTTPResponse{Delivery: journal.DeliveryClientGone}})
					return
				}
			}
		}
		var action *model.FaultAction
		if s.cfg.Faults != nil {
			action, _ = s.cfg.Faults.Plan(ctx, req)
			if action != nil {
				a := *action
				ev(journal.Event{Kind: journal.KindFault, Fault: &a})
			}
		}
		if action != nil && !action.Forwards() {
			w.WriteHeader(action.Status)
			ev(journal.Event{Kind: journal.KindHTTPResponse, Response: &journal.HTTPResponse{Delivery: journal.DeliverySynthesized,
				ClientStatus: action.Status, Fault: action.Rule, FaultType: action.Type}})
			return
		}
		resp, err := b.Forwarder.Forward(ctx, req)
		if err != nil {
			delivery := journal.DeliveryProxyError
			if errs.Is(err, errs.KindDivergence) {
				delivery = journal.DeliveryDivergence
				w.Header().Set(interpose.HeaderDivergence, "1")
				if s.cfg.OnDivergence != nil {
					s.cfg.OnDivergence(err)
				}
			}
			w.WriteHeader(http.StatusBadGateway)
			ev(journal.Event{Kind: journal.KindHTTPResponse, Response: &journal.HTTPResponse{Delivery: delivery, ClientStatus: http.StatusBadGateway, UpstreamError: err.Error()}})
			return
		}
		rb, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.Header().Set(interpose.HeaderExchange, fmt.Sprint(req.Exchange))
		w.WriteHeader(resp.Status)
		w.Write(rb)
		ev(journal.Event{Kind: journal.KindHTTPResponse, Response: &journal.HTTPResponse{Forwarded: true, UpstreamStatus: resp.Status,
			UpstreamHeader: resp.Header, UpstreamBody: s.body(ctx, resp.Header.Get("Content-Type"), rb), Delivery: journal.DeliveryDelivered,
			ClientStatus: resp.Status, Replayed: resp.Replayed}})
	}
}

// fakeScheduler controls nothing; its schedule is the forced prefix (or one
// canonical choice per session when none is forced), which is what the
// runner records and what exploration and replay feed back.
type fakeScheduler struct {
	strategy spec.Strategy
	forced   []string

	mu       sync.Mutex
	sessions []string
}

func (s *fakeScheduler) SessionStarted(k string) {
	s.mu.Lock()
	s.sessions = append(s.sessions, k)
	s.mu.Unlock()
}
func (s *fakeScheduler) SessionFinished(string)                         {}
func (s *fakeScheduler) Controls(*interpose.Request) bool               { return false }
func (s *fakeScheduler) Hold(context.Context, *interpose.Request) error { return nil }
func (s *fakeScheduler) Done(*interpose.Request)                        {}
func (s *fakeScheduler) Info() *model.ScheduleInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	choices := append([]string(nil), s.forced...)
	if len(choices) == 0 {
		for _, k := range s.sessions {
			choices = append(choices, k+"@calendar:0")
		}
	}
	return &model.ScheduleInfo{Strategy: s.strategy, Choices: choices, Prefix: s.forced, Reproducible: true}
}

// fakeSystems probes and prepares the calendar directly (not through the
// proxy), templating paths with the trial vars like the real drivers.
type fakeSystems struct{ h *harness }

func (s *fakeSystems) Prober(p *spec.Probe) (core.Prober, error) {
	if p.HTTP == nil {
		return nil, errs.New(errs.KindConfig, "test.probe", "only http probes are faked")
	}
	return &fakeProber{h: s.h, p: p}, nil
}
func (s *fakeSystems) Steps() core.StepRunner { return fakeSteps{h: s.h} }
func (s *fakeSystems) Close() error {
	s.h.mu.Lock()
	s.h.systemsCls++
	s.h.mu.Unlock()
	return nil
}

func upstreamURL(env *spec.Environment, name string) string {
	up, _ := env.Upstream(name)
	return up.URL
}

type fakeProber struct {
	h *harness
	p *spec.Probe
}

func (p *fakeProber) Name() string { return p.p.Name }

func (p *fakeProber) Snapshot(ctx context.Context, trial *core.TrialEnv, phase state.Phase) (state.Snapshot, error) {
	p.h.log.add("probe %s %s", p.p.Name, phase)
	path, err := tmpl.Expand(p.p.HTTP.Path, trial.Vars)
	if err != nil {
		return state.Snapshot{}, err
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, upstreamURL(trial.Env, p.p.HTTP.Upstream)+path, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return state.Snapshot{}, errs.Wrap(errs.KindProbe, "test.probe", err, "request")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return state.Snapshot{}, errs.Newf(errs.KindProbe, "test.probe", "probe %s: status %d", p.p.Name, resp.StatusCode)
	}
	var body struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return state.Snapshot{}, err
	}
	rows := []state.Row{}
	for _, it := range body.Items {
		rows = append(rows, state.Row(it))
	}
	return state.Snapshot{Probe: p.p.Name, Phase: phase, Key: p.p.Key, Rows: rows}, nil
}

type fakeSteps struct{ h *harness }

func (s fakeSteps) Run(ctx context.Context, trial *core.TrialEnv, phase string, st *spec.Step) error {
	s.h.log.add("step %s %s", phase, st.Name)
	start := time.Now()
	err := func() error {
		if st.HTTP == nil {
			return errs.New(errs.KindConfig, "test.step", "only http steps are faked")
		}
		path, err := tmpl.Expand(st.HTTP.Path, trial.Vars)
		if err != nil {
			return err
		}
		req, _ := http.NewRequestWithContext(ctx, st.HTTP.Method, upstreamURL(trial.Env, st.HTTP.Upstream)+path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
		ok := resp.StatusCode/100 == 2
		if len(st.HTTP.ExpectStatus) > 0 {
			ok = slices.Contains(st.HTTP.ExpectStatus, resp.StatusCode)
		}
		if !ok {
			return errs.Newf(errs.KindProbe, "test.step", "%s %s: status %d", st.HTTP.Method, path, resp.StatusCode)
		}
		return nil
	}()
	detail := ""
	if err != nil {
		detail = err.Error()
	}
	trial.Journal.Append(ctx, journal.Event{Kind: journal.KindStep, Step: &journal.Step{Name: st.Name, Phase: phase, Kind: "http",
		OK: err == nil, Detail: detail, Duration: int64(time.Since(start))}})
	return err
}

// fakeEvaluator evaluates each assertion with the harness predicate of the
// same name.
type fakeEvaluator struct {
	h  *harness
	sc *spec.Scenario
}

func (e *fakeEvaluator) Evaluate(_ context.Context, in *core.EvalInput) ([]model.AssertionResult, error) {
	var out []model.AssertionResult
	for _, a := range e.sc.Spec.Assertions {
		pred, ok := e.h.asserts[a.Name]
		if !ok {
			return nil, fmt.Errorf("no predicate for assertion %s", a.Name)
		}
		r := model.AssertionResult{Name: a.Name, Scope: string(a.Scope), Severity: a.Severity, Message: a.Message}
		passed, err := pred(in)
		r.Passed = passed && err == nil
		if err != nil {
			r.Error = err.Error()
		}
		out = append(out, r)
	}
	return out, nil
}

type fakeAnalyzer struct{ h *harness }

func (fakeAnalyzer) Name() string { return "fake-analyzer" }
func (a fakeAnalyzer) Analyze(_ context.Context, in *core.EvalInput) ([]model.Finding, error) {
	if a.h.findings == nil {
		return nil, nil
	}
	return a.h.findings(in), nil
}

// fakeRule is a truncated SPRT (as stats.SPRT) or, without
// trials.sequential, a fixed-count rule. It records the outcomes it was fed.
type fakeRule struct {
	mu       sync.Mutex
	count    int
	seq      *spec.Sequential
	llr      float64
	n        int
	d        core.Decision
	observed []bool
}

func newFakeRule(t *spec.Trials) *fakeRule {
	return &fakeRule{count: t.Count, seq: t.Sequential, d: core.Continue}
}

func (r *fakeRule) Observe(pass bool) core.Decision {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.d != core.Continue {
		return r.d
	}
	r.n++
	r.observed = append(r.observed, pass)
	if q := r.seq; q != nil {
		if pass {
			r.llr += math.Log(q.P1 / q.P0)
		} else {
			r.llr += math.Log((1 - q.P1) / (1 - q.P0))
		}
		if r.n >= q.MinTrials {
			switch {
			case r.llr <= math.Log(q.Beta/(1-q.Alpha)):
				r.d = core.Accept
			case r.llr >= math.Log((1-q.Beta)/q.Alpha):
				r.d = core.Reject
			}
		}
	}
	if r.d == core.Continue && r.n >= r.count {
		r.d = core.Exhausted
	}
	return r.d
}

func (r *fakeRule) Decision() core.Decision {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.d
}

func (r *fakeRule) Observed() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

func (r *fakeRule) outcomes() []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]bool(nil), r.observed...)
}

// fakeReplayer serves a recording: responses by (session, upstream,
// sessionSeq) with method and path matching, recorded schedule and
// snapshots, and missing-request reporting.
type fakeReplayer struct {
	trial    *core.TrialEnv
	rec      *core.Recording
	recorded map[string]recordedExchange

	mu        sync.Mutex
	used      map[string]bool
	divs      []journal.Divergence
	snapshots []string
}

type recordedExchange struct {
	method, path string
	status       int
	header       http.Header
	body         []byte
	exchange     uint64
	seq          int
}

func rkey(session, upstream string, seq int) string {
	return fmt.Sprintf("%s|%s|%d", session, upstream, seq)
}

func newFakeReplayer(trial *core.TrialEnv, rec *core.Recording) (*fakeReplayer, error) {
	rp := &fakeReplayer{trial: trial, rec: rec, recorded: map[string]recordedExchange{}, used: map[string]bool{}}
	byID := map[uint64]string{}
	for _, e := range rec.Events {
		switch e.Kind {
		case journal.KindHTTPRequest:
			k := rkey(e.Session, e.Upstream, e.Request.SessionSeq)
			rp.recorded[k] = recordedExchange{method: e.Request.Method, path: e.Request.Path, exchange: e.Exchange, seq: e.Request.SessionSeq}
			byID[e.Exchange] = k
		case journal.KindHTTPResponse:
			k := byID[e.Exchange]
			rx := rp.recorded[k]
			rx.status, rx.header = e.Response.UpstreamStatus, e.Response.UpstreamHeader
			if b := e.Response.UpstreamBody; b != nil {
				data, err := rec.Blobs.Get(context.Background(), b.Digest)
				if err != nil {
					return nil, err
				}
				rx.body = data
			}
			rp.recorded[k] = rx
		}
	}
	return rp, nil
}

func (rp *fakeReplayer) diverge(ctx context.Context, d journal.Divergence, session, upstream string, exchange uint64) {
	rp.mu.Lock()
	rp.divs = append(rp.divs, d)
	rp.mu.Unlock()
	rp.trial.Journal.Append(ctx, journal.Event{Kind: journal.KindDivergence, Session: session, Upstream: upstream, Exchange: exchange, Divergence: &d})
}

func (rp *fakeReplayer) Forwarder(upstream string) interpose.Forwarder {
	return forwarderFunc(func(ctx context.Context, r *interpose.Request) (*interpose.Response, error) {
		k := rkey(r.Session, upstream, r.SessionSeq)
		rx, ok := rp.recorded[k]
		if !ok || rx.method != r.Method || rx.path != r.URL.Path {
			d := journal.Divergence{Kind: journal.DivergenceUnexpected, RecordedExchange: rx.exchange,
				Diffs:   []journal.FieldDiff{{Field: "path", Recorded: rx.path, Live: r.URL.Path}},
				Message: fmt.Sprintf("unexpected %s %s from %s", r.Method, r.URL.Path, r.Session)}
			rp.diverge(ctx, d, r.Session, upstream, r.Exchange)
			return nil, errs.New(errs.KindDivergence, "test.replay", d.Message)
		}
		rp.mu.Lock()
		rp.used[k] = true
		rp.mu.Unlock()
		return &interpose.Response{Status: rx.status, Header: rx.header.Clone(), Body: io.NopCloser(bytes.NewReader(rx.body)), Replayed: true}, nil
	})
}

func (rp *fakeReplayer) Faults() interpose.FaultPlanner { return nil }

func (rp *fakeReplayer) Schedule() []string {
	if rp.rec.Result.Schedule == nil {
		return nil
	}
	return rp.rec.Result.Schedule.Choices
}

func (rp *fakeReplayer) Snapshot(probe string, phase state.Phase) (state.Snapshot, bool) {
	rp.mu.Lock()
	rp.snapshots = append(rp.snapshots, probe+"/"+string(phase))
	rp.mu.Unlock()
	for _, e := range rp.rec.Events {
		if e.Kind != journal.KindSnapshot || e.Snapshot.Probe != probe || e.Snapshot.Phase != phase {
			continue
		}
		data, err := rp.rec.Blobs.Get(context.Background(), e.Snapshot.Rows.Digest)
		if err != nil {
			return state.Snapshot{}, false
		}
		var rows []state.Row
		if err := json.Unmarshal(data, &rows); err != nil {
			return state.Snapshot{}, false
		}
		return state.Snapshot{Probe: probe, Phase: phase, Key: e.Snapshot.Key, Rows: rows}, true
	}
	return state.Snapshot{}, false
}

func (rp *fakeReplayer) Finish(ctx context.Context) ([]journal.Divergence, error) {
	for k, rx := range rp.recorded {
		rp.mu.Lock()
		used := rp.used[k]
		rp.mu.Unlock()
		if !used {
			parts := strings.SplitN(k, "|", 3)
			rp.diverge(ctx, journal.Divergence{Kind: journal.DivergenceMissing, RecordedExchange: rx.exchange, RecordedSeq: rx.seq,
				Message: "recorded " + rx.method + " " + rx.path + " was never requested"}, parts[0], parts[1], 0)
		}
	}
	rp.mu.Lock()
	defer rp.mu.Unlock()
	return append([]journal.Divergence(nil), rp.divs...), nil
}

type forwarderFunc func(context.Context, *interpose.Request) (*interpose.Response, error)

func (f forwarderFunc) Forward(ctx context.Context, r *interpose.Request) (*interpose.Response, error) {
	return f(ctx, r)
}

// fakeTelemetry records routes.
type fakeTelemetry struct {
	mu     sync.Mutex
	routes map[string]string
	// redacted records, per trace id, whether a redactor was supplied:
	// spans must never be journaled unredacted.
	redacted map[string]bool
	removed  int
	closed   bool
}

func (f *fakeTelemetry) Endpoint() string { return "http://127.0.0.1:4318" }
func (f *fakeTelemetry) Route(traceID, session string, _ journal.Sink, red journal.Redactor) func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.routes == nil {
		f.routes = map[string]string{}
		f.redacted = map[string]bool{}
	}
	f.routes[traceID] = session
	f.redacted[traceID] = red != nil
	return func() {
		f.mu.Lock()
		f.removed++
		f.mu.Unlock()
	}
}
func (f *fakeTelemetry) Close(context.Context) error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}

// failingExtractor fails every extraction.
type failingExtractor struct{}

func (failingExtractor) Extract(context.Context, *core.TrialEnv, *model.SessionOutcome) ([]model.Claim, error) {
	return nil, fmt.Errorf("extractor unavailable")
}
