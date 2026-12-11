package dist

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store/migrate"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// --- specification fixtures -------------------------------------------------

type envOpts struct {
	name    string
	key     string
	maxConc int
}

func envDoc(o envOpts) string {
	if o.name == "" {
		o.name = "ci"
	}
	var limits string
	if o.key != "" || o.maxConc > 0 {
		limits = "  limits:\n"
		if o.key != "" {
			limits += "    concurrencyKey: " + o.key + "\n"
		}
		if o.maxConc > 0 {
			limits += fmt.Sprintf("    maxConcurrentTrials: %d\n", o.maxConc)
		}
	}
	return fmt.Sprintf(`apiVersion: crucible/v1alpha1
kind: Environment
metadata:
  name: %s
spec:
  designation: test
  upstreams:
    - name: calendar
      url: http://127.0.0.1:18250
  target:
    http:
      url: http://127.0.0.1:18251/run
%s`, o.name, limits)
}

type scenarioOpts struct {
	name       string
	count      int
	sequential bool
	exhaustive bool
	maxSched   int
	// maxErrors, when non-nil, sets trials.maxErrors (default 3).
	maxErrors *int
	// seed, when set, pins trials.seed.
	seed string
}

func scenarioDoc(o scenarioOpts) string {
	var b strings.Builder
	fmt.Fprintf(&b, `apiVersion: crucible/v1alpha1
kind: Scenario
metadata:
  name: %s
spec:
  upstreams: [calendar]
  sessions:
    - name: booker
      replicas: 2
`, o.name)
	if o.exhaustive {
		b.WriteString("  concurrency:\n    strategy: exhaustive\n")
		if o.maxSched > 0 {
			fmt.Fprintf(&b, "    maxSchedules: %d\n", o.maxSched)
		}
	}
	fmt.Fprintf(&b, "  trials:\n    count: %d\n", o.count)
	if o.maxErrors != nil {
		fmt.Fprintf(&b, "    maxErrors: %d\n", *o.maxErrors)
	}
	if o.seed != "" {
		fmt.Fprintf(&b, "    seed: %q\n", o.seed)
	}
	if o.sequential {
		b.WriteString("    sequential:\n      p0: 0.95\n      p1: 0.6\n      alpha: 0.05\n      beta: 0.1\n      minTrials: 5\n")
	}
	return b.String()
}

func makeBundle(t testing.TB, env envOpts, scenarios ...scenarioOpts) spec.Bundle {
	t.Helper()
	e, err := spec.ParseEnvironment("env.yaml", []byte(envDoc(env)))
	if err != nil {
		t.Fatalf("environment fixture: %v", err)
	}
	var ss []*spec.Scenario
	for _, o := range scenarios {
		s, err := spec.ParseScenario(o.name+".yaml", []byte(scenarioDoc(o)), nil)
		if err != nil {
			t.Fatalf("scenario fixture %s: %v", o.name, err)
		}
		ss = append(ss, s)
	}
	b, err := spec.NewBundle(e, ss, nil)
	if err != nil {
		t.Fatal(err)
	}
	return *b
}

// --- test doubles -----------------------------------------------------------

// recordingGuard is a test double for core.Guard.
type recordingGuard struct {
	mu     sync.Mutex
	calls  []core.GuardRequest
	refuse bool
}

func (g *recordingGuard) Authorize(_ context.Context, req core.GuardRequest) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = append(g.calls, req)
	if g.refuse {
		return errs.New(errs.KindGuard, "test.guard", "environment refused by the test guard")
	}
	return nil
}

// testRule is a test-only stopping rule with the contract of
// core.StoppingRule: a truncated SPRT when trials.sequential is set,
// otherwise a fixed count. It is deliberately independent of the
// production statistics package.
type testRule struct {
	seq            *spec.Sequential
	count          int
	passes, fails  int
	decision       core.Decision
	lower, upper   float64
	llrPass, llrFl float64
}

func testRules(t *spec.Trials) (core.StoppingRule, error) {
	if t.Count < 1 {
		return nil, errs.Newf(errs.KindInvalidSpec, "test.rule", "count %d", t.Count)
	}
	r := &testRule{seq: t.Sequential, count: t.Count, decision: core.Continue}
	if sq := t.Sequential; sq != nil {
		if !(sq.P1 < sq.P0) {
			return nil, errs.New(errs.KindInvalidSpec, "test.rule", "p1 must be below p0")
		}
		// As the production rule: minTrials outside [1, count] is invalid.
		if sq.MinTrials < 1 || sq.MinTrials > t.Count {
			return nil, errs.Newf(errs.KindInvalidSpec, "test.rule", "minTrials must be in [1, count=%d], got %d", t.Count, sq.MinTrials)
		}
		r.llrPass = math.Log(sq.P1 / sq.P0)
		r.llrFl = math.Log((1 - sq.P1) / (1 - sq.P0))
		r.lower = math.Log(sq.Beta / (1 - sq.Alpha))
		r.upper = math.Log((1 - sq.Beta) / sq.Alpha)
	}
	return r, nil
}

func (r *testRule) Observe(pass bool) core.Decision {
	if r.decision != core.Continue {
		return r.decision
	}
	if pass {
		r.passes++
	} else {
		r.fails++
	}
	n := r.passes + r.fails
	if r.seq != nil && n >= r.seq.MinTrials {
		llr := float64(r.passes)*r.llrPass + float64(r.fails)*r.llrFl
		switch {
		case llr <= r.lower:
			r.decision = core.Accept
			return r.decision
		case llr >= r.upper:
			r.decision = core.Reject
			return r.decision
		}
	}
	if n >= r.count {
		r.decision = core.Exhausted
	}
	return r.decision
}

func (r *testRule) Decision() core.Decision { return r.decision }
func (r *testRule) Observed() int           { return r.passes + r.fails }

// verdictFn decides the verdict of a trial in tests.
type verdictFn func(scenario string, index int) model.Verdict

// fakeExecutor is a test double for core.TrialExecutor. It produces a
// journal blob and one body blob per trial, so blob upload is exercised.
type fakeExecutor struct {
	name    string
	verdict verdictFn
	delay   time.Duration
	// block, when set, is called with each task; it may block (honouring
	// ctx) to simulate a long trial.
	block func(ctx context.Context, task *core.TrialTask) error

	mu       sync.Mutex
	executed []string
}

func (f *fakeExecutor) ExecuteTrial(ctx context.Context, task *core.TrialTask) (*core.TrialArtifacts, error) {
	if task.Bundle == nil || task.Bundle.Digest() != task.Run.BundleDigest {
		return nil, errors.New("fake executor: task carries no or the wrong bundle")
	}
	if f.block != nil {
		if err := f.block(ctx, task); err != nil {
			return nil, err
		}
	}
	if f.delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(f.delay):
		}
	}
	key := ids.TrialKey{Run: task.Run.ID, Scenario: task.Scenario, Index: task.Index}
	f.mu.Lock()
	f.executed = append(f.executed, fmt.Sprintf("%s#%d", key, task.Attempt))
	f.mu.Unlock()
	blobs := testkit.NewMemBlobs()
	body, _ := blobs.Put(ctx, []byte(fmt.Sprintf(`{"trial":%q}`, key)))
	jb, _ := blobs.Put(ctx, []byte(fmt.Sprintf("journal of %s attempt %d by %s\n", key, task.Attempt, f.name)))
	v := model.VerdictPass
	if f.verdict != nil {
		v = f.verdict(task.Scenario, task.Index)
	}
	r := model.TrialResult{
		Run: task.Run.ID, Scenario: task.Scenario, Index: task.Index, Attempt: task.Attempt,
		Seed: seed.Trial(task.Run.Seed, task.Scenario, task.Index), Verdict: v,
		Started: time.Now().UTC(), Finished: time.Now().UTC(),
		Sessions: []model.SessionSummary{}, Assertions: []model.AssertionResult{}, Findings: []model.Finding{},
		JournalHead: "sha256:" + strings.Repeat("ab", 32), JournalBlob: jb,
	}
	if len(task.SchedulePrefix) > 0 || task.Scenario == "explore" {
		r.Schedule = &model.ScheduleInfo{Strategy: spec.StrategyExhaustive, Prefix: task.SchedulePrefix, Reproducible: true}
	}
	return &core.TrialArtifacts{Result: r, Blobs: blobs, BlobDigests: []string{body, jb}}, nil
}

func (f *fakeExecutor) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.executed)
}

// --- harness ----------------------------------------------------------------

type harness struct {
	t     testing.TB
	pg    *testkit.PG
	store *pgstore.Store
	guard *recordingGuard
}

func newHarness(t testing.TB) *harness {
	t.Helper()
	pg := testkit.NewPG(t)
	ctx := context.Background()
	if _, err := migrate.Apply(ctx, pg.Pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	st, err := pgstore.Open(ctx, pg.Pool)
	if err != nil {
		t.Fatal(err)
	}
	return &harness{t: t, pg: pg, store: st, guard: &recordingGuard{}}
}

func testLogger(t testing.TB) *slog.Logger {
	if os.Getenv("CRUCIBLE_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})).With("test", t.Name())
	}
	return slog.New(slog.DiscardHandler)
}

// coordinator builds a coordinator; with run it also starts the background
// loops until the returned stop function is called (or the test ends).
func (h *harness) coordinator(mod func(*CoordinatorConfig), run bool) (*Coordinator, func()) {
	h.t.Helper()
	cfg := CoordinatorConfig{
		Pool: h.pg.Pool, Store: h.store, Guard: h.guard, StoppingRules: testRules,
		Explore:      testExplore,
		LeaseTTL:     2 * time.Second,
		RetryBackoff: 10 * time.Millisecond,
		PollInterval: 50 * time.Millisecond,
		Logger:       testLogger(h.t),
	}
	if mod != nil {
		mod(&cfg)
	}
	c, err := NewCoordinator(cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	stop := func() {}
	if run {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); _ = c.Run(ctx) }()
		var once sync.Once
		stop = func() { once.Do(func() { cancel(); <-done }) }
		h.t.Cleanup(stop)
	}
	return c, stop
}

// testExplore enumerates three schedules: [], ["a"], ["b"].
func testExplore(prev *model.ScheduleInfo) ([]string, bool) {
	if prev == nil {
		return []string{}, true
	}
	switch strings.Join(prev.Prefix, ",") {
	case "":
		return []string{"a"}, true
	case "a":
		return []string{"b"}, true
	}
	return nil, false
}

// serve starts the coordinator API on a loopback listener with the
// production server settings (HTTP/1.1 + h2c).
func serve(t testing.TB, h http.Handler) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(ln.Addr().String(), h, nil)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return "http://" + ln.Addr().String()
}

func registerWorker(t testing.TB, c *Coordinator, id string) ids.WorkerID {
	t.Helper()
	w := ids.WorkerID(id)
	if err := c.RegisterWorker(context.Background(), &RegisterRequest{ID: w, Hostname: "test-host", Version: "test", Capacity: 4}); err != nil {
		t.Fatal(err)
	}
	return w
}

// putArtifacts stores the blobs of a fake result directly, as a worker's
// upload would.
func putArtifacts(t testing.TB, h *harness, arts *core.TrialArtifacts) []string {
	t.Helper()
	ctx := context.Background()
	for _, d := range arts.BlobDigests {
		data, err := arts.Blobs.Get(ctx, d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.store.BlobStore().Put(ctx, data); err != nil {
			t.Fatal(err)
		}
	}
	return arts.BlobDigests
}

// completeLease executes a leased task with exec and completes it directly
// against the coordinator.
func completeLease(t testing.TB, h *harness, c *Coordinator, exec *fakeExecutor, lt LeasedTask) error {
	t.Helper()
	ctx := context.Background()
	b, err := h.store.GetBundle(ctx, lt.Task.Run.ID)
	if err != nil {
		return err
	}
	arts, err := exec.ExecuteTrial(ctx, &core.TrialTask{Run: lt.Task.Run, Bundle: b, Scenario: lt.Task.Scenario,
		Index: lt.Task.Index, Attempt: lt.Task.Attempt, SchedulePrefix: lt.Task.SchedulePrefix})
	if err != nil {
		return err
	}
	digests := putArtifacts(t, h, arts)
	_, err = c.Complete(ctx, lt.Lease.Token, &CompleteRequest{Result: arts.Result, Blobs: digests})
	return err
}

func submit(t testing.TB, c *Coordinator, b spec.Bundle, s uint64) *RunStatus {
	t.Helper()
	sd := seed.Seed(s)
	st, err := c.Submit(context.Background(), &SubmitRequest{Label: "test", Seed: &sd, Bundle: b})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return st
}

func taskStates(t testing.TB, h *harness, run ids.RunID) map[string]int {
	t.Helper()
	rows, err := h.pg.Pool.Query(context.Background(), "SELECT state, count(*) FROM tasks WHERE run_id = $1 GROUP BY state", string(run))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var s string
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			t.Fatal(err)
		}
		out[s] = n
	}
	return out
}

func eventually(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

var _ journal.BlobReader = (*testkit.MemBlobs)(nil)
