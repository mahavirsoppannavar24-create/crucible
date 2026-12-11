package dist

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/store"
)

const (
	clientTok = "client-token-for-tests"
	workerTok = "worker-token-for-tests"
)

// partitionTransport simulates a network partition between one worker and
// the coordinator.
type partitionTransport struct {
	rt   http.RoundTripper
	down atomic.Bool
}

func (p *partitionTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if p.down.Load() {
		return nil, errors.New("test partition: network unreachable")
	}
	return p.rt.RoundTrip(r)
}

type httpEnv struct {
	h      *harness
	c      *Coordinator
	url    string
	client *Client
}

func newHTTPEnv(t *testing.T, mod func(*CoordinatorConfig)) *httpEnv {
	t.Helper()
	h := newHarness(t)
	c, _ := h.coordinator(func(cfg *CoordinatorConfig) {
		cfg.ClientToken, cfg.WorkerToken = clientTok, workerTok
		if mod != nil {
			mod(cfg)
		}
	}, true)
	u := serve(t, c.Handler())
	return &httpEnv{h: h, c: c, url: u, client: NewClient(u, clientTok, WithTimeout(10*time.Second))}
}

type runningWorker struct {
	id     ids.WorkerID
	cancel context.CancelFunc
	done   chan error
	part   *partitionTransport
}

func (e *httpEnv) startWorker(t *testing.T, id string, exec core.TrialExecutor, capacity int, grace time.Duration) *runningWorker {
	t.Helper()
	part := &partitionTransport{rt: newTransport("http", nil)}
	cl := NewClient(e.url, workerTok, WithHTTPClient(&http.Client{Transport: part}), WithTimeout(5*time.Second))
	w, err := NewWorker(WorkerConfig{
		Client: cl, Executor: exec, Capacity: capacity, ID: ids.WorkerID(id),
		Logger: testLogger(t).With("worker", id), ShutdownGrace: grace, LeaseWait: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	rw := &runningWorker{id: ids.WorkerID(id), cancel: cancel, done: make(chan error, 1), part: part}
	go func() { rw.done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-rw.done:
		case <-time.After(20 * time.Second):
			t.Errorf("worker %s did not stop", id)
		}
	})
	return rw
}

func (e *httpEnv) waitRun(t *testing.T, id ids.RunID) *RunStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	st, err := e.client.Wait(ctx, id, nil)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	return st
}

func (e *httpEnv) submit(t *testing.T, b *SubmitRequest) *RunStatus {
	t.Helper()
	st, err := e.client.Submit(context.Background(), b)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return st
}

func assertOneResultPerTrial(t *testing.T, e *httpEnv, run ids.RunID, want int) []model.TrialResult {
	t.Helper()
	var rows, distinct int
	if err := e.h.pg.Pool.QueryRow(context.Background(),
		"SELECT count(*), count(DISTINCT (scenario, trial_index)) FROM trial_results WHERE run_id = $1", string(run)).Scan(&rows, &distinct); err != nil {
		t.Fatal(err)
	}
	if rows != want || distinct != want {
		t.Fatalf("trial_results rows=%d distinct=%d, want %d", rows, distinct, want)
	}
	// Read back through the client: it is a store.Reader.
	var reader store.Reader = e.client
	trials, err := reader.ListTrials(context.Background(), run, "")
	if err != nil || len(trials) != want {
		t.Fatalf("client ListTrials = %d, %v", len(trials), err)
	}
	return trials
}

// TestEndToEndWorkerProcessKilledMidTrial: worker A's process context is
// cancelled while it executes trial 3 (no grace). A aborts the trial and
// reports a retryable failure; worker B re-executes it. Exactly one result
// exists per trial and trial 3's result is B's second attempt.
func TestEndToEndWorkerProcessKilledMidTrial(t *testing.T) {
	e := newHTTPEnv(t, func(cfg *CoordinatorConfig) { cfg.LeaseTTL = 900 * time.Millisecond })
	startedA := make(chan struct{})
	var once sync.Once
	execA := &fakeExecutor{name: "A", delay: 20 * time.Millisecond, block: func(ctx context.Context, task *core.TrialTask) error {
		if task.Index == 3 {
			once.Do(func() { close(startedA) })
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}
	execB := &fakeExecutor{name: "B", delay: 20 * time.Millisecond}
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "e2e", count: 8})
	st := e.submit(t, &SubmitRequest{Label: "e2e", Bundle: b})

	a := e.startWorker(t, "worker-a", execA, 2, -1)
	select {
	case <-startedA:
	case <-time.After(20 * time.Second):
		t.Fatal("worker A never started trial 3")
	}
	e.startWorker(t, "worker-b", execB, 2, -1)
	a.cancel()
	if err := <-a.done; err != nil {
		t.Fatalf("worker A stopped with %v", err)
	}
	a.done <- nil // for the cleanup

	final := e.waitRun(t, st.Run.ID)
	if final.Run.State != model.RunCompleted {
		t.Fatalf("run = %s", final.Run.State)
	}
	trials := assertOneResultPerTrial(t, e, st.Run.ID, 8)
	r3 := trials[3]
	if r3.Index != 3 || r3.Worker != "worker-b" || r3.Attempt < 2 || r3.Verdict != model.VerdictPass {
		t.Fatalf("trial 3 = index %d worker %s attempt %d verdict %s", r3.Index, r3.Worker, r3.Attempt, r3.Verdict)
	}
	var outcome, msg string
	if err := e.h.pg.Pool.QueryRow(context.Background(), `
SELECT a.outcome, COALESCE(a.error, '') FROM task_attempts a JOIN tasks t ON t.id = a.task_id
WHERE t.run_id = $1 AND t.trial_index = 3 AND a.worker_id = 'worker-a'`, string(st.Run.ID)).Scan(&outcome, &msg); err != nil {
		t.Fatal(err)
	}
	if outcome != "failed" || !strings.Contains(msg, "shutting down") {
		t.Fatalf("worker A's attempt = %s %q, want a retryable failure report", outcome, msg)
	}
	// Journals reach the coordinator and verify by digest through the
	// client's blob reader.
	data, err := e.client.Blobs().Get(context.Background(), r3.JournalBlob)
	if err != nil || journal.Digest(data) != r3.JournalBlob || !strings.Contains(string(data), "by B") {
		t.Fatalf("journal blob = %q, %v", data, err)
	}
	gb, err := e.client.GetBundle(context.Background(), st.Run.ID)
	if err != nil || gb.Digest() != st.Run.BundleDigest {
		t.Fatalf("bundle via client = %v", err)
	}
}

// TestEndToEndWorkerLostAfterExecuting: worker A executes trial 0 and is
// then partitioned away before it can deliver (the crash-after-execute
// case). Its lease expires, worker B re-executes the trial, and after the
// partition heals A's result is never recorded: exactly one result.
func TestEndToEndWorkerLostAfterExecuting(t *testing.T) {
	e := newHTTPEnv(t, func(cfg *CoordinatorConfig) { cfg.LeaseTTL = 600 * time.Millisecond })
	var a *runningWorker
	ready := make(chan struct{}) // a is assigned
	executedA := make(chan struct{})
	var once sync.Once
	execA := &fakeExecutor{name: "A", block: func(ctx context.Context, task *core.TrialTask) error {
		if task.Index == 0 {
			<-ready
			// The trial ran to completion; the worker vanishes before
			// uploading anything.
			a.part.down.Store(true)
			once.Do(func() { close(executedA) })
		}
		return nil
	}}
	execB := &fakeExecutor{name: "B", delay: 10 * time.Millisecond}
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "lost", count: 3})
	st := e.submit(t, &SubmitRequest{Bundle: b})
	a = e.startWorker(t, "worker-a", execA, 1, -1)
	close(ready)
	select {
	case <-executedA:
	case <-time.After(20 * time.Second):
		t.Fatal("worker A never executed trial 0")
	}
	e.startWorker(t, "worker-b", execB, 2, -1)
	final := e.waitRun(t, st.Run.ID)
	if final.Run.State != model.RunCompleted {
		t.Fatalf("run = %s", final.Run.State)
	}
	a.part.down.Store(false)
	time.Sleep(time.Second) // give A every chance to (wrongly) deliver
	trials := assertOneResultPerTrial(t, e, st.Run.ID, 3)
	if trials[0].Worker != "worker-b" || trials[0].Attempt != 2 {
		t.Fatalf("trial 0 = worker %s attempt %d, want worker-b attempt 2", trials[0].Worker, trials[0].Attempt)
	}
	if execA.count() != 1 {
		t.Fatalf("worker A executed %d trials, want 1", execA.count())
	}
	var outcome string
	if err := e.h.pg.Pool.QueryRow(context.Background(), `
SELECT a.outcome FROM task_attempts a JOIN tasks t ON t.id = a.task_id
WHERE t.run_id = $1 AND t.trial_index = 0 AND a.attempt = 1`, string(st.Run.ID)).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != "lease_expired" {
		t.Fatalf("lost attempt outcome = %s, want lease_expired", outcome)
	}
}

// TestEndToEndCancellationReachesWorker: a run cancelled while a worker
// executes its trial is cancelled through the heartbeat; the worker aborts
// and acknowledges, and the run ends cancelled.
func TestEndToEndCancellationReachesWorker(t *testing.T) {
	e := newHTTPEnv(t, func(cfg *CoordinatorConfig) { cfg.LeaseTTL = 600 * time.Millisecond })
	started := make(chan struct{})
	aborted := make(chan error, 1)
	var once sync.Once
	exec := &fakeExecutor{name: "W", block: func(ctx context.Context, task *core.TrialTask) error {
		once.Do(func() { close(started) })
		<-ctx.Done()
		aborted <- context.Cause(ctx)
		return ctx.Err()
	}}
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "slow", count: 4})
	st := e.submit(t, &SubmitRequest{Bundle: b})
	e.startWorker(t, "worker", exec, 1, time.Minute)
	select {
	case <-started:
	case <-time.After(20 * time.Second):
		t.Fatal("trial never started")
	}
	if _, err := e.client.Cancel(context.Background(), st.Run.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case cause := <-aborted:
		if !errors.Is(cause, errCancelRequested) {
			t.Fatalf("trial aborted with %v, want the coordinator's cancellation", cause)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("cancellation never reached the trial")
	}
	final := e.waitRun(t, st.Run.ID)
	if final.Run.State != model.RunCancelled {
		t.Fatalf("run = %s, want cancelled", final.Run.State)
	}
	if s := taskStates(t, e.h, st.Run.ID); s[taskCancelled] != 4 {
		t.Fatalf("task states = %v", s)
	}
	_, err := e.client.Cancel(context.Background(), st.Run.ID)
	if err != nil {
		t.Fatalf("repeat cancel: %v", err)
	}
}

// TestProtocol covers authentication, strict decoding, h2c and HTTP/1.1,
// the stale-fence answer over the wire, and the error envelope.
func TestProtocol(t *testing.T) {
	e := newHTTPEnv(t, func(cfg *CoordinatorConfig) { cfg.LeaseTTL = 300 * time.Millisecond })
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "proto", count: 1})
	st := e.submit(t, &SubmitRequest{Bundle: b})
	runURL := "/v1/runs/" + string(st.Run.ID)

	h1 := &http.Client{Timeout: 10 * time.Second}
	do := func(method, path, token, body string) (*http.Response, ErrorBody) {
		t.Helper()
		req, _ := http.NewRequest(method, e.url+path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := h1.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var env ErrorBody
		_ = json.Unmarshal(raw, &env)
		return resp, env
	}
	check := func(name string, resp *http.Response, env ErrorBody, status int, kind string) {
		t.Helper()
		if resp.StatusCode != status || (kind != "" && env.Error.Kind != kind) {
			t.Errorf("%s: %d %+v, want %d %s", name, resp.StatusCode, env, status, kind)
		}
	}

	r, env := do("GET", "/v1/runs", "", "")
	check("no token", r, env, 401, "config")
	r, env = do("GET", "/v1/runs", workerTok, "")
	check("worker token on run endpoint", r, env, 401, "config")
	r, env = do("GET", "/v1/runs", clientTok, "")
	check("client token", r, env, 200, "")
	if r.ProtoMajor != 1 {
		t.Errorf("HTTP/1.1 client got %s", r.Proto)
	}
	r, env = do("POST", "/v1/leases", clientTok, `{"worker":"w","max":1}`)
	check("client token on worker endpoint", r, env, 401, "config")
	r, env = do("GET", runURL+"/bundle", workerTok, "")
	check("worker reads bundle", r, env, 200, "")
	r, env = do("POST", "/v1/leases", workerTok, `{"worker":"w","max":1,"steal":true}`)
	check("unknown field", r, env, 400, "usage")
	r, env = do("POST", "/v1/workers/register", workerTok, `{"id":"w","hostname":"h","version":"v","capacity":1} {}`)
	check("trailing data", r, env, 400, "usage")
	r, env = do("POST", "/v1/runs", clientTok, `{"bundle":{"environment":{},"scenarios":[]},"priority":1}`)
	check("unknown submission field", r, env, 400, "usage")
	r, env = do("GET", "/v1/runs/not-a-run-id", clientTok, "")
	check("bad run id", r, env, 400, "usage")
	r, env = do("GET", "/v1/runs/20200101T000000Z-00000000", clientTok, "")
	check("missing run", r, env, 404, "not_found")
	r, env = do("GET", "/v1/nothing", clientTok, "")
	check("unknown path", r, env, 404, "not_found")
	r, env = do("PUT", "/v1/blobs/"+journal.Digest([]byte("x")), workerTok, "y")
	check("blob digest mismatch", r, env, 400, "usage")
	r, _ = do("GET", "/healthz", "", "")
	check("healthz", r, ErrorBody{}, 200, "")
	r, _ = do("GET", "/readyz", "", "")
	check("readyz", r, ErrorBody{}, 200, "")

	// h2c with prior knowledge, as the Client speaks it.
	h2 := &http.Client{Transport: newTransport("http", nil), Timeout: 10 * time.Second}
	req, _ := http.NewRequest("GET", e.url+runURL, nil)
	req.Header.Set("Authorization", "Bearer "+clientTok)
	resp, err := h2.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.ProtoMajor != 2 || resp.StatusCode != 200 {
		t.Fatalf("h2c request = %s %d", resp.Proto, resp.StatusCode)
	}

	// Worker calls over the wire, including a stale completion.
	wc := NewClient(e.url, workerTok)
	ctx := context.Background()
	if err := wc.Register(ctx, &RegisterRequest{ID: "raw", Hostname: "h", Version: "v", Capacity: 1}); err != nil {
		t.Fatal(err)
	}
	leases, err := wc.Lease(ctx, "raw", 1, time.Second)
	if err != nil || len(leases) != 1 {
		t.Fatalf("lease = %v, %v", leases, err)
	}
	old := leases[0]
	time.Sleep(400 * time.Millisecond) // the lease expires; the reaper requeues it
	if _, err := wc.Heartbeat(ctx, old.Lease.Token); !errs.Is(err, errs.KindLeaseLost) || HTTPStatus(err) != 409 {
		t.Fatalf("heartbeat on expired lease = %v (status %d)", err, HTTPStatus(err))
	}
	var fresh []LeasedTask
	eventually(t, 10*time.Second, "re-lease", func() bool {
		fresh, err = wc.Lease(ctx, "raw", 1, 200*time.Millisecond)
		return err == nil && len(fresh) == 1
	})
	exec := &fakeExecutor{name: "raw"}
	bundle, _ := wc.GetBundle(ctx, st.Run.ID)
	arts, err := exec.ExecuteTrial(ctx, &core.TrialTask{Run: old.Task.Run, Bundle: bundle, Scenario: "proto", Index: 0, Attempt: old.Task.Attempt})
	if err != nil {
		t.Fatal(err)
	}
	missing, err := wc.MissingBlobs(ctx, arts.BlobDigests)
	if err != nil || len(missing) != 2 {
		t.Fatalf("missing = %v, %v", missing, err)
	}
	for _, d := range missing {
		data, _ := arts.Blobs.Get(ctx, d)
		if err := wc.PutBlob(ctx, d, data); err != nil {
			t.Fatal(err)
		}
		if err := wc.PutBlob(ctx, d, data); err != nil {
			t.Fatalf("idempotent upload: %v", err)
		}
	}
	_, err = wc.Complete(ctx, old.Lease.Token, &CompleteRequest{Result: arts.Result, Blobs: arts.BlobDigests})
	if !errs.Is(err, errs.KindStaleFence) || HTTPStatus(err) != 409 {
		t.Fatalf("stale completion over HTTP = %v (status %d)", err, HTTPStatus(err))
	}
	res := arts.Result
	res.Attempt = fresh[0].Task.Attempt
	if _, err := wc.Complete(ctx, fresh[0].Lease.Token, &CompleteRequest{Result: res, Blobs: arts.BlobDigests}); err != nil {
		t.Fatalf("current completion: %v", err)
	}
	final := e.waitRun(t, st.Run.ID)
	if final.Run.State != model.RunCompleted || final.Scenarios[0].Done != 1 {
		t.Fatalf("final = %+v", final)
	}
	// The client's long-poll returns immediately for a terminal run.
	start := time.Now()
	if _, err := e.client.WaitChange(ctx, st.Run.ID, final.Version, 5*time.Second); err != nil || time.Since(start) > 2*time.Second {
		t.Fatalf("wait on terminal run took %s, %v", time.Since(start), err)
	}
	runs, err := e.client.ListRuns(ctx, store.RunFilter{State: model.RunCompleted})
	if err != nil || len(runs) != 1 || runs[0].ID != st.Run.ID {
		t.Fatalf("list = %v, %v", runs, err)
	}
	// A client without a token is refused with the config kind.
	if _, err := NewClient(e.url, "").Status(ctx, st.Run.ID); errs.KindOf(err) != errs.KindConfig {
		t.Fatalf("unauthenticated client = %v", err)
	}
	if _, err := NewClient("ftp://x", "").Status(ctx, st.Run.ID); errs.KindOf(err) != errs.KindConfig {
		t.Fatalf("bad URL = %v", err)
	}
}

// TestWaitLongPollWakesOnProgress: a wait served by one coordinator returns
// promptly after a completion committed through another coordinator on the
// same database, which it can only learn about through LISTEN/NOTIFY (its
// poll interval is set far beyond the test's patience).
func TestWaitLongPollWakesOnProgress(t *testing.T) {
	e := newHTTPEnv(t, func(cfg *CoordinatorConfig) { cfg.PollInterval = 5 * time.Second })
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "poll", count: 2})
	st := e.submit(t, &SubmitRequest{Bundle: b})
	w := registerWorker(t, e.c, "poller")
	leases, err := e.c.Lease(context.Background(), w, 1, 0)
	if err != nil || len(leases) != 1 {
		t.Fatal(leases, err)
	}
	cur, _ := e.client.Status(context.Background(), st.Run.ID)
	got := make(chan *RunStatus, 1)
	start := time.Now()
	go func() {
		s, err := e.client.WaitChange(context.Background(), st.Run.ID, cur.Version, 30*time.Second)
		if err != nil {
			t.Error(err)
		}
		got <- s
	}()
	time.Sleep(200 * time.Millisecond)
	other, _ := e.h.coordinator(nil, false)
	if err := completeLease(t, e.h, other, &fakeExecutor{name: "poller"}, leases[0]); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-got:
		if s.Version == cur.Version || s.Scenarios[0].Done != 1 {
			t.Fatalf("woken with %+v", s.Scenarios)
		}
		if time.Since(start) > 3*time.Second {
			t.Fatalf("wake-up took %s; the notification path was not used", time.Since(start))
		}
	case <-time.After(10 * time.Second):
		t.Fatal("long-poll did not wake on progress")
	}
}
