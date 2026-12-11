package dist

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
)

// TestConcurrentLeasingNeverDoubleLeases runs 16 lessors over 200 tasks.
// A third of the attempts fail retryably, so tasks are re-leased many
// times. Invariants: no task is held by two lessors at once, every token is
// unique, each task's tokens strictly increase across its attempts, and
// every trial ends with exactly one result.
func TestConcurrentLeasingNeverDoubleLeases(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(func(cfg *CoordinatorConfig) { cfg.MaxAttempts = 50 }, false)
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "load", count: 200})
	st := submit(t, c, b, 7)
	exec := &fakeExecutor{name: "lessor"}

	var (
		mu       sync.Mutex
		held     = map[int64]bool{}
		tokens   = map[int64][]int64{}
		allTok   = map[int64]bool{}
		violated atomic.Value
		done     atomic.Int64
	)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			w := registerWorker(t, c, fmt.Sprintf("lessor-%d", g))
			rng := rand.New(rand.NewPCG(uint64(g), 99))
			for ctx.Err() == nil && done.Load() < 200 {
				leases, err := c.Lease(ctx, w, 1+rng.IntN(4), 100*time.Millisecond)
				if err != nil {
					if ctx.Err() == nil {
						violated.Store(fmt.Sprintf("lease error: %v", err))
					}
					return
				}
				for _, lt := range leases {
					id := lt.Task.ID
					mu.Lock()
					if held[id] {
						violated.Store(fmt.Sprintf("task %d leased while already held", id))
					}
					held[id] = true
					if allTok[lt.Lease.Token] {
						violated.Store(fmt.Sprintf("token %d issued twice", lt.Lease.Token))
					}
					allTok[lt.Lease.Token] = true
					if prev := tokens[id]; len(prev) > 0 && prev[len(prev)-1] >= lt.Lease.Token {
						violated.Store(fmt.Sprintf("task %d token %d not above previous %d", id, lt.Lease.Token, prev[len(prev)-1]))
					}
					tokens[id] = append(tokens[id], lt.Lease.Token)
					mu.Unlock()
				}
				for _, lt := range leases {
					// Release in memory before the coordinator call: the
					// database still holds the lease until it commits, so a
					// genuine double lease would still be observed above.
					mu.Lock()
					delete(held, lt.Task.ID)
					mu.Unlock()
					if rng.IntN(3) == 0 {
						if _, err := c.Fail(ctx, lt.Lease.Token, &FailRequest{Error: "injected", Retryable: true}); err != nil {
							violated.Store(fmt.Sprintf("fail: %v", err))
						}
						continue
					}
					if err := completeLease(t, h, c, exec, lt); err != nil {
						violated.Store(fmt.Sprintf("complete: %v", err))
						continue
					}
					done.Add(1)
				}
			}
		}(g)
	}
	wg.Wait()
	if v := violated.Load(); v != nil {
		t.Fatal(v)
	}
	if done.Load() != 200 {
		t.Fatalf("completed %d of 200 trials", done.Load())
	}
	var rows, distinct int
	if err := h.pg.Pool.QueryRow(context.Background(),
		"SELECT count(*), count(DISTINCT trial_index) FROM trial_results WHERE run_id = $1", string(st.Run.ID)).Scan(&rows, &distinct); err != nil {
		t.Fatal(err)
	}
	if rows != 200 || distinct != 200 {
		t.Fatalf("trial_results rows=%d distinct=%d, want 200", rows, distinct)
	}
	retried := 0
	for _, ts := range tokens {
		if len(ts) > 1 {
			retried++
		}
	}
	if retried == 0 {
		t.Fatal("no task was re-leased; the test did not exercise re-leasing")
	}
	final, err := c.Status(context.Background(), st.Run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.Run.State != model.RunCompleted {
		t.Fatalf("run state %s, want completed", final.Run.State)
	}
	t.Logf("%d tasks re-leased at least once; %d tokens issued", retried, len(allTok))
}

// TestHeartbeatExpiryAndStaleFence walks one task through heartbeat
// extension, expiry by the reaper, re-lease, a stale completion from the
// first holder (rejected and recorded as rejected_stale), and the accepted
// completion of the second holder.
func TestHeartbeatExpiryAndStaleFence(t *testing.T) {
	h := newHarness(t)
	ttl := 400 * time.Millisecond
	c, _ := h.coordinator(func(cfg *CoordinatorConfig) { cfg.LeaseTTL = ttl }, false)
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "one", count: 1})
	st := submit(t, c, b, 1)
	ctx := context.Background()
	w1 := registerWorker(t, c, "w1")
	w2 := registerWorker(t, c, "w2")

	l1, err := c.Lease(ctx, w1, 1, 0)
	if err != nil || len(l1) != 1 {
		t.Fatalf("lease = %v, %v", l1, err)
	}
	first := l1[0]
	// Heartbeats keep the lease alive well past one TTL.
	for i := 0; i < 5; i++ {
		time.Sleep(ttl / 3)
		hb, err := c.Heartbeat(ctx, first.Lease.Token)
		if err != nil {
			t.Fatalf("heartbeat %d: %v", i, err)
		}
		if hb.Cancel || !hb.ExpiresAt.After(first.Lease.ExpiresAt) {
			t.Fatalf("heartbeat %d = %+v", i, hb)
		}
		if n, _ := c.reapOnce(ctx); n != 0 {
			t.Fatalf("reaper expired a heartbeating lease")
		}
	}
	if l, _ := c.Lease(ctx, w2, 1, 0); len(l) != 0 {
		t.Fatal("a held task was leased to a second worker")
	}

	// Stop heartbeating: the lease expires by the database clock, a late
	// heartbeat is refused, and the reaper requeues the task.
	time.Sleep(ttl + 100*time.Millisecond)
	if _, err := c.Heartbeat(ctx, first.Lease.Token); !errs.Is(err, errs.KindLeaseLost) {
		t.Fatalf("heartbeat after expiry = %v, want lease_lost", err)
	}
	if n, err := c.reapOnce(ctx); err != nil || n != 1 {
		t.Fatalf("reap = %d, %v", n, err)
	}
	time.Sleep(20 * time.Millisecond) // retry backoff
	var second LeasedTask
	eventually(t, 5*time.Second, "re-lease", func() bool {
		l, err := c.Lease(ctx, w2, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(l) == 1 {
			second = l[0]
			return true
		}
		return false
	})
	if second.Task.ID != first.Task.ID || second.Task.Attempt != 2 || second.Lease.Token <= first.Lease.Token {
		t.Fatalf("re-lease = %+v after %+v", second, first)
	}

	// The first holder finishes late: its completion is fenced off.
	exec := &fakeExecutor{name: "late"}
	err = completeLease(t, h, c, exec, first)
	if !errs.Is(err, errs.KindStaleFence) {
		t.Fatalf("stale completion = %v, want stale_fence", err)
	}
	var outcome string
	if err := h.pg.Pool.QueryRow(ctx, "SELECT outcome FROM task_attempts WHERE fencing_token = $1", first.Lease.Token).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != "rejected_stale" {
		t.Fatalf("first attempt outcome = %s, want rejected_stale", outcome)
	}
	if _, err := c.Fail(ctx, first.Lease.Token, &FailRequest{Error: "late"}); !errs.Is(err, errs.KindStaleFence) {
		t.Fatalf("stale fail = %v, want stale_fence", err)
	}

	// A completion that references blobs it never uploaded is refused.
	_, err = c.Complete(ctx, second.Lease.Token, &CompleteRequest{Result: model.TrialResult{
		Run: st.Run.ID, Scenario: "one", Index: 0, Attempt: 2, Verdict: model.VerdictPass,
		JournalBlob: "sha256:" + fmt.Sprintf("%064x", 1), Sessions: []model.SessionSummary{},
	}})
	if !errs.Is(err, errs.KindConflict) {
		t.Fatalf("completion with missing blobs = %v, want conflict", err)
	}

	if err := completeLease(t, h, c, &fakeExecutor{name: "w2"}, second); err != nil {
		t.Fatalf("current completion: %v", err)
	}
	// Retrying an accepted completion is acknowledged without change.
	if err := completeLease(t, h, c, &fakeExecutor{name: "w2"}, second); err != nil {
		t.Fatalf("idempotent completion retry: %v", err)
	}
	trials, err := h.store.ListTrials(ctx, st.Run.ID, "")
	if err != nil || len(trials) != 1 {
		t.Fatalf("trials = %v, %v", trials, err)
	}
	if trials[0].Attempt != 2 || trials[0].Worker != string(w2) {
		t.Fatalf("recorded result = attempt %d worker %s, want attempt 2 by w2", trials[0].Attempt, trials[0].Worker)
	}
	var fence int64
	if err := h.pg.Pool.QueryRow(ctx, "SELECT fencing_token FROM trial_results WHERE run_id = $1", string(st.Run.ID)).Scan(&fence); err != nil || fence != second.Lease.Token {
		t.Fatalf("recorded fencing token = %d, %v; want %d", fence, err, second.Lease.Token)
	}
	final, _ := c.Status(ctx, st.Run.ID)
	if final.Run.State != model.RunCompleted {
		t.Fatalf("run = %s, want completed", final.Run.State)
	}
}

// TestDeadAfterMaxAttempts: a task whose leases keep expiring becomes dead
// and gets a synthesized error result, so statistics see the trial. The
// result carries the trial seed a worker would have used, including when the
// scenario pins trials.seed.
func TestDeadAfterMaxAttempts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		pinned string
		base   seed.Seed
	}{
		{"run seed", "", 3},
		{"pinned trials.seed", "0x2a", 0x2a},
	} {
		t.Run(tc.name, func(t *testing.T) { testDeadAfterMaxAttempts(t, tc.pinned, tc.base) })
	}
}

func testDeadAfterMaxAttempts(t *testing.T, pinned string, base seed.Seed) {
	h := newHarness(t)
	ttl := 200 * time.Millisecond
	c, _ := h.coordinator(func(cfg *CoordinatorConfig) { cfg.LeaseTTL = ttl; cfg.MaxAttempts = 2 }, false)
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "doomed", count: 1, seed: pinned})
	st := submit(t, c, b, 3)
	ctx := context.Background()
	w := registerWorker(t, c, "vanishing")
	for attempt := 1; attempt <= 2; attempt++ {
		var got []LeasedTask
		eventually(t, 5*time.Second, "lease", func() bool {
			got, _ = c.Lease(ctx, w, 1, 0)
			return len(got) == 1
		})
		if got[0].Task.Attempt != attempt {
			t.Fatalf("attempt = %d, want %d", got[0].Task.Attempt, attempt)
		}
		time.Sleep(ttl + 50*time.Millisecond)
		if n, err := c.reapOnce(ctx); err != nil || n != 1 {
			t.Fatalf("reap = %d, %v", n, err)
		}
	}
	if s := taskStates(t, h, st.Run.ID); s[taskDead] != 1 {
		t.Fatalf("task states = %v, want one dead", s)
	}
	trials, err := h.store.ListTrials(ctx, st.Run.ID, "")
	if err != nil || len(trials) != 1 {
		t.Fatalf("trials = %v, %v", trials, err)
	}
	r := trials[0]
	if r.Verdict != model.VerdictError || r.Reason != "worker lost 2 times" || r.Attempt != 2 || r.JournalBlob != "" {
		t.Fatalf("synthesized result = %+v", r)
	}
	if want := seed.Trial(base, "doomed", 0); r.Seed != want {
		t.Fatalf("synthesized seed = %v, want %v", r.Seed, want)
	}
	final, _ := c.Status(ctx, st.Run.ID)
	if final.Run.State != model.RunCompleted || final.Scenarios[0].Done != 1 {
		t.Fatalf("status = %+v", final)
	}
}

// TestPerTargetLimitUnderConcurrency: two runs share one concurrency key
// with maxConcurrentTrials 3; eight lessors lease greedily. The number of
// leases held at any instant never exceeds 3, measured both in memory and
// in the database.
func TestPerTargetLimitUnderConcurrency(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(nil, false)
	b1 := makeBundle(t, envOpts{name: "staging-a", key: "shared-calendar", maxConc: 3}, scenarioOpts{name: "s1", count: 30})
	b2 := makeBundle(t, envOpts{name: "staging-b", key: "shared-calendar", maxConc: 3}, scenarioOpts{name: "s2", count: 30})
	// A third run on another key must not be throttled by the first two.
	b3 := makeBundle(t, envOpts{name: "other"}, scenarioOpts{name: "free", count: 10})
	r1 := submit(t, c, b1, 1)
	r2 := submit(t, c, b2, 2)
	r3 := submit(t, c, b3, 3)
	exec := &fakeExecutor{name: "limited"}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var (
		inFlight, peak atomic.Int64
		dbPeak         atomic.Int64
		done           atomic.Int64
		failure        atomic.Value
		wg             sync.WaitGroup
	)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			w := registerWorker(t, c, fmt.Sprintf("greedy-%d", g))
			for ctx.Err() == nil && done.Load() < 70 {
				leases, err := c.Lease(ctx, w, 4, 50*time.Millisecond)
				if err != nil {
					if ctx.Err() == nil {
						failure.Store(err)
					}
					return
				}
				var shared []LeasedTask
				for _, lt := range leases {
					if lt.Task.Run.ID != r3.Run.ID {
						shared = append(shared, lt)
					}
				}
				n := inFlight.Add(int64(len(shared)))
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				var active int64
				if err := h.pg.Pool.QueryRow(ctx, "SELECT count(*) FROM tasks WHERE concurrency_key = 'shared-calendar' AND state = 'leased'").Scan(&active); err == nil {
					for {
						p := dbPeak.Load()
						if active <= p || dbPeak.CompareAndSwap(p, active) {
							break
						}
					}
				}
				time.Sleep(15 * time.Millisecond)
				for _, lt := range leases {
					if lt.Task.Run.ID != r3.Run.ID {
						inFlight.Add(-1)
					}
					if err := completeLease(t, h, c, exec, lt); err != nil {
						failure.Store(err)
						return
					}
					done.Add(1)
				}
			}
		}(g)
	}
	wg.Wait()
	if f := failure.Load(); f != nil {
		t.Fatal(f)
	}
	if done.Load() != 70 {
		t.Fatalf("completed %d of 70", done.Load())
	}
	if p := peak.Load(); p > 3 || p < 2 {
		t.Fatalf("peak concurrent leases on the shared key = %d, want <= 3 (and the test should reach the limit)", p)
	}
	if p := dbPeak.Load(); p > 3 {
		t.Fatalf("database observed %d concurrent leases on the shared key", p)
	}
	for _, r := range []*RunStatus{r1, r2, r3} {
		st, _ := c.Status(ctx, r.Run.ID)
		if st.Run.State != model.RunCompleted {
			t.Fatalf("run %s = %s", r.Run.ID, st.Run.State)
		}
	}
}

// TestSequentialDecisionIsOrderIndependent completes a sequential
// scenario's trials in different random orders and checks that the
// decision, the number of trials it used, and the set of recorded results
// are identical to feeding a fresh rule the same outcomes in index order;
// pending tasks are cancelled at the decision.
func TestSequentialDecisionIsOrderIndependent(t *testing.T) {
	// Index 2 and 6 fail; everything else passes: the SPRT accepts after a
	// deterministic number of trials.
	verdict := func(_ string, i int) model.Verdict {
		if i == 2 || i == 6 {
			return model.VerdictFail
		}
		if i == 4 {
			return model.VerdictError // not fed to the rule
		}
		return model.VerdictPass
	}
	ref, _ := testRules(&testTrials)
	wantUsed := 0
	var want core.Decision
	for i := 0; ; i++ {
		v := verdict("", i)
		if !v.Counts() {
			continue
		}
		if d := ref.Observe(v == model.VerdictPass); d != core.Continue {
			want, wantUsed = d, ref.Observed()
			break
		}
	}
	if want != core.Accept {
		t.Fatalf("reference decision %s; fixture should accept", want)
	}

	for trial, seedVal := range []uint64{11, 12, 13} {
		t.Run(fmt.Sprint("order", trial), func(t *testing.T) {
			h := newHarness(t)
			c, _ := h.coordinator(func(cfg *CoordinatorConfig) { cfg.Window = 6 }, false)
			b := makeBundle(t, envOpts{}, scenarioOpts{name: "seq", count: 60, sequential: true})
			st := submit(t, c, b, 5)
			if p := st.Scenarios[0]; p.Enqueued != 6 || p.Pending != 6 {
				t.Fatalf("initial window = %+v, want 6 enqueued", p)
			}
			exec := &fakeExecutor{name: "seq", verdict: verdict}
			ctx := context.Background()
			w := registerWorker(t, c, "w")
			rng := rand.New(rand.NewPCG(seedVal, 1))
			for {
				leases, err := c.Lease(ctx, w, 1+rng.IntN(6), 0)
				if err != nil {
					t.Fatal(err)
				}
				if len(leases) == 0 {
					break
				}
				rng.Shuffle(len(leases), func(i, j int) { leases[i], leases[j] = leases[j], leases[i] })
				for _, lt := range leases {
					if err := completeLease(t, h, c, exec, lt); err != nil {
						t.Fatal(err)
					}
				}
			}
			final, err := c.Status(ctx, st.Run.ID)
			if err != nil {
				t.Fatal(err)
			}
			p := final.Scenarios[0]
			if final.Run.State != model.RunCompleted || p.State != "decided" || p.Decision != string(want) {
				t.Fatalf("final = %s, scenario %+v; want decided %s", final.Run.State, p, want)
			}
			// Every index up to the decision point has a result; the
			// window bounds how far beyond it work was enqueued.
			trials, _ := h.store.ListTrials(ctx, st.Run.ID, "seq")
			for i := 0; i < wantUsed+1; i++ {
				if i >= len(trials) || trials[i].Index != i {
					t.Fatalf("missing result for index %d (decision used %d valid outcomes)", i, wantUsed)
				}
			}
			if p.Enqueued > wantUsed+1+6 || p.Enqueued >= 60 {
				t.Fatalf("enqueued %d trials; decision at %d valid outcomes with window 6", p.Enqueued, wantUsed)
			}
			if p.Pending != 0 || p.Leased != 0 {
				t.Fatalf("tasks left pending/leased: %+v", p)
			}
		})
	}
}

var testTrials = spec.Trials{
	Count:      60,
	Sequential: &spec.Sequential{P0: 0.95, P1: 0.6, Alpha: 0.05, Beta: 0.1, MinTrials: 5},
}

// TestCoordinatorRestartContinuesRun stops a coordinator in the middle of
// a sequential run (with a lease outstanding) and continues on a fresh
// coordinator over the same database: the outstanding lease is honoured,
// the rule is recomputed from stored results, and the decision equals the
// uninterrupted one.
func TestCoordinatorRestartContinuesRun(t *testing.T) {
	h := newHarness(t)
	verdict := func(_ string, i int) model.Verdict {
		if i%5 == 1 {
			return model.VerdictFail
		}
		return model.VerdictPass
	}
	exec := &fakeExecutor{name: "restart", verdict: verdict}
	ctx := context.Background()
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "seq", count: 40, sequential: true},
		scenarioOpts{name: "fixed", count: 12})

	c1, stop1 := h.coordinator(func(cfg *CoordinatorConfig) { cfg.Window = 4 }, true)
	st := submit(t, c1, b, 21)
	w := registerWorker(t, c1, "survivor")
	var outstanding []LeasedTask
	for i := 0; i < 3; i++ {
		leases, err := c1.Lease(ctx, w, 5, 0)
		if err != nil {
			t.Fatal(err)
		}
		for j, lt := range leases {
			if i == 2 && j < 2 {
				outstanding = append(outstanding, lt)
				continue
			}
			if err := completeLease(t, h, c1, exec, lt); err != nil {
				t.Fatal(err)
			}
		}
	}
	before, _ := c1.Status(ctx, st.Run.ID)
	stop1()

	c2, _ := h.coordinator(func(cfg *CoordinatorConfig) { cfg.Window = 4 }, true)
	for _, lt := range outstanding {
		if err := completeLease(t, h, c2, exec, lt); err != nil {
			t.Fatalf("lease issued by the previous coordinator: %v", err)
		}
	}
	for {
		leases, err := c2.Lease(ctx, w, 5, 200*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if len(leases) == 0 {
			break
		}
		for _, lt := range leases {
			if err := completeLease(t, h, c2, exec, lt); err != nil {
				t.Fatal(err)
			}
		}
	}
	after, _ := c2.Status(ctx, st.Run.ID)
	if after.Run.State != model.RunCompleted {
		t.Fatalf("run %s after restart (before: %+v)", after.Run.State, before.Scenarios)
	}

	// Reference: the same outcomes fed in index order.
	ref, _ := testRules(&spec.Trials{Count: 40, Sequential: testTrials.Sequential})
	var want core.Decision
	for i := 0; want == "" || want == core.Continue; i++ {
		want = ref.Observe(verdict("", i) == model.VerdictPass)
	}
	for _, p := range after.Scenarios {
		switch p.Name {
		case "seq":
			if p.Decision != string(want) {
				t.Fatalf("seq decision = %q, want %q", p.Decision, want)
			}
		case "fixed":
			if p.State != "completed" || p.Done != 12 || p.Decision != string(core.Exhausted) {
				t.Fatalf("fixed = %+v", p)
			}
		}
	}
	var dup int
	if err := h.pg.Pool.QueryRow(ctx, `
SELECT count(*) FROM (SELECT scenario, trial_index FROM trial_results WHERE run_id = $1
GROUP BY 1, 2 HAVING count(*) > 1) d`, string(st.Run.ID)).Scan(&dup); err != nil || dup != 0 {
		t.Fatalf("duplicate results: %d, %v", dup, err)
	}
}

// TestExhaustiveEnqueuesOneScheduleAtATime: exploration scenarios get one
// task at a time with the explorer's next prefix, and stop when the
// explorer is done (before trials.count).
func TestExhaustiveEnqueuesOneScheduleAtATime(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(nil, false)
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "explore", count: 10, exhaustive: true})
	st := submit(t, c, b, 9)
	ctx := context.Background()
	w := registerWorker(t, c, "explorer")
	exec := &fakeExecutor{name: "explorer"}
	var prefixes []string
	for {
		leases, err := c.Lease(ctx, w, 8, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(leases) == 0 {
			break
		}
		if len(leases) != 1 {
			t.Fatalf("exhaustive scenario offered %d tasks at once", len(leases))
		}
		prefixes = append(prefixes, fmt.Sprint(leases[0].Task.SchedulePrefix))
		if err := completeLease(t, h, c, exec, leases[0]); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(prefixes) != "[[] [a] [b]]" {
		t.Fatalf("prefixes = %v", prefixes)
	}
	final, _ := c.Status(ctx, st.Run.ID)
	if final.Run.State != model.RunCompleted || final.Scenarios[0].Done != 3 {
		t.Fatalf("final = %+v", final)
	}
}

// TestCancelRun: pending tasks are cancelled immediately, a leased task
// learns about it through its heartbeat, and the run is cancelled once the
// worker acknowledges.
func TestCancelRun(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(nil, false)
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "long", count: 5})
	st := submit(t, c, b, 4)
	ctx := context.Background()
	w := registerWorker(t, c, "w")
	leases, err := c.Lease(ctx, w, 1, 0)
	if err != nil || len(leases) != 1 {
		t.Fatal(leases, err)
	}
	cs, err := c.Cancel(ctx, st.Run.ID, "operator")
	if err != nil {
		t.Fatal(err)
	}
	if cs.Run.State != model.RunCancelling || cs.Scenarios[0].Cancelled != 4 {
		t.Fatalf("after cancel = %s %+v", cs.Run.State, cs.Scenarios[0])
	}
	hb, err := c.Heartbeat(ctx, leases[0].Lease.Token)
	if err != nil || !hb.Cancel {
		t.Fatalf("heartbeat = %+v, %v; want cancel", hb, err)
	}
	if more, _ := c.Lease(ctx, w, 5, 0); len(more) != 0 {
		t.Fatal("cancelled run still hands out tasks")
	}
	acc, err := c.Fail(ctx, leases[0].Lease.Token, &FailRequest{Error: "cancelled", Retryable: true})
	if err != nil || acc.State != taskCancelled {
		t.Fatalf("ack = %+v, %v", acc, err)
	}
	final, _ := c.Status(ctx, st.Run.ID)
	if final.Run.State != model.RunCancelled || final.Run.Finished == nil {
		t.Fatalf("final = %+v", final.Run)
	}
	if _, err := c.Cancel(ctx, st.Run.ID, "operator"); err != nil {
		t.Fatalf("second cancel should be a no-op: %v", err)
	}
	audit, err := listAudit(h, st.Run.ID)
	if err != nil || !contains(audit, "cancel") || !contains(audit, "submit") {
		t.Fatalf("audit actions = %v, %v", audit, err)
	}
}

func listAudit(h *harness, run ids.RunID) ([]string, error) {
	rows, err := h.pg.Pool.Query(context.Background(), "SELECT action FROM audit_log WHERE run_id = $1 ORDER BY id", string(run))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// TestSubmitRefusals: the guard's refusal and invalid bundles create
// nothing.
func TestSubmitRefusals(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(nil, false)
	ctx := context.Background()
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "x", count: 2})
	h.guard.refuse = true
	if _, err := c.Submit(ctx, &SubmitRequest{Bundle: b}); !errs.Is(err, errs.KindGuard) {
		t.Fatalf("guard refusal = %v", err)
	}
	h.guard.refuse = false
	bad := b
	bad.Scenarios = append([]spec.Document(nil), b.Scenarios...)
	bad.Scenarios[0].Bytes = []byte("apiVersion: crucible/v1alpha1\nkind: Scenario\n")
	if _, err := c.Submit(ctx, &SubmitRequest{Bundle: bad}); !errs.Is(err, errs.KindInvalidSpec) {
		t.Fatalf("tampered bundle = %v", err)
	}
	var n int
	if err := h.pg.Pool.QueryRow(ctx, "SELECT count(*) FROM runs").Scan(&n); err != nil || n != 0 {
		t.Fatalf("runs after refusals = %d, %v", n, err)
	}
	if len(h.guard.calls) != 1 || h.guard.calls[0].Env.Metadata.Name != "ci" || len(h.guard.calls[0].Scenarios) != 1 {
		t.Fatalf("guard calls = %+v", h.guard.calls)
	}
}

// TestSubmitTrialsOverrideBelowMinTrials: `crucible run --coordinator
// --trials 3` on a sequential scenario whose minTrials (5) exceeds the
// override is accepted, as in a local run: the coordinator derives the
// stopping rule through spec.Trials.WithCount, which clamps minTrials to the
// budget, and plans three trials.
func TestSubmitTrialsOverrideBelowMinTrials(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(nil, false)
	ctx := context.Background()
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "seq", count: 20, sequential: true})
	sd := seed.Seed(9)
	st, err := c.Submit(ctx, &SubmitRequest{Label: "override", Seed: &sd, Bundle: b, Trials: 3})
	if err != nil {
		t.Fatalf("submit with --trials 3: %v", err)
	}
	var planned int
	if err := h.pg.Pool.QueryRow(ctx, "SELECT planned_trials FROM run_scenarios WHERE run_id = $1 AND scenario = 'seq'",
		string(st.Run.ID)).Scan(&planned); err != nil {
		t.Fatal(err)
	}
	if planned != 3 {
		t.Fatalf("planned_trials = %d, want 3", planned)
	}
}
