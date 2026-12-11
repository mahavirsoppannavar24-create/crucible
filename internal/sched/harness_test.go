package sched

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// fakeClock is a manually advanced Clock. Advance runs due callbacks in
// deadline order on the calling goroutine, including timers armed by those
// callbacks when they fall due within the advanced interval.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Duration
	seq    int
	timers []*fakeTimer
}

type fakeTimer struct {
	c       *fakeClock
	at      time.Duration
	seq     int
	f       func()
	stopped bool
	fired   bool
}

func (c *fakeClock) AfterFunc(d time.Duration, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	t := &fakeTimer{c: c, at: c.now + d, seq: c.seq, f: f}
	c.timers = append(c.timers, t)
	return t
}

func (t *fakeTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	active := !t.stopped && !t.fired
	t.stopped = true
	return active
}

func (c *fakeClock) Now() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now + d
	c.mu.Unlock()
	for {
		c.mu.Lock()
		var next *fakeTimer
		live := c.timers[:0]
		for _, t := range c.timers {
			if t.stopped || t.fired {
				continue
			}
			live = append(live, t)
			if t.at <= target && (next == nil || t.at < next.at || (t.at == next.at && t.seq < next.seq)) {
				next = t
			}
		}
		c.timers = live
		if next == nil {
			c.now = target
			c.mu.Unlock()
			return
		}
		c.now = next.at
		next.fired = true
		c.mu.Unlock()
		next.f()
	}
}

const (
	testSettle = 20 * time.Millisecond
	testStall  = time.Second
)

// newTrial builds a trial with one session group "s" of n replicas (keys
// s#0..s#n-1), an http upstream "api" and an llm upstream "llm".
func newTrial(n int, strategy spec.Strategy, mut func(*spec.Concurrency)) (*core.TrialEnv, *testkit.Journal) {
	j := testkit.NewJournal()
	c := &spec.Concurrency{Strategy: strategy, Settle: "20ms", StallTimeout: "1s", Depth: 2, MaxSteps: 16}
	if mut != nil {
		mut(c)
	}
	sc := &spec.Scenario{
		Metadata: spec.Metadata{Name: "sched-test"},
		Spec: spec.ScenarioSpec{
			Upstreams:   []string{"api", "llm"},
			Sessions:    []spec.SessionSpec{{Name: "s", Replicas: n}},
			Concurrency: c,
		},
	}
	env := &spec.Environment{Spec: spec.EnvironmentSpec{Upstreams: []spec.Upstream{
		{Name: "api", Kind: spec.UpstreamHTTP},
		{Name: "llm", Kind: spec.UpstreamLLM},
	}}}
	return &core.TrialEnv{Scenario: sc, Env: env, Seed: seed.Seed(42), Journal: j.Recorder, Blobs: j.Blobs, Redactor: testkit.NopRedactor{}}, j
}

func key(i int) string { return fmt.Sprintf("s#%d", i) }

type harness struct {
	t     testing.TB
	s     *Scheduler
	clock *fakeClock
	j     *testkit.Journal
	exch  atomic.Uint64
}

func newHarness(t testing.TB, tr *core.TrialEnv, j *testkit.Journal, forced []string) *harness {
	t.Helper()
	clock := &fakeClock{}
	s, err := NewWithOptions(tr, forced, Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	if s == nil {
		t.Fatal("expected a scheduler")
	}
	return &harness{t: t, s: s, clock: clock, j: j}
}

func (h *harness) req(session, upstream string, seq int) *interpose.Request {
	return &interpose.Request{Exchange: h.exch.Add(1), Session: session, Upstream: upstream, SessionSeq: seq}
}

// waitUntil polls cond (real time) until it holds.
func (h *harness) waitUntil(what string, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Microsecond)
	}
}

func (h *harness) heldCount() int {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	return len(h.s.held)
}

func (h *harness) steps() int {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	return h.s.step
}

// holdAsync issues Hold on a goroutine and waits until the request is held.
// It waits for the scheduler's own state, read under its lock, rather than
// for the hold event: Hold journals the event before it queues the request
// and re-evaluates the barrier in the same critical section, so a test that
// advanced the clock as soon as the event appeared could run before the
// settle timer was armed and observe no decision.
func (h *harness) holdAsync(ctx context.Context, r *interpose.Request) <-chan error {
	h.t.Helper()
	ch := make(chan error, 1)
	go func() { ch <- h.s.Hold(ctx, r) }()
	h.waitUntil("hold of "+r.Session, func() bool {
		h.s.mu.Lock()
		defer h.s.mu.Unlock()
		_, held := h.s.held[r.Exchange]
		_, released := h.s.inflight[r.Exchange]
		return held || released
	})
	return ch
}

func (h *harness) events(kind journal.Kind) []journal.Event {
	var out []journal.Event
	for _, e := range h.j.Recorder.Events() {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

// runScripted runs sessions that each issue plan[i] sequential requests to
// "api" (Hold, then Done), driving the fake clock whenever the barrier is
// reached. It returns after every session finished.
func (h *harness) runScripted(plan []int) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range plan {
		h.s.SessionStarted(key(i))
	}
	var wg sync.WaitGroup
	var finished atomic.Int32
	errc := make(chan error, len(plan))
	for i, n := range plan {
		wg.Add(1)
		go func(k string, n int) {
			defer wg.Done()
			defer finished.Add(1)
			for seq := 0; seq < n; seq++ {
				r := h.req(k, "api", seq)
				if err := h.s.Hold(ctx, r); err != nil {
					errc <- err
					return
				}
				h.s.Done(r)
			}
			h.s.SessionFinished(k)
		}(key(i), n)
	}
	for int(finished.Load()) < len(plan) {
		h.waitUntil("barrier or completion", func() bool {
			if int(finished.Load()) == len(plan) {
				return true
			}
			h.s.mu.Lock()
			defer h.s.mu.Unlock()
			return h.s.barrierLocked()
		})
		if int(finished.Load()) == len(plan) {
			break
		}
		h.clock.Advance(testSettle)
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		h.t.Fatalf("session error: %v", err)
	}
}

func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}
