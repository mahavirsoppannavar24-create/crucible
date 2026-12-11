package sched

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
)

func TestNewReturnsNilWithoutConcurrency(t *testing.T) {
	tr, _ := newTrial(2, spec.StrategyNone, nil)
	s, err := New(tr, nil)
	if err != nil || s != nil {
		t.Fatalf("strategy none: got (%v, %v), want (nil, nil)", s, err)
	}
	tr.Scenario.Spec.Concurrency = nil
	s, err = New(tr, nil)
	if err != nil || s != nil {
		t.Fatalf("no concurrency: got (%v, %v), want (nil, nil)", s, err)
	}
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	tr, _ := newTrial(2, spec.Strategy("bogus"), nil)
	if _, err := New(tr, nil); !errs.Is(err, errs.KindInvalidSpec) {
		t.Fatalf("unknown strategy: got %v, want invalid_spec", err)
	}
	tr, _ = newTrial(2, spec.StrategyPCT, func(c *spec.Concurrency) { c.Hold = []string{"nope"} })
	if _, err := New(tr, nil); !errs.Is(err, errs.KindInvalidSpec) {
		t.Fatalf("undeclared hold upstream: got %v, want invalid_spec", err)
	}
	tr, _ = newTrial(2, spec.StrategyPCT, func(c *spec.Concurrency) { c.StallTimeout = "10ms" })
	if _, err := New(tr, nil); !errs.Is(err, errs.KindInvalidSpec) {
		t.Fatalf("stall <= settle: got %v, want invalid_spec", err)
	}
}

func TestControlsDefaultHoldSetIsHTTPUpstreams(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyRandom, nil)
	h := newHarness(t, tr, j, nil)
	if !h.s.Controls(h.req("s#0", "api", 0)) {
		t.Error("http upstream from attributed session must be controlled")
	}
	if h.s.Controls(h.req("s#0", "llm", 0)) {
		t.Error("llm upstream must not be a scheduling point by default")
	}
	if h.s.Controls(h.req("", "api", 0)) {
		t.Error("unattributed requests must not be controlled")
	}
	tr, j = newTrial(2, spec.StrategyRandom, func(c *spec.Concurrency) { c.Hold = []string{"llm"} })
	h = newHarness(t, tr, j, nil)
	if h.s.Controls(h.req("s#0", "api", 0)) || !h.s.Controls(h.req("s#0", "llm", 0)) {
		t.Error("explicit hold set must replace the default")
	}
}

// The barrier waits for every live session; the decision is taken once the
// settle window passes without change; a released request in flight blocks
// the next decision until Done.
func TestBarrierWaitsForEveryLiveSessionAndInFlight(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyExhaustive, nil)
	h := newHarness(t, tr, j, nil)
	ctx := context.Background()
	h.s.SessionStarted("s#0")
	h.s.SessionStarted("s#1")

	a0 := h.req("s#0", "api", 0)
	ca0 := h.holdAsync(ctx, a0)
	h.clock.Advance(10 * testSettle)
	if h.steps() != 0 {
		t.Fatal("decided while s#1 was busy")
	}

	b0 := h.req("s#1", "api", 0)
	cb0 := h.holdAsync(ctx, b0)
	h.clock.Advance(testSettle - time.Millisecond)
	if h.steps() != 0 {
		t.Fatal("decided before the settle window elapsed")
	}
	h.clock.Advance(time.Millisecond)
	if h.steps() != 1 {
		t.Fatalf("steps = %d, want 1 after settle", h.steps())
	}
	// Exhaustive picks the smallest choice: s#0@api:0.
	if err := <-ca0; err != nil {
		t.Fatal(err)
	}
	select {
	case <-cb0:
		t.Fatal("s#1 released by a single-release strategy")
	default:
	}

	// a0 is in flight while s#0 issues a concurrent request a1: every live
	// session now has a held request, but nothing is decided until Done(a0).
	a1 := h.req("s#0", "api", 1)
	ca1 := h.holdAsync(ctx, a1)
	h.clock.Advance(10 * testSettle)
	if h.steps() != 1 {
		t.Fatal("decided while a released request was in flight")
	}
	h.s.Done(a0)
	h.s.Done(a0) // idempotent
	h.clock.Advance(testSettle)
	if h.steps() != 2 {
		t.Fatalf("steps = %d, want 2 after Done", h.steps())
	}
	if err := <-ca1; err != nil {
		t.Fatal(err)
	}
	h.s.Done(a1)
	// s#0 is live without a held request again: no barrier.
	h.clock.Advance(10 * testSettle)
	if h.steps() != 2 {
		t.Fatal("decided while s#0 was computing")
	}
	h.s.SessionFinished("s#0")
	h.clock.Advance(testSettle)
	if h.steps() != 3 {
		t.Fatalf("steps = %d, want 3 once s#0 finished", h.steps())
	}
	if err := <-cb0; err != nil {
		t.Fatal(err)
	}
	h.s.Done(b0)
	h.s.SessionFinished("s#1")

	info := h.s.Info()
	if want := []string{"s#0@api:0", "s#0@api:1", "s#1@api:0"}; !slices.Equal(info.Choices, want) {
		t.Fatalf("choices = %v, want %v", info.Choices, want)
	}
	if want := [][]string{{"s#0@api:0", "s#1@api:0"}, {"s#0@api:1", "s#1@api:0"}, {"s#1@api:0"}}; !equalNested(info.Enabled, want) {
		t.Fatalf("enabled = %v, want %v", info.Enabled, want)
	}
	if !info.Reproducible {
		t.Fatal("schedule without stall must be reproducible")
	}
	if len(h.events(journal.KindStall)) != 0 {
		t.Fatal("unexpected stall")
	}
}

// Any change during the settle window restarts it.
func TestSettleWindowRestartsOnChange(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyRace, nil)
	h := newHarness(t, tr, j, nil)
	ctx := context.Background()
	h.s.SessionStarted("s#0")
	h.s.SessionStarted("s#1")
	h.holdAsync(ctx, h.req("s#0", "api", 0))
	h.holdAsync(ctx, h.req("s#1", "api", 0))
	h.clock.Advance(15 * time.Millisecond)
	// s#0 issues a concurrent second request 15ms into the window.
	h.holdAsync(ctx, h.req("s#0", "api", 1))
	h.clock.Advance(10 * time.Millisecond) // 25ms: past the original deadline
	if h.steps() != 0 {
		t.Fatal("settle window was not restarted by the new hold")
	}
	h.clock.Advance(10 * time.Millisecond) // 35ms: 20ms after the last change
	if h.steps() != 1 {
		t.Fatalf("steps = %d, want 1", h.steps())
	}
	info := h.s.Info()
	if want := "s#0@api:0+s#0@api:1+s#1@api:0"; info.Choices[0] != want {
		t.Fatalf("race choice = %q, want %q (the restart let the late request join)", info.Choices[0], want)
	}
}

// A session that never reaches the boundary triggers a stall: sched.stall
// lists it, the held requests are decided as a partial decision, and the
// schedule is marked not reproducible.
func TestStallDecidesPartiallyAndMarksNotReproducible(t *testing.T) {
	tr, j := newTrial(3, spec.StrategyExhaustive, nil)
	h := newHarness(t, tr, j, nil)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		h.s.SessionStarted(key(i))
	}
	c0 := h.holdAsync(ctx, h.req("s#0", "api", 0))
	h.holdAsync(ctx, h.req("s#2", "api", 0))
	// s#1 is busy (e.g. waiting on a model call that is not scheduled).
	h.clock.Advance(testStall - time.Millisecond)
	if h.steps() != 0 {
		t.Fatal("decided before the stall timeout")
	}
	h.clock.Advance(time.Millisecond)
	if h.steps() != 1 {
		t.Fatalf("steps = %d, want 1 after stall", h.steps())
	}
	if err := <-c0; err != nil {
		t.Fatal(err)
	}
	stalls := h.events(journal.KindStall)
	if len(stalls) != 1 || stalls[0].Stall.Step != 1 || !slices.Equal(stalls[0].Stall.Busy, []string{"s#1"}) {
		t.Fatalf("stall events = %+v", stalls)
	}
	rels := h.events(journal.KindRelease)
	if len(rels) != 1 || !rels[0].Release.Partial || rels[0].Seq < stalls[0].Seq {
		t.Fatalf("release = %+v, want one partial release after the stall", rels)
	}
	if got := rels[0].Release.Enabled; len(got) != 2 {
		t.Fatalf("partial enabled set = %+v, want the two held requests", got)
	}
	if h.s.Info().Reproducible {
		t.Fatal("stalled schedule reported reproducible")
	}
}

func TestHoldCancellationRemovesRequest(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyExhaustive, nil)
	h := newHarness(t, tr, j, nil)
	h.s.SessionStarted("s#0")
	h.s.SessionStarted("s#1")
	ctx, cancel := context.WithCancel(context.Background())
	c0 := h.holdAsync(ctx, h.req("s#0", "api", 0))
	cancel()
	if err := <-c0; !errors.Is(err, context.Canceled) {
		t.Fatalf("Hold after cancel = %v, want context.Canceled", err)
	}
	if h.heldCount() != 0 {
		t.Fatal("cancelled request still held")
	}
	// The cancelled request is never released, and the stall timer does not
	// fire a decision on an empty held set.
	h.clock.Advance(2 * testStall)
	if h.steps() != 0 || len(h.events(journal.KindStall)) != 0 {
		t.Fatal("decision or stall without held requests")
	}
	// Hold on an already-cancelled context returns immediately.
	if err := h.s.Hold(ctx, h.req("s#1", "api", 0)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Hold(cancelled ctx) = %v", err)
	}
}

func TestRaceReleasesEveryHeldRequest(t *testing.T) {
	tr, j := newTrial(3, spec.StrategyRace, nil)
	h := newHarness(t, tr, j, nil)
	h.runScripted([]int{1, 1, 1})
	info := h.s.Info()
	if want := []string{"s#0@api:0+s#1@api:0+s#2@api:0"}; !slices.Equal(info.Choices, want) {
		t.Fatalf("choices = %v, want %v", info.Choices, want)
	}
	rels := h.events(journal.KindRelease)
	if len(rels) != 1 || len(rels[0].Release.Chosen) != 3 || rels[0].Release.Strategy != spec.StrategyRace {
		t.Fatalf("release = %+v", rels)
	}
}

// Every hold precedes its release, every release names held requests, and
// steps are numbered 1..n.
func TestJournalOrderingInvariants(t *testing.T) {
	tr, j := newTrial(3, spec.StrategyRandom, nil)
	h := newHarness(t, tr, j, nil)
	h.runScripted([]int{2, 3, 1})
	holdSeq := map[uint64]uint64{}
	step := 0
	released := 0
	for _, e := range j.Recorder.Events() {
		switch e.Kind {
		case journal.KindHold:
			holdSeq[e.Exchange] = e.Seq
		case journal.KindRelease:
			step++
			if e.Release.Step != step {
				t.Fatalf("release step %d, want %d", e.Release.Step, step)
			}
			for _, c := range e.Release.Chosen {
				hs, ok := holdSeq[c.Exchange]
				if !ok || hs > e.Seq {
					t.Fatalf("release of exchange %d without earlier hold", c.Exchange)
				}
				released++
			}
		}
	}
	if released != 6 || len(holdSeq) != 6 {
		t.Fatalf("released %d of %d held, want 6", released, len(holdSeq))
	}
}

func TestPCTReproducibleAcrossRuns(t *testing.T) {
	run := func() []string {
		tr, j := newTrial(3, spec.StrategyPCT, func(c *spec.Concurrency) { c.Depth = 3; c.MaxSteps = 9 })
		tr.Seed = seed.Seed(0xC0FFEE)
		h := newHarness(t, tr, j, nil)
		h.runScripted([]int{3, 3, 3})
		info := h.s.Info()
		if !info.Reproducible || len(info.Choices) != 9 {
			t.Fatalf("info = %+v", info)
		}
		return info.Choices
	}
	first := run()
	for i := 0; i < 49; i++ {
		if got := run(); !slices.Equal(got, first) {
			t.Fatalf("run %d: choices %v differ from %v", i+2, got, first)
		}
	}
}

// With the system clock the same scripted behaviour yields the same schedule
// as the deterministic clock: the barrier, not timing, decides the order.
func TestSystemClockMatchesFakeClock(t *testing.T) {
	mut := func(c *spec.Concurrency) { c.Settle = "2ms" }
	fake := func() []string {
		tr, j := newTrial(3, spec.StrategyRandom, mut)
		h := newHarness(t, tr, j, nil)
		h.runScripted([]int{2, 2, 2})
		return h.s.Info().Choices
	}()
	for run := 0; run < 3; run++ {
		tr, _ := newTrial(3, spec.StrategyRandom, mut)
		sch, err := New(tr, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		var wg sync.WaitGroup
		for i := 0; i < 3; i++ {
			sch.SessionStarted(key(i))
		}
		var exch uint64
		var mu sync.Mutex
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func(k string) {
				defer wg.Done()
				for seq := 0; seq < 2; seq++ {
					mu.Lock()
					exch++
					r := &interpose.Request{Exchange: exch, Session: k, Upstream: "api", SessionSeq: seq}
					mu.Unlock()
					if err := sch.Hold(ctx, r); err != nil {
						t.Error(err)
						return
					}
					sch.Done(r)
				}
				sch.SessionFinished(k)
			}(key(i))
		}
		wg.Wait()
		cancel()
		if got := sch.Info().Choices; !slices.Equal(got, fake) {
			t.Fatalf("system clock run %d: %v, fake clock: %v", run, got, fake)
		}
	}
}

// Each session is released first in roughly 1/n of the seeds: the initial
// priorities are a uniform permutation.
func TestPCTFirstChoiceDistribution(t *testing.T) {
	const n, seeds = 3, 900
	counts := map[string]int{}
	for i := 0; i < seeds; i++ {
		tr, j := newTrial(n, spec.StrategyPCT, nil)
		tr.Seed = seed.Trial(seed.Seed(7), "dist", i)
		h := newHarness(t, tr, j, nil)
		h.runScripted([]int{1, 1, 1})
		counts[strings.SplitN(h.s.Info().Choices[0], "@", 2)[0]]++
	}
	for i := 0; i < n; i++ {
		c := counts[key(i)]
		// Expected 300, standard deviation ~14; +-60 is beyond 4 sigma.
		if c < seeds/n-60 || c > seeds/n+60 {
			t.Errorf("session %s first in %d of %d seeds (counts %v)", key(i), c, seeds, counts)
		}
	}
}

// With depth 1 there are no change points: the highest-priority session
// runs to completion, then the next, and so on.
func TestPCTDepthOneRunsSessionsInPriorityOrder(t *testing.T) {
	for sd := uint64(1); sd <= 20; sd++ {
		tr, j := newTrial(3, spec.StrategyPCT, func(c *spec.Concurrency) { c.Depth = 1 })
		tr.Seed = seed.Seed(sd)
		h := newHarness(t, tr, j, nil)
		h.runScripted([]int{2, 2, 2})
		var order []string
		for _, c := range h.s.Info().Choices {
			sess := strings.SplitN(c, "@", 2)[0]
			if len(order) == 0 || order[len(order)-1] != sess {
				order = append(order, sess)
			}
		}
		if len(order) != 3 {
			t.Fatalf("seed %d: sessions interleaved without change points: %v", sd, h.s.Info().Choices)
		}
		// The order is the priority order drawn from the schedule seed.
		prio, _ := pctPlan(seed.Schedule(tr.Seed).Rand(), []string{"s#0", "s#1", "s#2"}, 1, 16)
		for i := 1; i < len(order); i++ {
			if prio[order[i-1]] < prio[order[i]] {
				t.Fatalf("seed %d: order %v violates priorities %v", sd, order, prio)
			}
		}
	}
}

// A change point demotes the chosen session below every initial priority.
func TestPCTChangePointDemotesChosenSession(t *testing.T) {
	// Find a seed whose single change point (depth 2) falls on step 1.
	for sd := uint64(1); sd < 10000; sd++ {
		tr, j := newTrial(2, spec.StrategyPCT, func(c *spec.Concurrency) { c.MaxSteps = 4 })
		tr.Seed = seed.Seed(sd)
		prio, change := pctPlan(seed.Schedule(tr.Seed).Rand(), []string{"s#0", "s#1"}, 2, 4)
		if change[1] != 1 {
			continue
		}
		top := "s#0"
		if prio["s#1"] > prio["s#0"] {
			top = "s#1"
		}
		h := newHarness(t, tr, j, nil)
		h.runScripted([]int{2, 2})
		ch := h.s.Info().Choices
		// Step 1 releases the top session, which is then demoted, so step 2
		// releases the other session.
		if !strings.HasPrefix(ch[0], top+"@") || strings.HasPrefix(ch[1], top+"@") {
			t.Fatalf("seed %d: choices %v, top %s, change points %v", sd, ch, top, change)
		}
		return
	}
	t.Fatal("no seed with a change point at step 1")
}

func TestForcedPrefixIsFollowed(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyExhaustive, nil)
	prefix := []string{"s#1@api:0", "s#0@api:0", "s#1@api:1"}
	h := newHarness(t, tr, j, prefix)
	h.runScripted([]int{2, 2})
	info := h.s.Info()
	if want := []string{"s#1@api:0", "s#0@api:0", "s#1@api:1", "s#0@api:1"}; !slices.Equal(info.Choices, want) {
		t.Fatalf("choices = %v, want %v", info.Choices, want)
	}
	if !info.Reproducible || !slices.Equal(info.Prefix, prefix) {
		t.Fatalf("info = %+v", info)
	}
	for i, e := range h.events(journal.KindRelease) {
		if e.Release.Forced != (i < len(prefix)) {
			t.Fatalf("release %d forced = %v", i+1, e.Release.Forced)
		}
	}
	if len(h.events(journal.KindNote)) != 0 {
		t.Fatal("unexpected note")
	}
}

func TestForcedChoiceNotEnabledDegradesAndIsReported(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyExhaustive, nil)
	prefix := []string{"s#1@api:0", "s#9@api:0", "s#0@api:0"}
	h := newHarness(t, tr, j, prefix)
	h.runScripted([]int{1, 1})
	info := h.s.Info()
	if want := []string{"s#1@api:0", "s#0@api:0"}; !slices.Equal(info.Choices, want) {
		t.Fatalf("choices = %v, want %v", info.Choices, want)
	}
	if info.Reproducible {
		t.Fatal("prefix that was not followed reported reproducible")
	}
	notes := h.events(journal.KindNote)
	if len(notes) != 1 || notes[0].Note.Code != NotePrefixNotFollowed || !strings.Contains(notes[0].Note.Message, `"s#9@api:0"`) {
		t.Fatalf("notes = %+v", notes)
	}
	rels := h.events(journal.KindRelease)
	if !rels[0].Release.Forced || rels[1].Release.Forced {
		t.Fatal("only the followed choice may be marked forced")
	}
}

func TestUnconsumedPrefixIsReported(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyRandom, nil)
	prefix := []string{"s#0@api:0", "s#1@api:0", "s#1@api:1"}
	h := newHarness(t, tr, j, prefix)
	h.runScripted([]int{1, 1})
	if h.s.Info().Reproducible {
		t.Fatal("unconsumed prefix reported reproducible")
	}
	notes := h.events(journal.KindNote)
	if len(notes) != 1 || notes[0].Note.Code != NotePrefixNotFollowed || !strings.Contains(notes[0].Note.Message, "never reached") {
		t.Fatalf("notes = %+v", notes)
	}
}

// A recorded race decision ("a+b") replays as one decision.
func TestForcedRaceChoice(t *testing.T) {
	tr, j := newTrial(2, spec.StrategyRace, nil)
	h := newHarness(t, tr, j, []string{"s#0@api:0+s#1@api:0"})
	h.runScripted([]int{1, 1})
	info := h.s.Info()
	if !slices.Equal(info.Choices, []string{"s#0@api:0+s#1@api:0"}) || !info.Reproducible {
		t.Fatalf("info = %+v", info)
	}
}

// Exhaustive exploration with NextSchedule enumerates every interleaving
// exactly once and terminates.
func TestExhaustiveEnumerationCounts(t *testing.T) {
	cases := []struct {
		name string
		plan []int
		want int
	}{
		{"2 sessions x 2 requests", []int{2, 2}, 6},
		{"3 sessions x 1 request", []int{1, 1, 1}, 6},
		{"2 sessions x 3 requests", []int{3, 3}, 20},
		{"1 session", []int{3}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seen := map[string]bool{}
			prefix, ok := NextSchedule(nil)
			for ok {
				if len(seen) > 100 {
					t.Fatal("exploration does not terminate")
				}
				tr, j := newTrial(len(tc.plan), spec.StrategyExhaustive, nil)
				h := newHarness(t, tr, j, prefix)
				h.runScripted(tc.plan)
				info := h.s.Info()
				if !info.Reproducible {
					t.Fatalf("prefix %v not followed: %+v", prefix, info)
				}
				k := strings.Join(info.Choices, " ")
				if seen[k] {
					t.Fatalf("schedule repeated: %s", k)
				}
				seen[k] = true
				prefix, ok = NextSchedule(info)
			}
			if len(seen) != tc.want {
				t.Fatalf("explored %d schedules, want %d: %v", len(seen), tc.want, seen)
			}
		})
	}
}

func equalNested(a, b [][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// A session's concurrent requests reach Hold on their own goroutines, in
// either order. The enabled set, the strategy's choice and a forced prefix
// must not depend on that order: the queue is ordered by (upstream,
// SessionSeq), not by Hold-call order.
func TestSessionQueueOrderIsIndependentOfHoldCallOrder(t *testing.T) {
	type held struct {
		upstream string
		seq      int
	}
	cases := []struct {
		name    string
		holds   []held // s#0's requests, in Hold-call order
		forced  []string
		enabled []string
		choices []string
	}{
		{"same upstream, arrival order", []held{{"api", 0}, {"api", 1}}, nil,
			[]string{"s#0@api:0", "s#1@api:0"}, []string{"s#0@api:0", "s#0@api:1", "s#1@api:0"}},
		{"same upstream, reversed", []held{{"api", 1}, {"api", 0}}, nil,
			[]string{"s#0@api:0", "s#1@api:0"}, []string{"s#0@api:0", "s#0@api:1", "s#1@api:0"}},
		{"two upstreams, arrival order", []held{{"api", 0}, {"llm", 0}}, nil,
			[]string{"s#0@api:0", "s#1@api:0"}, []string{"s#0@api:0", "s#0@llm:0", "s#1@api:0"}},
		{"two upstreams, reversed", []held{{"llm", 0}, {"api", 0}}, nil,
			[]string{"s#0@api:0", "s#1@api:0"}, []string{"s#0@api:0", "s#0@llm:0", "s#1@api:0"}},
		{"forced prefix, reversed", []held{{"api", 1}, {"api", 0}}, []string{"s#1@api:0", "s#0@api:0", "s#0@api:1"},
			[]string{"s#0@api:0", "s#1@api:0"}, []string{"s#1@api:0", "s#0@api:0", "s#0@api:1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr, j := newTrial(2, spec.StrategyExhaustive, func(c *spec.Concurrency) { c.Hold = []string{"api", "llm"} })
			h := newHarness(t, tr, j, tc.forced)
			ctx := context.Background()
			h.s.SessionStarted("s#0")
			h.s.SessionStarted("s#1")
			var reqs []*interpose.Request
			var chans []<-chan error
			for _, x := range tc.holds {
				r := h.req("s#0", x.upstream, x.seq)
				reqs = append(reqs, r)
				chans = append(chans, h.holdAsync(ctx, r))
			}
			r1 := h.req("s#1", "api", 0)
			reqs = append(reqs, r1)
			chans = append(chans, h.holdAsync(ctx, r1))

			remaining := map[string]int{"s#0": len(tc.holds), "s#1": 1}
			// Release one decision at a time and complete the released
			// request, so the next decision can be taken.
			for step := 1; step <= len(reqs); step++ {
				h.clock.Advance(testSettle)
				if h.steps() != step {
					t.Fatalf("steps = %d, want %d", h.steps(), step)
				}
				h.s.mu.Lock()
				var released []*interpose.Request
				for _, p := range h.s.inflight {
					released = append(released, p.req)
				}
				h.s.mu.Unlock()
				if len(released) != 1 {
					t.Fatalf("step %d released %d requests", step, len(released))
				}
				h.s.Done(released[0])
				// A session whose requests have all been released finishes,
				// so the barrier does not wait for it.
				if remaining[released[0].Session]--; remaining[released[0].Session] == 0 {
					h.s.SessionFinished(released[0].Session)
				}
			}
			for _, ch := range chans {
				if err := <-ch; err != nil {
					t.Fatal(err)
				}
			}
			h.s.SessionFinished("s#0")
			h.s.SessionFinished("s#1")
			info := h.s.Info()
			if !slices.Equal(info.Enabled[0], tc.enabled) {
				t.Fatalf("first enabled set = %v, want %v", info.Enabled[0], tc.enabled)
			}
			if !slices.Equal(info.Choices, tc.choices) {
				t.Fatalf("choices = %v, want %v", info.Choices, tc.choices)
			}
			if !info.Reproducible {
				t.Fatal("schedule marked not reproducible")
			}
		})
	}
}

// TestRacePlansReleasedRequestsInChoiceOrder: a race decision releases every
// held request, but they leave Hold one at a time, in the order of the
// recorded choice, each after the previous one was planned. Trial-scope
// fault counters therefore see the requests in an order fixed by the
// schedule, not by which goroutine wins. Without the sequencing all four
// goroutines leave Hold together and the order below is arbitrary.
func TestRacePlansReleasedRequestsInChoiceOrder(t *testing.T) {
	for iter := 0; iter < 25; iter++ {
		tr, j := newTrial(4, spec.StrategyRace, nil)
		h := newHarness(t, tr, j, nil)
		ctx := context.Background()
		var (
			mu      sync.Mutex
			planned []string
			wg      sync.WaitGroup
		)
		// Hold in reverse key order, so arrival order differs from choice
		// order.
		reqs := make([]*interpose.Request, 4)
		for i := 3; i >= 0; i-- {
			h.s.SessionStarted(key(i))
		}
		for i := 3; i >= 0; i-- {
			reqs[i] = h.req(key(i), "api", 0)
			ch := h.holdAsync(ctx, reqs[i])
			wg.Add(1)
			go func(i int, r *interpose.Request, ch <-chan error) {
				defer wg.Done()
				if err := <-ch; err != nil {
					t.Error(err)
					return
				}
				// "Planning": record the order, yield to provoke a race, and
				// report the request planned.
				mu.Lock()
				planned = append(planned, r.Session)
				mu.Unlock()
				time.Sleep(time.Duration(4-i) * 100 * time.Microsecond)
				h.s.Planned(r)
			}(i, reqs[i], ch)
		}
		h.clock.Advance(testSettle)
		wg.Wait()
		if want := []string{"s#0", "s#1", "s#2", "s#3"}; !slices.Equal(planned, want) {
			t.Fatalf("iteration %d: planning order %v, want %v", iter, planned, want)
		}
		for _, r := range reqs {
			h.s.Done(r)
		}
		if info := h.s.Info(); !info.Reproducible || len(info.Choices) != 1 {
			t.Fatalf("schedule %+v", info)
		}
	}
}

// A request released by a race decision whose context ends before its
// planning turn still waits for the requests ahead of it, and Done ends a
// turn that never reached Planned, so neither blocks the decision.
func TestRacePlanningTurnSurvivesCancellationAndMissingPlanned(t *testing.T) {
	tr, j := newTrial(3, spec.StrategyRace, nil)
	h := newHarness(t, tr, j, nil)
	for i := 0; i < 3; i++ {
		h.s.SessionStarted(key(i))
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	r0, r1, r2 := h.req(key(0), "api", 0), h.req(key(1), "api", 0), h.req(key(2), "api", 0)
	c0 := h.holdAsync(context.Background(), r0)
	c1 := h.holdAsync(context.Background(), r1)
	c2 := h.holdAsync(ctx2, r2)
	h.clock.Advance(testSettle)
	if err := <-c0; err != nil {
		t.Fatal(err)
	}
	cancel2()
	select {
	case <-c1:
		t.Fatal("s#1 left Hold before s#0 was planned")
	case <-c2:
		t.Fatal("s#2 left Hold before its turn although it was released")
	case <-time.After(20 * time.Millisecond):
	}
	// s#0 never reports Planned (for example the proxy aborted); its Done
	// ends the turn.
	h.s.Done(r0)
	if err := <-c1; err != nil {
		t.Fatal(err)
	}
	h.s.Planned(r1)
	if err := <-c2; err != nil {
		t.Fatalf("released request whose context ended: Hold = %v, want nil (it is in flight)", err)
	}
	h.s.Planned(r2)
	h.s.Done(r1)
	h.s.Done(r2)
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	if h.s.planning != nil || len(h.s.planQueue) != 0 || len(h.s.inflight) != 0 {
		t.Fatalf("planning %v, queue %d, in flight %d", h.s.planning, len(h.s.planQueue), len(h.s.inflight))
	}
}
