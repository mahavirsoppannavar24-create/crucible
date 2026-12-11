// Package sched implements interleaving control at the API boundary: the
// proxy holds every request a session sends to a scheduled upstream, and the
// scheduler releases held requests one decision at a time in an order chosen
// by a seeded strategy (PCT, uniform random, race, or exhaustive DFS).
//
// # Barrier
//
// A decision is taken only when the system is quiescent from the
// scheduler's point of view:
//
//   - every live session (SessionStarted called, SessionFinished not yet
//     called) has at least one held request,
//   - no request released by an earlier decision is still in flight (Done
//     not yet called), and
//   - nothing changed (hold, cancellation, completion, session start or end)
//     during the settle window. Any change restarts the window.
//
// Waiting for every live session to reach the boundary is what makes the
// enabled set at each step a function of the agents' behaviour rather than of
// their speed, and therefore what makes a schedule reproducible from its seed
// or from its recorded choices. The settle window absorbs requests a session
// issues concurrently (parallel tool calls) and sessions that are just
// starting.
//
// Sessions that were never started through SessionStarted do not take part
// in the barrier, but their held requests are still enabled; sessions that
// have not started yet (startDelay) are not waited for.
//
// # Stalls
//
// A session that computes for longer than stallTimeout without reaching the
// boundary (a slow upstream that is not scheduled, an LLM call, a hung agent)
// would block every other session forever. When the barrier is not reached
// within stallTimeout of the step starting to wait, the scheduler journals
// sched.stall with the busy sessions, decides among the requests that are
// held, marks the decision partial and the schedule not reproducible.
//
// # Choices
//
// A held request is identified by journal.HeldRef.Choice:
// "<session>@<upstream>:<sessionSeq>". The enabled set of a decision holds
// one request per session, the head of its queue; the race strategy is the
// exception and releases every held request at once, recording the sorted
// choices joined with "+". The requests of a race decision reach the
// upstream concurrently, but they pass fault planning one at a time in
// that sorted order (interpose.PlanSequencer), so trial- and session-scope
// occurrence counters follow the seeded decision rather than goroutine
// timing.
//
// A session's queue is ordered by (upstream, SessionSeq), not by the order
// in which requests reached Hold. Every request a session holds at one time
// was issued while the others were still unanswered, so the agent imposes no
// order among them; the order is the scheduler's to choose, and it must not
// depend on goroutine timing. Hold runs on each request's own goroutine, after
// the proxy assigned SessionSeq under its arrival lock, so two concurrent
// requests of one session can call Hold in either order. Arrival time across
// upstreams is a race as well, which is why the upstream name ranks first.
// With this order the enabled set at every step, and therefore a schedule
// reproduced from its seed or forced from recorded choices, depends only on
// which requests are held, not on when they arrived. Within one upstream,
// SessionSeq order is arrival order, so which of two concurrent requests to
// the same upstream carries the lower SessionSeq remains a race; replay
// matches requests by content within the recording's partial order to
// absorb it.
//
// # Forced prefixes
//
// Exhaustive exploration and replay hand the scheduler a forced prefix. At
// step i the scheduler waits for the barrier as usual and then releases
// prefix[i] if it is enabled. A forced choice that is not enabled means the
// trial has left the path the prefix describes; the scheduler journals a
// note, marks the schedule not reproducible, abandons the rest of the prefix
// (later entries describe states this trial will not reach) and continues
// with its strategy. A prefix that is not consumed by the time every session
// has finished is reported the same way. A prefix is never silently ignored.
package sched

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Compile-time checks that the constructors match the core factory types the
// CLI wires into core.Components.
var (
	_ core.SchedulerFactory = New
	_ core.NextSchedule     = NextSchedule
)

// NotePrefixNotFollowed is the note code journaled when a forced choice was
// not enabled at its step, or the trial ended before the prefix was consumed.
const NotePrefixNotFollowed = "sched.prefix_not_followed"

// Timer is a cancellable pending callback.
type Timer interface {
	// Stop prevents the callback from running if it has not started. The
	// scheduler never relies on Stop succeeding: every callback re-validates
	// a generation token under the scheduler lock.
	Stop() bool
}

// Clock creates timers. Production uses the system clock; tests inject a
// manually advanced clock so barrier, settle and stall behaviour is
// deterministic.
type Clock interface {
	AfterFunc(d time.Duration, f func()) Timer
}

type systemClock struct{}

func (systemClock) AfterFunc(d time.Duration, f func()) Timer { return time.AfterFunc(d, f) }

// Options adjusts a scheduler. The zero value is the production
// configuration.
type Options struct {
	// Clock drives the settle and stall timers (default: system clock).
	Clock Clock
}

// New builds the scheduler for one trial. It returns (nil, nil) when the
// scenario declares no concurrency block or strategy none.
func New(trial *core.TrialEnv, forced []string) (interpose.Scheduler, error) {
	s, err := NewWithOptions(trial, forced, Options{})
	if err != nil || s == nil {
		// Never return a typed nil inside the interface.
		return nil, err
	}
	return s, nil
}

// NewWithOptions is New with explicit options (tests inject a clock).
func NewWithOptions(trial *core.TrialEnv, forced []string, opts Options) (*Scheduler, error) {
	const op = "sched.new"
	if trial == nil || trial.Scenario == nil {
		return nil, errs.New(errs.KindInternal, op, "trial environment without scenario")
	}
	c := trial.Scenario.Spec.Concurrency
	if c == nil || c.Strategy == "" || c.Strategy == spec.StrategyNone {
		return nil, nil
	}
	switch c.Strategy {
	case spec.StrategyPCT, spec.StrategyRandom, spec.StrategyRace, spec.StrategyExhaustive:
	default:
		return nil, errs.Newf(errs.KindInvalidSpec, op, "unknown concurrency strategy %q", c.Strategy).
			WithHint("use one of none, pct, random, race, exhaustive")
	}
	if trial.Journal == nil {
		return nil, errs.New(errs.KindInternal, op, "trial environment without journal")
	}
	hold, err := holdSet(trial, c)
	if err != nil {
		return nil, err
	}
	clock := opts.Clock
	if clock == nil {
		clock = systemClock{}
	}
	s := &Scheduler{
		journal:      trial.Journal,
		clock:        clock,
		strategy:     c.Strategy,
		scheduleSeed: seed.Schedule(trial.Seed),
		settle:       c.Settle.Or(spec.DefaultSchedSettle.Std()),
		stall:        c.StallTimeout.Or(spec.DefaultSchedStall.Std()),
		hold:         hold,
		order:        trial.Scenario.SessionKeys(),
		live:         map[string]bool{},
		finished:     map[string]bool{},
		queues:       map[string][]*pending{},
		held:         map[uint64]*pending{},
		inflight:     map[uint64]*pending{},
		reproducible: true,
		prefix:       slices.Clone(forced),
	}
	if s.settle <= 0 {
		// A zero settle window would decide on the first instant the barrier
		// holds; keep a minimal window so concurrent arrivals coalesce.
		s.settle = time.Millisecond
	}
	if s.stall <= s.settle {
		return nil, errs.Newf(errs.KindInvalidSpec, op, "stallTimeout (%s) must exceed settle (%s)", s.stall, s.settle)
	}
	rng := s.scheduleSeed.Rand()
	switch s.strategy {
	case spec.StrategyPCT:
		depth := c.Depth
		if depth == 0 {
			depth = spec.DefaultPCTDepth
		}
		maxSteps := c.MaxSteps
		if maxSteps == 0 {
			maxSteps = spec.DefaultPCTMaxSteps
		}
		if depth < 1 || maxSteps < 1 {
			return nil, errs.Newf(errs.KindInvalidSpec, op, "pct needs depth >= 1 and maxSteps >= 1 (got %d, %d)", depth, maxSteps)
		}
		s.prio, s.changeAt = pctPlan(rng, s.order, depth, maxSteps)
	case spec.StrategyRandom:
		s.rng = rng
	}
	return s, nil
}

// holdSet resolves concurrency.hold, defaulting to every environment
// upstream of kind http so that model-provider calls are not scheduling
// points.
func holdSet(trial *core.TrialEnv, c *spec.Concurrency) (map[string]bool, error) {
	hold := map[string]bool{}
	if len(c.Hold) > 0 {
		for _, u := range c.Hold {
			if trial.Env != nil {
				if _, ok := trial.Env.Upstream(u); !ok {
					return nil, errs.Newf(errs.KindInvalidSpec, "sched.new", "concurrency.hold names upstream %q, which the environment does not declare", u)
				}
			}
			hold[u] = true
		}
		return hold, nil
	}
	if trial.Env == nil {
		return nil, errs.New(errs.KindInternal, "sched.new", "default hold set needs the trial environment")
	}
	for _, u := range trial.Env.Spec.Upstreams {
		if u.Kind == "" || u.Kind == spec.UpstreamHTTP {
			hold[u.Name] = true
		}
	}
	return hold, nil
}

// pctPlan draws the PCT priorities and change points (Burckhardt et al.,
// "A Randomized Scheduler with Probabilistic Guarantees of Finding Bugs",
// ASPLOS 2010). Sessions, in declaration order, receive a random permutation
// of {d, ..., d+n-1}; d-1 distinct change points k_1..k_{d-1} are drawn
// uniformly from [1, maxSteps]. After the decision at step k_i the chosen
// session's priority drops to i, below every initial priority. The draw order
// (permutation first, then change points) is part of the reproduction
// contract.
func pctPlan(rng *rand.Rand, sessions []string, depth, maxSteps int) (map[string]int, map[int]int) {
	prio := make(map[string]int, len(sessions))
	for i, p := range rng.Perm(len(sessions)) {
		prio[sessions[i]] = depth + p
	}
	n := min(depth-1, maxSteps)
	changeAt := make(map[int]int, n)
	for i := 1; i <= n; i++ {
		for {
			k := rng.IntN(maxSteps) + 1
			if _, dup := changeAt[k]; !dup {
				changeAt[k] = i
				break
			}
		}
	}
	return prio, changeAt
}

type pendingState uint8

const (
	stateHeld pendingState = iota
	stateReleased
	stateCancelled
	stateDone
)

type pending struct {
	req      *interpose.Request
	ref      journal.HeldRef
	choice   string
	released chan struct{}
	state    pendingState
}

// Scheduler is the interpose.Scheduler (and interpose.PlanSequencer) for
// one trial. It is safe for concurrent use.
type Scheduler struct {
	journal      journal.Sink
	clock        Clock
	strategy     spec.Strategy
	scheduleSeed seed.Seed
	settle       time.Duration
	stall        time.Duration
	hold         map[string]bool
	order        []string

	// Strategy state. rng is used only by the random strategy; prio and
	// changeAt only by pct.
	rng      *rand.Rand
	prio     map[string]int
	changeAt map[int]int

	mu       sync.Mutex
	live     map[string]bool
	finished map[string]bool
	queues   map[string][]*pending // held requests per session, by (upstream, SessionSeq)
	held     map[uint64]*pending   // by exchange id
	inflight map[uint64]*pending   // released, Done not yet called

	// Requests released by a decision go through fault planning one at a
	// time, in choice order (interpose.PlanSequencer): planning is the
	// request whose Hold has returned and which has not been planned yet,
	// planQueue the released requests waiting for their turn.
	planning  *pending
	planQueue []*pending

	version     uint64 // incremented on every state change
	settleTimer Timer
	stallTimer  Timer
	stallGen    uint64

	step         int
	choices      []string
	enabled      [][]string
	reproducible bool
	stalls       int

	prefix          []string
	prefixPos       int
	prefixAbandoned bool
	prefixReported  bool

	journalErr error
}

// SessionStarted implements interpose.Scheduler.
func (s *Scheduler) SessionStarted(session string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live[session] {
		return
	}
	s.live[session] = true
	delete(s.finished, session)
	s.changedLocked()
}

// SessionFinished implements interpose.Scheduler.
func (s *Scheduler) SessionFinished(session string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished[session] {
		return
	}
	delete(s.live, session)
	s.finished[session] = true
	s.checkPrefixConsumedLocked()
	s.changedLocked()
}

// Controls implements interpose.Scheduler: requests from attributed sessions
// to upstreams in the hold set are scheduling points.
func (s *Scheduler) Controls(req *interpose.Request) bool {
	return req != nil && req.Session != "" && s.hold[req.Upstream]
}

// Hold implements interpose.Scheduler. It journals sched.hold, blocks until a
// decision releases req, and returns ctx.Err() (removing the request from the
// enabled set) when ctx ends first.
func (s *Scheduler) Hold(ctx context.Context, req *interpose.Request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ref := journal.HeldRef{Session: req.Session, Upstream: req.Upstream, SessionSeq: req.SessionSeq, Exchange: req.Exchange}
	p := &pending{req: req, ref: ref, choice: ref.Choice(), released: make(chan struct{})}

	s.mu.Lock()
	if _, dup := s.held[req.Exchange]; dup {
		s.mu.Unlock()
		return errs.Newf(errs.KindInternal, "sched.hold", "exchange %d is already held", req.Exchange)
	}
	if _, dup := s.inflight[req.Exchange]; dup {
		s.mu.Unlock()
		return errs.Newf(errs.KindInternal, "sched.hold", "exchange %d was already released", req.Exchange)
	}
	// Journal under the lock: the hold event must precede the release event
	// of the same exchange in the trial's total order.
	if _, err := s.journal.Append(context.WithoutCancel(ctx), journal.Event{
		Kind: journal.KindHold, Session: req.Session, Upstream: req.Upstream, Exchange: req.Exchange,
		Hold: &journal.Hold{SessionSeq: req.SessionSeq},
	}); err != nil {
		s.mu.Unlock()
		return errs.Wrap(errs.KindStore, "sched.hold", err, "journal sched.hold")
	}
	s.queues[req.Session] = insertOrdered(s.queues[req.Session], p)
	s.held[req.Exchange] = p
	s.changedLocked()
	s.mu.Unlock()

	select {
	case <-p.released:
		return nil
	case <-ctx.Done():
	}
	s.mu.Lock()
	if p.state == stateReleased || p.state == stateDone {
		s.mu.Unlock()
		// Released concurrently with cancellation: the request counts as in
		// flight until Done, which the proxy calls on every path. A request
		// released with others still waits for its planning turn; the
		// requests ahead of it only run the (bounded) fault planner.
		<-p.released
		return nil
	}
	defer s.mu.Unlock()
	s.removeHeldLocked(p)
	p.state = stateCancelled
	s.changedLocked()
	return ctx.Err()
}

var (
	_ interpose.Scheduler     = (*Scheduler)(nil)
	_ interpose.PlanSequencer = (*Scheduler)(nil)
)

// Planned implements interpose.PlanSequencer: req has been through fault
// planning, so the next request of its decision may proceed.
func (s *Scheduler) Planned(req *interpose.Request) {
	if req == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.planning != nil && s.planning.req.Exchange == req.Exchange {
		s.planning = nil
		s.advancePlanLocked()
	}
}

// advancePlanLocked lets the next released request leave Hold when no
// request is being planned.
func (s *Scheduler) advancePlanLocked() {
	for s.planning == nil && len(s.planQueue) > 0 {
		p := s.planQueue[0]
		s.planQueue = s.planQueue[1:]
		if p.state == stateReleased {
			s.planning = p
		}
		close(p.released)
	}
}

// Done implements interpose.Scheduler. It is idempotent and ignores requests
// the scheduler never held (the proxy calls Done for every request).
func (s *Scheduler) Done(req *interpose.Request) {
	if req == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.inflight[req.Exchange]; ok {
		delete(s.inflight, req.Exchange)
		p.state = stateDone
		if s.planning == p {
			s.planning = nil
			s.advancePlanLocked()
		}
		s.changedLocked()
		return
	}
	if p, ok := s.held[req.Exchange]; ok {
		// Done without a release means the proxy abandoned the request
		// (its Hold is about to observe cancellation).
		s.removeHeldLocked(p)
		p.state = stateCancelled
		s.changedLocked()
	}
}

// Info implements interpose.Scheduler.
func (s *Scheduler) Info() *model.ScheduleInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	info := &model.ScheduleInfo{
		Strategy:     s.strategy,
		Seed:         s.scheduleSeed,
		Choices:      slices.Clone(s.choices),
		Reproducible: s.reproducible && !s.prefixUnconsumedLocked(),
		Prefix:       slices.Clone(s.prefix),
	}
	for _, e := range s.enabled {
		info.Enabled = append(info.Enabled, slices.Clone(e))
	}
	return info
}

func (s *Scheduler) prefixUnconsumedLocked() bool {
	return !s.prefixAbandoned && s.prefixPos < len(s.prefix)
}

// queueBefore is the order of a session's queue: upstream, then SessionSeq,
// then exchange id so the order is total.
func queueBefore(a, b *pending) bool {
	if a.ref.Upstream != b.ref.Upstream {
		return a.ref.Upstream < b.ref.Upstream
	}
	if a.ref.SessionSeq != b.ref.SessionSeq {
		return a.ref.SessionSeq < b.ref.SessionSeq
	}
	return a.ref.Exchange < b.ref.Exchange
}

// insertOrdered inserts p into q at its queueBefore position.
func insertOrdered(q []*pending, p *pending) []*pending {
	i := sort.Search(len(q), func(i int) bool { return queueBefore(p, q[i]) })
	return slices.Insert(q, i, p)
}

func (s *Scheduler) removeHeldLocked(p *pending) {
	delete(s.held, p.req.Exchange)
	q := s.queues[p.req.Session]
	for i, x := range q {
		if x == p {
			q = slices.Delete(q, i, i+1)
			break
		}
	}
	if len(q) == 0 {
		delete(s.queues, p.req.Session)
	} else {
		s.queues[p.req.Session] = q
	}
}

// barrierLocked reports whether a decision may be taken (settle aside).
func (s *Scheduler) barrierLocked() bool {
	if len(s.held) == 0 || len(s.inflight) > 0 {
		return false
	}
	for sess := range s.live {
		if len(s.queues[sess]) == 0 {
			return false
		}
	}
	return true
}

// changedLocked records a state change: it restarts the settle window (when
// the barrier holds) and makes sure a stall timer is running for the step
// being waited on.
func (s *Scheduler) changedLocked() {
	s.version++
	if s.settleTimer != nil {
		s.settleTimer.Stop()
		s.settleTimer = nil
	}
	if s.barrierLocked() {
		v := s.version
		s.settleTimer = s.clock.AfterFunc(s.settle, func() { s.onSettle(v) })
	}
	if len(s.held) == 0 {
		s.stopStallLocked()
		return
	}
	if s.stallTimer == nil {
		s.armStallLocked()
	}
}

func (s *Scheduler) armStallLocked() {
	s.stallGen++
	g := s.stallGen
	s.stallTimer = s.clock.AfterFunc(s.stall, func() { s.onStall(g) })
}

func (s *Scheduler) stopStallLocked() {
	if s.stallTimer != nil {
		s.stallTimer.Stop()
		s.stallTimer = nil
	}
	s.stallGen++
}

func (s *Scheduler) onSettle(v uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v != s.version || !s.barrierLocked() {
		return
	}
	s.settleTimer = nil
	s.decideLocked(false)
}

func (s *Scheduler) onStall(g uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if g != s.stallGen {
		return
	}
	s.stallTimer = nil
	if len(s.held) == 0 {
		return
	}
	if s.barrierLocked() {
		// The barrier is reached and the settle window is running; give the
		// step another full stall period in case the barrier breaks again.
		s.armStallLocked()
		return
	}
	busy := s.busyLocked()
	s.appendLocked(journal.Event{Kind: journal.KindStall, Stall: &journal.Stall{Step: s.step + 1, Busy: busy}})
	s.stalls++
	s.decideLocked(true)
}

// busyLocked lists live sessions without a held request, plus sessions with
// a released request still in flight, sorted.
func (s *Scheduler) busyLocked() []string {
	set := map[string]bool{}
	for sess := range s.live {
		if len(s.queues[sess]) == 0 {
			set[sess] = true
		}
	}
	for _, p := range s.inflight {
		if p.req.Session != "" {
			set[p.req.Session] = true
		}
	}
	out := make([]string, 0, len(set))
	for sess := range set {
		out = append(out, sess)
	}
	sort.Strings(out)
	return out
}

// enabledLocked returns the requests eligible at this decision, sorted by
// choice: the head of every session's queue, or every held request for race.
func (s *Scheduler) enabledLocked() []*pending {
	var out []*pending
	for _, q := range s.queues {
		if s.strategy == spec.StrategyRace {
			out = append(out, q...)
		} else if len(q) > 0 {
			out = append(out, q[0])
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].choice < out[j].choice })
	return out
}

// decideLocked takes one scheduling decision.
func (s *Scheduler) decideLocked(partial bool) {
	enabled := s.enabledLocked()
	if len(enabled) == 0 {
		return
	}
	step := s.step + 1
	var chosen []*pending
	forced := false
	if s.prefixUnconsumedLocked() {
		want := s.prefix[s.prefixPos]
		if c, ok := resolveForced(want, enabled); ok {
			chosen, forced = c, true
			s.prefixPos++
		} else {
			s.prefixAbandoned = true
			s.reproducible = false
			s.appendLocked(journal.Event{Kind: journal.KindNote, Note: &journal.Note{
				Code: NotePrefixNotFollowed,
				Message: fmt.Sprintf("step %d: forced choice %q is not enabled (enabled: %s); abandoning %d remaining forced choice(s) and continuing with strategy %s",
					step, want, strings.Join(choiceStrings(enabled), ", "), len(s.prefix)-s.prefixPos, s.strategy),
			}})
		}
	}
	if chosen == nil {
		chosen = s.pickLocked(enabled)
	}
	if s.strategy == spec.StrategyPCT {
		if i, ok := s.changeAt[step]; ok {
			s.prio[chosen[0].req.Session] = i
		}
	}
	sort.Slice(chosen, func(i, j int) bool { return chosen[i].choice < chosen[j].choice })

	s.step = step
	s.choices = append(s.choices, strings.Join(choiceStrings(chosen), "+"))
	s.enabled = append(s.enabled, choiceStrings(enabled))
	if partial {
		s.reproducible = false
	}
	rel := &journal.Release{Step: step, Strategy: s.strategy, Enabled: refs(enabled), Chosen: refs(chosen), Forced: forced, Partial: partial}
	ev := journal.Event{Kind: journal.KindRelease, Release: rel}
	if len(chosen) == 1 {
		ev.Session, ev.Upstream, ev.Exchange = chosen[0].req.Session, chosen[0].req.Upstream, chosen[0].req.Exchange
	}
	// The release event is journaled before the requests proceed, so it
	// precedes their fault and response events.
	s.appendLocked(ev)
	for _, p := range chosen {
		s.removeHeldLocked(p)
		p.state = stateReleased
		s.inflight[p.req.Exchange] = p
	}
	// Requests released together leave Hold one at a time, in choice
	// order, each after the previous one was planned: occurrence counters
	// then follow the recorded choice, not goroutine timing. A decision
	// taken while an earlier one is still being planned (only after a
	// stall) queues behind it.
	s.planQueue = append(s.planQueue, chosen...)
	s.advancePlanLocked()
	s.stopStallLocked()
	s.changedLocked()
}

// resolveForced maps a forced choice ("a" or "a+b" for race decisions) to
// enabled requests. Every part must be enabled and distinct.
func resolveForced(want string, enabled []*pending) ([]*pending, bool) {
	byChoice := make(map[string]*pending, len(enabled))
	for _, p := range enabled {
		byChoice[p.choice] = p
	}
	var out []*pending
	seen := map[string]bool{}
	for _, part := range strings.Split(want, "+") {
		p, ok := byChoice[part]
		if !ok || seen[part] {
			return nil, false
		}
		seen[part] = true
		out = append(out, p)
	}
	return out, len(out) > 0
}

// pickLocked applies the strategy to a non-empty enabled set (sorted by
// choice).
func (s *Scheduler) pickLocked(enabled []*pending) []*pending {
	switch s.strategy {
	case spec.StrategyRace:
		return slices.Clone(enabled)
	case spec.StrategyRandom:
		return []*pending{enabled[s.rng.IntN(len(enabled))]}
	case spec.StrategyPCT:
		best := enabled[0]
		bestPrio := s.priority(best.req.Session)
		for _, p := range enabled[1:] {
			// Strictly greater: ties (only possible for sessions outside the
			// scenario's declared keys) resolve to the smallest choice.
			if pr := s.priority(p.req.Session); pr > bestPrio {
				best, bestPrio = p, pr
			}
		}
		return []*pending{best}
	default: // exhaustive: canonical smallest choice
		return []*pending{enabled[0]}
	}
}

func (s *Scheduler) priority(session string) int {
	if p, ok := s.prio[session]; ok {
		return p
	}
	// Sessions not declared by the scenario rank below every declared one
	// (change-point priorities are >= 1).
	return 0
}

// checkPrefixConsumedLocked reports a forced prefix that the trial ended
// without consuming. It runs when every declared session has finished.
func (s *Scheduler) checkPrefixConsumedLocked() {
	if s.prefixReported || !s.prefixUnconsumedLocked() {
		return
	}
	for _, k := range s.order {
		if !s.finished[k] {
			return
		}
	}
	s.prefixReported = true
	s.reproducible = false
	s.appendLocked(journal.Event{Kind: journal.KindNote, Note: &journal.Note{
		Code: NotePrefixNotFollowed,
		Message: fmt.Sprintf("all sessions finished after %d decision(s); %d forced choice(s) were never reached, starting with %q",
			s.step, len(s.prefix)-s.prefixPos, s.prefix[s.prefixPos]),
	}})
}

// appendLocked journals a scheduler event. Failures are latched rather than
// propagated: a decision must still release its requests, otherwise every
// session would block until its deadline. The Recorder latches the same
// error, so the runner marks the trial as an error.
func (s *Scheduler) appendLocked(e journal.Event) {
	if _, err := s.journal.Append(context.Background(), e); err != nil && s.journalErr == nil {
		s.journalErr = errors.Join(fmt.Errorf("sched: journal %s", e.Kind), err)
	}
}

// Err returns the first journaling error, if any.
func (s *Scheduler) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.journalErr
}

func choiceStrings(ps []*pending) []string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.choice
	}
	return out
}

func refs(ps []*pending) []journal.HeldRef {
	out := make([]journal.HeldRef, len(ps))
	for i, p := range ps {
		out[i] = p.ref
	}
	return out
}
