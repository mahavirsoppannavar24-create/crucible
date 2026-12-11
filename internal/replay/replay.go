// Package replay re-runs a recorded trial against its journal: upstream (and
// model-provider) responses are served from the recording, recorded faults
// are re-applied, the recorded schedule is handed to the scheduler as a
// forced prefix, and probes are answered from recorded snapshots. Nothing in
// a system of record is contacted.
//
// # Matching
//
// Recorded exchanges are grouped into streams keyed by (session, upstream)
// and ordered by SessionSeq. A live request is matched once, on whichever of
// Faults().Plan or Forwarder.Forward sees it first (the result is cached by
// exchange id), against the recorded exchanges of its stream that it may
// legitimately correspond to.
//
// SessionSeq numbers a stream in arrival order, and when a session has two
// requests to one upstream outstanding at once (parallel tool calls,
// asyncio.gather) their arrival order is a race that a faithful replay need
// not reproduce. Matching therefore follows the recording's partial order,
// not its positions: recorded exchange j happens after i when i's
// http.response was journaled before j's http.request (the agent could have
// seen i's answer before issuing j). A live request may match any unconsumed
// exchange of its stream whose predecessors have all been consumed. Among
// those it takes the first, in recorded order, that matches in content, and
// only that candidate's alias bindings are kept. For a session that never
// overlaps its own requests this is exactly positional matching.
//
// Method, path, the sorted query, headers and body must agree:
//
//   - headers exclude hop-by-hop headers, spec.replay.ignoreHeaders and the
//     built-in volatile headers (Date, User-Agent, traceparent, tracestate,
//     Content-Length, X-Request-Id);
//   - JSON bodies are compared structurally after removing the
//     spec.replay.ignoreJSON pointers, other bodies byte for byte;
//   - the live request is passed through this run's redactor first, because
//     the recording only ever contains redacted values.
//
// With spec.replay.volatile auto (the default), UUIDs, RFC 3339 timestamps
// and redaction tags are alpha-renamed instead of compared: the first
// occurrence of a recorded value binds it to the live value, and every later
// occurrence, in either direction, must agree (alias_conflict otherwise).
// Bound aliases are substituted into recorded response headers and bodies, so
// an identifier the agent generated in this run round-trips through the
// replayed upstream exactly as it did live. With volatile off, UUIDs and
// timestamps must be byte-equal, but redaction tags are still aliased (with
// their rule names compared): each run redacts under a fresh key, so a tag is
// never byte-equal across runs.
//
// A request that does not match is a divergence: the replayer computes
// field-level diffs against the closest recorded candidate (unconsumed
// exchanges of the same stream first, then of any stream), journals
// replay.divergence and fails with errs.KindDivergence, which makes the proxy
// answer 502 and the runner abort the trial. Finish reports every recorded
// exchange that was never requested as missing_request.
//
// # Responses
//
// A matched exchange is answered with the recorded upstream status, headers
// and body (what the upstream returned, not what the client saw: client-side
// effects come from re-applying the recorded fault). Under pacing original
// (the default) the recorded time to response headers and the recorded chunk
// timings of streamed bodies are reproduced; under pacing fast everything is
// returned immediately. Injected latency is a fault and is reproduced under
// both. Bodies captured only up to the capture limit are replayed as the
// captured prefix.
//
// Exchanges whose upstream response was never received in the recording
// (the trial ended while the request was outstanding, or the client went away
// before it was forwarded) are answered the way they were delivered: with no
// response at all. Forward blocks until the request's context ends and
// returns its error, so the proxy closes the connection, as happened live.
// Recorded upstream transport errors are returned as *TransportError carrying
// the recorded class.
package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

// Compile-time check that New matches the factory type the CLI wires.
var _ core.ReplayFactory = New

// recorded is one recorded exchange.
type recorded struct {
	id      uint64 // recorded exchange id
	reqSeq  uint64 // journal seq of the http.request event
	respSeq uint64 // journal seq of the http.response event (0: none)
	req     view
	fault   *model.FaultAction
	// resp is nil when the exchange never completed in the recording.
	resp     *journal.HTTPResponse
	respBody []byte
	consumed bool
}

func (r *recorded) choice() string {
	return journal.HeldRef{Session: r.req.session, Upstream: r.req.upstream, SessionSeq: r.req.sessionSeq}.Choice()
}

type streamKey struct{ session, upstream string }

// stream is the recorded exchanges of one (session, upstream), in SessionSeq
// order, which is also journal order: the proxy assigns SessionSeq and
// appends http.request in one critical section.
type stream struct {
	xs   []*recorded
	next int // index of the first unconsumed exchange
}

// eligible returns the unconsumed exchanges every happens-before predecessor
// of which has been consumed, in recorded order. An unconsumed exchange i
// blocks every later exchange whose request was journaled after i's
// response. Request seqs increase along the stream and the smallest blocking
// response seq only decreases, so the scan stops at the first blocked
// exchange: for a session that does not overlap its own requests the result
// is the single next exchange.
func (st *stream) eligible() []*recorded {
	var out []*recorded
	block := uint64(math.MaxUint64)
	for _, x := range st.xs[st.next:] {
		if x.reqSeq > block {
			break
		}
		if x.consumed {
			continue
		}
		out = append(out, x)
		if x.resp != nil && x.respSeq < block {
			block = x.respSeq
		}
	}
	return out
}

func (st *stream) consume(x *recorded) {
	x.consumed = true
	for st.next < len(st.xs) && st.xs[st.next].consumed {
		st.next++
	}
}

// at returns the recorded exchange at a stream position, or nil.
func (st *stream) at(seq int) *recorded {
	if st == nil {
		return nil
	}
	i, ok := slices.BinarySearchFunc(st.xs, seq, func(x *recorded, s int) int { return x.req.sessionSeq - s })
	if !ok {
		return nil
	}
	return st.xs[i]
}

type snapKey struct {
	probe string
	phase state.Phase
}

// Replayer implements core.Replayer for one trial.
type Replayer struct {
	journal  journal.Sink
	redactor journal.Redactor
	pacing   string
	cfg      matchConfig

	exchanges []*recorded // in recorded request order
	streams   map[streamKey]*stream
	schedule  []string
	snapshots map[snapKey]state.Snapshot

	mu          sync.Mutex
	aliases     *aliasTable
	matches     map[uint64]matchResult
	divergences []journal.Divergence
	finished    bool
}

type matchResult struct {
	rec *recorded
	err error
}

// New prepares the replay of one recorded trial (core.ReplayFactory). Every
// blob the recording references is loaded and verified up front, so a
// damaged recording fails before any session starts.
func New(ctx context.Context, trial *core.TrialEnv, rec *core.Recording) (core.Replayer, error) {
	const op = "replay.new"
	if trial == nil || trial.Journal == nil || trial.Scenario == nil {
		return nil, errs.New(errs.KindInternal, op, "trial environment without journal or scenario")
	}
	if rec == nil || rec.Blobs == nil {
		return nil, errs.New(errs.KindInternal, op, "recording without events or blobs")
	}
	pacing := rec.Pacing
	switch pacing {
	case "":
		pacing = core.PacingOriginal
	case core.PacingOriginal, core.PacingFast:
	default:
		return nil, errs.Newf(errs.KindUsage, op, "unknown pacing %q", rec.Pacing).WithHint("use original or fast")
	}
	r := &Replayer{
		journal:   trial.Journal,
		redactor:  trial.Redactor,
		pacing:    pacing,
		streams:   map[streamKey]*stream{},
		snapshots: map[snapKey]state.Snapshot{},
		matches:   map[uint64]matchResult{},
	}
	r.cfg.volatile = true
	r.cfg.ignoreHeaders = map[string]bool{}
	if rs := trial.Scenario.Spec.Replay; rs != nil {
		for _, h := range rs.IgnoreHeaders {
			r.cfg.ignoreHeaders[http.CanonicalHeaderKey(h)] = true
		}
		for _, p := range rs.IgnoreJSON {
			if p != "" && !strings.HasPrefix(p, "/") {
				return nil, errs.Newf(errs.KindInvalidSpec, op, "replay.ignoreJSON pointer %q must start with '/'", p)
			}
		}
		r.cfg.ignoreJSON = slices.Clone(rs.IgnoreJSON)
		r.cfg.volatile = rs.Volatile != spec.VolatileOff
	}
	if r.cfg.volatile {
		r.aliases = newAliasTableFor(volatileRE)
	} else {
		r.aliases = newAliasTableFor(redactionRE)
	}
	if err := r.index(ctx, rec); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Replayer) index(ctx context.Context, rec *core.Recording) error {
	const op = "replay.index"
	corrupt := func(format string, args ...any) error {
		return errs.Newf(errs.KindStore, op, "recording is inconsistent: "+format, args...)
	}
	load := func(b *journal.Body) ([]byte, error) {
		if b == nil {
			return nil, nil
		}
		data, err := rec.Blobs.Get(ctx, b.Digest)
		if err != nil {
			return nil, errs.Wrap(errs.KindStore, op, err, "load recorded blob "+b.Digest)
		}
		return data, nil
	}
	byID := map[uint64]*recorded{}
	hadScheduler := rec.Result.Schedule != nil
	for i := range rec.Events {
		e := &rec.Events[i]
		switch e.Kind {
		case journal.KindTrialStarted:
			if s := e.Trial.Strategy; s != "" && s != spec.StrategyNone {
				hadScheduler = true
			}
		case journal.KindHTTPRequest:
			if _, dup := byID[e.Exchange]; dup {
				return corrupt("exchange %d requested twice", e.Exchange)
			}
			body, err := load(e.Request.Body)
			if err != nil {
				return err
			}
			x := &recorded{id: e.Exchange, reqSeq: e.Seq, req: view{
				session: e.Session, upstream: e.Upstream, sessionSeq: e.Request.SessionSeq,
				method: e.Request.Method, path: e.Request.Path, rawQuery: e.Request.RawQuery,
				header: e.Request.Header, body: body, truncated: e.Request.Body != nil && e.Request.Body.Truncated,
			}}
			k := streamKey{e.Session, e.Upstream}
			st := r.streams[k]
			if st == nil {
				st = &stream{}
				r.streams[k] = st
			}
			if n := len(st.xs); n > 0 && st.xs[n-1].req.sessionSeq >= x.req.sessionSeq {
				if st.at(x.req.sessionSeq) != nil {
					return corrupt("two requests at position %d of stream %s@%s", x.req.sessionSeq, e.Session, e.Upstream)
				}
				return corrupt("stream %s@%s: request at position %d journaled after position %d", e.Session, e.Upstream, x.req.sessionSeq, st.xs[n-1].req.sessionSeq)
			}
			st.xs = append(st.xs, x)
			byID[x.id] = x
			r.exchanges = append(r.exchanges, x)
		case journal.KindFault:
			x := byID[e.Exchange]
			if x == nil {
				return corrupt("fault event %d for unknown exchange %d", e.Seq, e.Exchange)
			}
			a := *e.Fault
			x.fault = &a
		case journal.KindHTTPResponse:
			x := byID[e.Exchange]
			if x == nil {
				return corrupt("response event %d for unknown exchange %d", e.Seq, e.Exchange)
			}
			body, err := load(e.Response.UpstreamBody)
			if err != nil {
				return err
			}
			resp := *e.Response
			for j := 1; j < len(resp.Chunks); j++ {
				if resp.Chunks[j].Offset < resp.Chunks[j-1].Offset || resp.Chunks[j].At < resp.Chunks[j-1].At {
					return corrupt("exchange %d: chunk offsets or timings decrease", e.Exchange)
				}
			}
			x.resp, x.respBody, x.respSeq = &resp, body, e.Seq
		case journal.KindRelease:
			hadScheduler = true
			choices := make([]string, len(e.Release.Chosen))
			for j, c := range e.Release.Chosen {
				choices[j] = c.Choice()
			}
			sort.Strings(choices)
			r.schedule = append(r.schedule, strings.Join(choices, "+"))
		case journal.KindSnapshot:
			sn := e.Snapshot
			k := snapKey{sn.Probe, sn.Phase}
			if sn.Error != "" {
				// A probe that failed while recording has no snapshot to
				// replay; the runner treats the absence as a probe failure.
				delete(r.snapshots, k)
				continue
			}
			data, err := load(sn.Rows)
			if err != nil {
				return err
			}
			var rows []state.Row
			if len(data) > 0 {
				dec := json.NewDecoder(bytes.NewReader(data))
				dec.UseNumber()
				if err := dec.Decode(&rows); err != nil {
					return corrupt("snapshot %s/%s rows: %v", sn.Probe, sn.Phase, err)
				}
			}
			if rows == nil {
				rows = []state.Row{}
			}
			r.snapshots[k] = state.Snapshot{Probe: sn.Probe, Phase: sn.Phase, TakenAt: e.Wall, Key: slices.Clone(sn.Key), Rows: state.NormalizeRows(rows)}
		}
	}
	if hadScheduler && r.schedule == nil {
		r.schedule = []string{}
	}
	return nil
}

// Forwarder implements core.Replayer.
func (r *Replayer) Forwarder(upstream string) interpose.Forwarder {
	return &forwarder{r: r, upstream: upstream}
}

// Faults implements core.Replayer.
func (r *Replayer) Faults() interpose.FaultPlanner { return faultPlanner{r} }

// Schedule implements core.Replayer: the recorded release choices in order,
// race decisions joined with "+"; nil when the recording had no scheduler.
func (r *Replayer) Schedule() []string { return slices.Clone(r.schedule) }

// Snapshot implements core.Replayer.
func (r *Replayer) Snapshot(probe string, phase state.Phase) (state.Snapshot, bool) {
	sn, ok := r.snapshots[snapKey{probe, phase}]
	if !ok {
		return state.Snapshot{}, false
	}
	// Callers may mutate rows (normalization, deltas); hand out a copy.
	sn.Rows = slices.Clone(sn.Rows)
	for i, row := range sn.Rows {
		c := make(state.Row, len(row))
		for k, v := range row {
			c[k] = v
		}
		sn.Rows[i] = c
	}
	return sn, true
}

// Finish implements core.Replayer. It journals a missing_request divergence
// for every recorded exchange that was never matched and returns every
// divergence of the replay in journal order. It is idempotent.
func (r *Replayer) Finish(ctx context.Context) ([]journal.Divergence, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished {
		return slices.Clone(r.divergences), nil
	}
	r.finished = true
	var firstErr error
	for _, x := range r.exchanges {
		if x.consumed {
			continue
		}
		d := journal.Divergence{
			Kind:             journal.DivergenceMissing,
			RecordedExchange: x.id,
			RecordedSeq:      x.req.sessionSeq,
			Message:          fmt.Sprintf("recorded request %s (%s %s) was never issued", x.choice(), x.req.method, x.req.path),
		}
		r.divergences = append(r.divergences, d)
		if _, err := r.journal.Append(context.WithoutCancel(ctx), journal.Event{
			Kind: journal.KindDivergence, Session: x.req.session, Upstream: x.req.upstream, Divergence: &d,
		}); err != nil && firstErr == nil {
			firstErr = errs.Wrap(errs.KindStore, "replay.finish", err, "journal missing_request")
		}
	}
	return slices.Clone(r.divergences), firstErr
}

// liveView redacts a live request with this run's redactor so it can be
// compared with the (redacted) recording.
func (r *Replayer) liveView(req *interpose.Request) *view {
	v := &view{session: req.Session, upstream: req.Upstream, sessionSeq: req.SessionSeq, method: req.Method}
	if req.URL != nil {
		v.path, v.rawQuery = req.URL.Path, req.URL.RawQuery
	}
	v.header, v.body = req.Header, req.Body
	if r.redactor != nil {
		v.path = r.redactor.Text(v.path)
		v.rawQuery = journal.RedactQuery(r.redactor, v.rawQuery)
		v.header = r.redactor.Header(req.Header)
		v.body, _ = r.redactor.Body(req.Header.Get("Content-Type"), req.Body)
	}
	return v
}

// match finds the recorded exchange for a live request, once per exchange.
func (r *Replayer) match(ctx context.Context, req *interpose.Request) (*recorded, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m, ok := r.matches[req.Exchange]; ok {
		return m.rec, m.err
	}
	rec, err := r.matchLocked(ctx, req)
	r.matches[req.Exchange] = matchResult{rec, err}
	return rec, err
}

func (r *Replayer) matchLocked(ctx context.Context, req *interpose.Request) (*recorded, error) {
	live := r.liveView(req)
	if r.finished {
		return nil, r.divergeLocked(ctx, req, journal.Divergence{
			Kind:    journal.DivergenceUnexpected,
			Message: fmt.Sprintf("request %s arrived after the replay finished", heldChoice(req)),
		})
	}
	st := r.streams[streamKey{req.Session, req.Upstream}]
	var (
		conflict    *recorded
		conflictCmp *comparison
	)
	if st != nil {
		for _, x := range st.eligible() {
			scope := r.childAliases()
			c := compare(&r.cfg, &x.req, live, scope)
			if len(c.diffs) == 0 {
				scope.commit()
				st.consume(x)
				return x, nil
			}
			if conflict == nil && c.conflictOnly() {
				conflict, conflictCmp = x, c
			}
		}
	}
	if conflict != nil {
		return nil, r.divergeLocked(ctx, req, journal.Divergence{
			Kind:             journal.DivergenceAlias,
			RecordedExchange: conflict.id,
			RecordedSeq:      conflict.req.sessionSeq,
			Diffs:            conflictCmp.fieldDiffs(),
			Message: fmt.Sprintf("request %s reuses volatile values inconsistently with values bound earlier in the replay (%d field(s))",
				heldChoice(req), len(conflictCmp.diffs)),
		})
	}
	expected := st.at(req.SessionSeq)
	cand, diffs := r.closestLocked(live)
	d := journal.Divergence{Kind: journal.DivergenceUnexpected, Diffs: diffs}
	switch {
	case cand == nil:
		d.Message = fmt.Sprintf("request %s (%s %s) has no recorded counterpart: every recorded exchange was already replayed", heldChoice(req), live.method, live.path)
	case cand == expected:
		d.RecordedExchange, d.RecordedSeq = cand.id, cand.req.sessionSeq
		d.Message = fmt.Sprintf("request %s (%s %s) differs from the recorded request at the same position in %d field(s)", heldChoice(req), live.method, live.path, len(diffs))
	default:
		d.RecordedExchange, d.RecordedSeq = cand.id, cand.req.sessionSeq
		d.Message = fmt.Sprintf("request %s (%s %s) does not match the recording; closest recorded request is %s", heldChoice(req), live.method, live.path, cand.choice())
	}
	return nil, r.divergeLocked(ctx, req, d)
}

func (r *Replayer) childAliases() *aliasTable { return r.aliases.child() }

// closestLocked finds the unconsumed recorded exchange with the fewest field
// differences: same stream first, any stream when the stream is exhausted.
// Ties prefer the nearest stream position, then recording order. Candidate
// comparisons bind aliases into throw-away scopes only.
func (r *Replayer) closestLocked(live *view) (*recorded, []journal.FieldDiff) {
	var pool []*recorded
	for _, x := range r.exchanges {
		if !x.consumed && x.req.session == live.session && x.req.upstream == live.upstream {
			pool = append(pool, x)
		}
	}
	if len(pool) == 0 {
		for _, x := range r.exchanges {
			if !x.consumed {
				pool = append(pool, x)
			}
		}
	}
	var (
		best      *recorded
		bestCmp   *comparison
		bestScore [3]int
	)
	for _, x := range pool {
		c := compare(&r.cfg, &x.req, live, r.childAliases())
		score := [3]int{len(c.diffs), abs(x.req.sessionSeq - live.sessionSeq), int(x.reqSeq)}
		if best == nil || less(score, bestScore) {
			best, bestCmp, bestScore = x, c, score
		}
	}
	if best == nil {
		return nil, nil
	}
	var pos []journal.FieldDiff
	if best.req.session != live.session {
		pos = append(pos, journal.FieldDiff{Field: "session", Recorded: best.req.session, Live: live.session})
	}
	if best.req.upstream != live.upstream {
		pos = append(pos, journal.FieldDiff{Field: "upstream", Recorded: best.req.upstream, Live: live.upstream})
	}
	if best.req.sessionSeq != live.sessionSeq {
		pos = append(pos, journal.FieldDiff{Field: "sessionSeq", Recorded: fmt.Sprint(best.req.sessionSeq), Live: fmt.Sprint(live.sessionSeq)})
	}
	return best, append(pos, bestCmp.fieldDiffs()...)
}

// divergeLocked journals a divergence and returns the matching error.
func (r *Replayer) divergeLocked(ctx context.Context, req *interpose.Request, d journal.Divergence) error {
	r.divergences = append(r.divergences, d)
	if _, err := r.journal.Append(context.WithoutCancel(ctx), journal.Event{
		Kind: journal.KindDivergence, Session: req.Session, Upstream: req.Upstream, Exchange: req.Exchange, Divergence: &d,
	}); err != nil {
		return errs.Wrap(errs.KindStore, "replay.match", err, "journal replay.divergence")
	}
	return &errs.Error{
		Kind:    errs.KindDivergence,
		Op:      "replay",
		Subject: heldChoice(req),
		Msg:     d.Message,
		Hint:    "the agent's requests differ from the recording; inspect the diffs with `crucible explain`, or declare fields that legitimately vary in spec.replay.ignoreHeaders / spec.replay.ignoreJSON",
		Err:     &DivergenceError{Divergence: d},
	}
}

// DivergenceError carries the journaled divergence of a failed match. It is
// wrapped in an *errs.Error of kind errs.KindDivergence.
type DivergenceError struct {
	Divergence journal.Divergence
}

func (e *DivergenceError) Error() string {
	var b strings.Builder
	b.WriteString(string(e.Divergence.Kind))
	for i, d := range e.Divergence.Diffs {
		if i == 0 {
			b.WriteString(": ")
		} else {
			b.WriteString("; ")
		}
		fmt.Fprintf(&b, "%s recorded %q live %q", d.Field, d.Recorded, d.Live)
	}
	return b.String()
}

// DivergenceRecord implements interpose.DivergenceDetail.
func (e *DivergenceError) DivergenceRecord() journal.Divergence { return e.Divergence }

var _ interpose.DivergenceDetail = (*DivergenceError)(nil)

func heldChoice(req *interpose.Request) string {
	return journal.HeldRef{Session: req.Session, Upstream: req.Upstream, SessionSeq: req.SessionSeq}.Choice()
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

func less(a, b [3]int) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

type faultPlanner struct{ r *Replayer }

// Plan returns the recorded fault action of the matched exchange (nil when
// none fired), or the divergence error when the request does not match.
func (p faultPlanner) Plan(ctx context.Context, req *interpose.Request) (*model.FaultAction, error) {
	rec, err := p.r.match(ctx, req)
	if err != nil {
		return nil, err
	}
	if rec.fault == nil {
		return nil, nil
	}
	a := *rec.fault
	if a.Headers != nil {
		a.Headers = make(map[string]string, len(rec.fault.Headers))
		for k, v := range rec.fault.Headers {
			a.Headers[k] = v
		}
	}
	return &a, nil
}
