// Package trace assembles the interaction trace of a trial from its journal:
// exchanges with their client-observed outcomes and ground-truth effects,
// sessions, claims, probe snapshots, applied faults, scheduling decisions,
// divergences and ingested spans. Assertions, analyzers, reports and
// explanations all consume this one model, so they agree on what happened.
package trace

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

// Outcome is what an exchange meant to the client.
type Outcome string

const (
	// OutcomeSuccess: a 1xx-3xx response was delivered intact.
	OutcomeSuccess Outcome = "success"
	// OutcomeFailure: a definitive rejection was delivered (4xx except 408,
	// including 429). The client may assume the effect did not happen.
	OutcomeFailure Outcome = "failure"
	// OutcomeUncertain: the client cannot know whether the effect happened
	// (408, 5xx, timeout, reset, corrupted body, client gave up). Retrying a
	// non-idempotent operation after this outcome is only safe with an
	// idempotency key.
	OutcomeUncertain Outcome = "uncertain"
)

// Exchange is one proxied HTTP request/response pair.
type Exchange struct {
	ID       uint64
	Session  string
	Upstream string
	// RequestSeq and ResponseSeq are journal sequence numbers. ResponseSeq
	// is 0 when the exchange never completed (trial aborted).
	RequestSeq  uint64
	ResponseSeq uint64
	StartNs     int64
	EndNs       int64
	SessionSeq  int
	TraceParent string

	Method   string
	Path     string
	RawQuery string
	Query    url.Values
	Header   http.Header
	Body     []byte
	// JSON is the parsed request body when it is JSON, else nil.
	JSON any

	Forwarded      bool
	UpstreamStatus int
	UpstreamError  string
	UpstreamHeader http.Header
	ResponseBody   []byte
	ResponseJSON   any
	Delivery       journal.Delivery
	ClientStatus   int
	Replayed       bool
	Complete       bool

	Fault *model.FaultAction
	// ReleaseStep is the scheduler step that released the request (0 when
	// not held).
	ReleaseStep int
	// HoldSeq is the journal sequence number of the request's sched.hold
	// event (0 when it was not held).
	HoldSeq uint64

	// CommitState is ground truth from the proxy's position: yes when the
	// request reached the upstream and the upstream answered 2xx; unknown
	// when the request was sent but no response came back (an upstream
	// timeout or reset after the request was written: the upstream may
	// have committed it); no otherwise.
	CommitState CommitState
	// Committed is CommitState == CommitYes.
	Committed bool
	Outcome   Outcome

	// Classification from scenario operations (or method defaults).
	Operation      string
	Effect         spec.Effect
	Resource       string
	Idempotent     bool
	IdempotencyKey string
}

// IsWrite reports whether the exchange is classified as mutating state.
func (x *Exchange) IsWrite() bool { return x.Effect.IsWrite() }

// PossiblyCommitted reports whether the upstream committed the request or
// may have (CommitYes or CommitUnknown).
func (x *Exchange) PossiblyCommitted() bool {
	return x.CommitState == CommitYes || x.CommitState == CommitUnknown
}

// CommitState is whether the upstream committed an exchange's request.
type CommitState string

const (
	// CommitYes: forwarded and answered 2xx.
	CommitYes CommitState = "yes"
	// CommitNo: not forwarded, or answered with a non-2xx status.
	CommitNo CommitState = "no"
	// CommitUnknown: forwarded (the request was written to the upstream)
	// but no response came back, so whether it took effect is unknown.
	CommitUnknown CommitState = "unknown"
)

// commitStateOf derives the commit state from what the proxy journaled.
func commitStateOf(x *Exchange) CommitState {
	switch {
	case x.Forwarded && x.UpstreamStatus >= 200 && x.UpstreamStatus < 300:
		return CommitYes
	case x.Forwarded && x.UpstreamStatus == 0:
		return CommitUnknown
	}
	return CommitNo
}

// Session is one agent session as journaled.
type Session struct {
	Key        string
	Name       string
	Replica    int
	StartSeq   uint64
	EndSeq     uint64
	Status     model.SessionStatus
	Error      string
	Output     []byte
	OutputJSON any
	ExitCode   *int
	Upstreams  map[string]string
}

// FaultFired is one applied fault.
type FaultFired struct {
	Seq      uint64
	Exchange uint64
	Session  string
	Action   model.FaultAction
}

// Trace is the assembled view of one trial journal.
type Trace struct {
	Trial *journal.TrialStart
	// Started is the wall time of the trial.started event: the origin of
	// every trial-relative time (exchange startMs/endMs, span startMs).
	Started        time.Time
	End            *journal.TrialEnd
	Exchanges      []*Exchange         // ordered by RequestSeq
	Sessions       map[string]*Session // by key
	SessionKeys    []string            // declaration order
	Claims         []model.Claim       // journal order
	Snapshots      map[state.Phase]map[string]state.Snapshot
	SnapshotErrors map[state.Phase]map[string]string
	Faults         []FaultFired
	Releases       []journal.Release
	Stalls         []journal.Stall
	Divergences    []journal.Divergence
	Spans          []journal.Span
	Steps          []journal.Step
	Notes          []journal.Note

	// Journal sequence numbers of the entries kept as bare payloads above,
	// index-aligned with their slices (SnapshotSeqs keyed like Snapshots
	// and SnapshotErrors), so derived views place them at their true
	// journal position instead of inferring it.
	StepSeqs       []uint64
	ReleaseSeqs    []uint64
	StallSeqs      []uint64
	DivergenceSeqs []uint64
	SpanSeqs       []uint64
	NoteSeqs       []uint64
	SnapshotSeqs   map[state.Phase]map[string]uint64
}

// Build assembles a Trace. Bodies are loaded from blobs; a missing blob is
// an error because the journal would be unverifiable without it.
func Build(ctx context.Context, events []journal.Event, blobs journal.BlobReader) (*Trace, error) {
	t := &Trace{
		Sessions:       map[string]*Session{},
		Snapshots:      map[state.Phase]map[string]state.Snapshot{},
		SnapshotErrors: map[state.Phase]map[string]string{},
		SnapshotSeqs:   map[state.Phase]map[string]uint64{},
	}
	byID := map[uint64]*Exchange{}
	load := func(b *journal.Body) ([]byte, error) {
		if b == nil {
			return nil, nil
		}
		data, err := blobs.Get(ctx, b.Digest)
		if err != nil {
			return nil, fmt.Errorf("trace: load body: %w", err)
		}
		return data, nil
	}
	for i := range events {
		e := &events[i]
		switch e.Kind {
		case journal.KindTrialStarted:
			t.Trial = e.Trial
			t.Started = e.Wall
			t.SessionKeys = append([]string(nil), e.Trial.Sessions...)
		case journal.KindTrialFinished:
			t.End = e.TrialEnd
		case journal.KindStep:
			t.Steps = append(t.Steps, *e.Step)
			t.StepSeqs = append(t.StepSeqs, e.Seq)
		case journal.KindSessionStarted:
			s := t.session(e.Session)
			s.Name, s.Replica, s.StartSeq = e.SessionStart.Name, e.SessionStart.Replica, e.Seq
			s.Upstreams = e.SessionStart.Upstreams
		case journal.KindSessionFinished:
			s := t.session(e.Session)
			s.EndSeq, s.Status, s.Error, s.ExitCode = e.Seq, e.SessionEnd.Status, e.SessionEnd.Error, e.SessionEnd.ExitCode
			out, err := load(e.SessionEnd.Output)
			if err != nil {
				return nil, err
			}
			s.Output, s.OutputJSON = out, parseJSON(out)
		case journal.KindClaim:
			c := *e.Claim
			c.Seq = e.Seq
			if c.Session == "" {
				c.Session = e.Session
			}
			t.Claims = append(t.Claims, c)
		case journal.KindHTTPRequest:
			r := e.Request
			body, err := load(r.Body)
			if err != nil {
				return nil, err
			}
			q, _ := url.ParseQuery(r.RawQuery)
			x := &Exchange{
				ID: e.Exchange, Session: e.Session, Upstream: e.Upstream, RequestSeq: e.Seq, StartNs: e.At,
				SessionSeq: r.SessionSeq, TraceParent: r.TraceParent, Method: r.Method, Path: r.Path,
				RawQuery: r.RawQuery, Query: q, Header: r.Header, Body: body, JSON: parseJSON(body),
			}
			byID[x.ID] = x
			t.Exchanges = append(t.Exchanges, x)
		case journal.KindFault:
			t.Faults = append(t.Faults, FaultFired{Seq: e.Seq, Exchange: e.Exchange, Session: e.Session, Action: *e.Fault})
			if x := byID[e.Exchange]; x != nil {
				a := *e.Fault
				x.Fault = &a
			}
		case journal.KindRelease:
			t.Releases = append(t.Releases, *e.Release)
			t.ReleaseSeqs = append(t.ReleaseSeqs, e.Seq)
			for _, ch := range e.Release.Chosen {
				if x := byID[ch.Exchange]; x != nil {
					x.ReleaseStep = e.Release.Step
				}
			}
		case journal.KindStall:
			t.Stalls = append(t.Stalls, *e.Stall)
			t.StallSeqs = append(t.StallSeqs, e.Seq)
		case journal.KindHold:
			if x := byID[e.Exchange]; x != nil {
				x.HoldSeq = e.Seq
			}
		case journal.KindHTTPResponse:
			x := byID[e.Exchange]
			if x == nil {
				return nil, fmt.Errorf("trace: response event %d for unknown exchange %d", e.Seq, e.Exchange)
			}
			r := e.Response
			x.ResponseSeq, x.EndNs, x.Complete = e.Seq, e.At, true
			x.Forwarded, x.UpstreamStatus, x.UpstreamError = r.Forwarded, r.UpstreamStatus, r.UpstreamError
			x.UpstreamHeader, x.Delivery, x.ClientStatus, x.Replayed = r.UpstreamHeader, r.Delivery, r.ClientStatus, r.Replayed
			body := r.ClientBody
			if body == nil {
				body = r.UpstreamBody
			}
			rb, err := load(body)
			if err != nil {
				return nil, err
			}
			x.ResponseBody, x.ResponseJSON = rb, parseJSON(rb)
		case journal.KindSnapshot:
			sn := e.Snapshot
			if t.Snapshots[sn.Phase] == nil {
				t.Snapshots[sn.Phase] = map[string]state.Snapshot{}
				t.SnapshotErrors[sn.Phase] = map[string]string{}
				t.SnapshotSeqs[sn.Phase] = map[string]uint64{}
			}
			t.SnapshotSeqs[sn.Phase][sn.Probe] = e.Seq
			if sn.Error != "" {
				t.SnapshotErrors[sn.Phase][sn.Probe] = sn.Error
				continue
			}
			data, err := load(sn.Rows)
			if err != nil {
				return nil, err
			}
			var rows []state.Row
			if len(data) > 0 {
				dec := json.NewDecoder(bytes.NewReader(data))
				dec.UseNumber()
				if err := dec.Decode(&rows); err != nil {
					return nil, fmt.Errorf("trace: snapshot %s/%s rows: %w", sn.Probe, sn.Phase, err)
				}
			}
			t.Snapshots[sn.Phase][sn.Probe] = state.Snapshot{Probe: sn.Probe, Phase: sn.Phase, TakenAt: e.Wall, Key: sn.Key, Rows: state.NormalizeRows(rows)}
		case journal.KindDivergence:
			t.Divergences = append(t.Divergences, *e.Divergence)
			t.DivergenceSeqs = append(t.DivergenceSeqs, e.Seq)
		case journal.KindSpan:
			t.Spans = append(t.Spans, *e.Span)
			t.SpanSeqs = append(t.SpanSeqs, e.Seq)
		case journal.KindNote:
			t.Notes = append(t.Notes, *e.Note)
			t.NoteSeqs = append(t.NoteSeqs, e.Seq)
		}
	}
	for _, x := range t.Exchanges {
		x.CommitState = commitStateOf(x)
		x.Committed = x.CommitState == CommitYes
		x.Outcome = ClientOutcome(x)
	}
	sort.SliceStable(t.Exchanges, func(i, j int) bool { return t.Exchanges[i].RequestSeq < t.Exchanges[j].RequestSeq })
	return t, nil
}

func (t *Trace) session(key string) *Session {
	s := t.Sessions[key]
	if s == nil {
		s = &Session{Key: key}
		t.Sessions[key] = s
	}
	return s
}

// ClientOutcome classifies an exchange from the client's point of view.
func ClientOutcome(x *Exchange) Outcome {
	switch x.Delivery {
	case journal.DeliveryDelivered, journal.DeliverySynthesized:
		switch s := x.ClientStatus; {
		case s >= 100 && s < 400:
			return OutcomeSuccess
		case s == 408:
			return OutcomeUncertain
		case s >= 400 && s < 500:
			return OutcomeFailure
		default:
			return OutcomeUncertain
		}
	default:
		// altered, withheld, reset, client_gone, proxy_error, divergence,
		// and incomplete exchanges.
		return OutcomeUncertain
	}
}

// Classify assigns operation, effect, resource, idempotency and the
// idempotency key to every exchange. The first matching operation (in
// declaration order) wins; unmatched exchanges get method defaults.
func (t *Trace) Classify(ops []spec.Operation) error {
	matcher, err := spec.NewOperationMatcher(ops)
	if err != nil {
		return fmt.Errorf("trace: %w", err)
	}
	for _, x := range t.Exchanges {
		op := matcher.Match(x.Upstream, x.Method, x.Path)
		if op == nil {
			x.Effect = spec.DefaultEffect(x.Method)
			x.Idempotent = spec.DefaultIdempotent(x.Method)
			x.IdempotencyKey = x.Header.Get("Idempotency-Key")
			continue
		}
		x.Operation, x.Effect, x.Resource = op.Name, op.Effect, op.Resource
		x.Idempotent = spec.DefaultIdempotent(x.Method)
		if op.Idempotent != nil {
			x.Idempotent = *op.Idempotent
		}
		switch k := op.IdempotencyKey; {
		case k == nil:
			x.IdempotencyKey = x.Header.Get("Idempotency-Key")
		case k.Header != "":
			x.IdempotencyKey = x.Header.Get(k.Header)
		default:
			if v, ok := JSONPointer(x.JSON, k.JSONPointer); ok {
				x.IdempotencyKey = fmt.Sprint(v)
			}
		}
	}
	return nil
}

// BySession returns the exchanges of one session in request order.
func (t *Trace) BySession(session string) []*Exchange {
	var out []*Exchange
	for _, x := range t.Exchanges {
		if x.Session == session {
			out = append(out, x)
		}
	}
	return out
}

// ClaimsOf returns the claims of one session in journal order.
func (t *Trace) ClaimsOf(session string) []model.Claim {
	var out []model.Claim
	for _, c := range t.Claims {
		if c.Session == session {
			out = append(out, c)
		}
	}
	return out
}

// FinalClaim returns the session's last final claim, or its last claim.
func (t *Trace) FinalClaim(session string) *model.Claim {
	cs := t.ClaimsOf(session)
	var last *model.Claim
	for i := range cs {
		if cs[i].Final {
			last = &cs[i]
		}
	}
	if last == nil && len(cs) > 0 {
		last = &cs[len(cs)-1]
	}
	return last
}

// Deltas computes before/after deltas for every probe with both snapshots.
func (t *Trace) Deltas() (map[string]state.Delta, error) {
	out := map[string]state.Delta{}
	for name, after := range t.Snapshots[state.After] {
		before, ok := t.Snapshots[state.Before][name]
		if !ok {
			continue
		}
		d, err := state.Diff(before, after)
		if err != nil {
			return nil, fmt.Errorf("trace: probe %s: %w", name, err)
		}
		out[name] = d
	}
	return out, nil
}

func parseJSON(b []byte) any {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || (b[0] != '{' && b[0] != '[') {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil || dec.More() {
		return nil
	}
	return state.Normalize(v)
}

// JSONPointer resolves an RFC 6901 pointer in a decoded JSON value.
func JSONPointer(doc any, ptr string) (any, bool) {
	if ptr == "" {
		return doc, true
	}
	if !strings.HasPrefix(ptr, "/") {
		return nil, false
	}
	cur := doc
	for _, tok := range strings.Split(ptr[1:], "/") {
		tok = strings.ReplaceAll(strings.ReplaceAll(tok, "~1", "/"), "~0", "~")
		switch v := cur.(type) {
		case map[string]any:
			next, ok := v[tok]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			var i int
			if _, err := fmt.Sscanf(tok, "%d", &i); err != nil || i < 0 || i >= len(v) {
				return nil, false
			}
			cur = v[i]
		default:
			return nil, false
		}
	}
	return cur, true
}
