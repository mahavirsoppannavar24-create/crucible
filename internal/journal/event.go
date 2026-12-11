// Package journal defines the per-trial event log: event types, the
// hash-chained JSON Lines encoding, the content-addressed blob store, and the
// interfaces through which components append events.
//
// A journal is the single source of truth for a trial. The trace model,
// assertions, analyzers, replay and explanations are all derived from it, so
// anything that is not journaled did not happen as far as Crucible is
// concerned. Everything journaled has passed through a Redactor first.
package journal

import (
	"net/http"
	"strconv"
	"time"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

// Kind is the event type. Exactly the payload field matching the kind is set.
type Kind string

const (
	KindTrialStarted    Kind = "trial.started"     // Trial
	KindTrialFinished   Kind = "trial.finished"    // TrialEnd
	KindStep            Kind = "step"              // Step (setup/teardown)
	KindSessionStarted  Kind = "session.started"   // SessionStart
	KindSessionFinished Kind = "session.finished"  // SessionEnd
	KindClaim           Kind = "claim"             // Claim
	KindHTTPRequest     Kind = "http.request"      // Request
	KindHTTPResponse    Kind = "http.response"     // Response
	KindFault           Kind = "fault.applied"     // Fault
	KindHold            Kind = "sched.hold"        // Hold
	KindRelease         Kind = "sched.release"     // Release
	KindStall           Kind = "sched.stall"       // Stall
	KindSnapshot        Kind = "probe.snapshot"    // Snapshot
	KindDivergence      Kind = "replay.divergence" // Divergence
	KindSpan            Kind = "otel.span"         // Span
	KindNote            Kind = "note"              // Note
)

// Event is one journal entry.
type Event struct {
	// Seq is assigned by the Sink: 1, 2, 3, ... in append order. It is the
	// total order of the trial; temporal checks compare Seq values.
	Seq  uint64 `json:"seq"`
	Kind Kind   `json:"kind"`
	// At is nanoseconds since the trial started (monotonic clock).
	At   int64     `json:"at"`
	Wall time.Time `json:"wall"`
	// Session is the session key, when the event belongs to one session.
	Session  string `json:"session,omitempty"`
	Upstream string `json:"upstream,omitempty"`
	// Exchange links request, fault, hold, release and response events of
	// one proxied HTTP exchange. Exchange ids are unique within a trial.
	Exchange uint64 `json:"exchange,omitempty"`

	Trial        *TrialStart        `json:"trial,omitempty"`
	TrialEnd     *TrialEnd          `json:"trialEnd,omitempty"`
	Step         *Step              `json:"step,omitempty"`
	SessionStart *SessionStart      `json:"sessionStart,omitempty"`
	SessionEnd   *SessionEnd        `json:"sessionEnd,omitempty"`
	Claim        *model.Claim       `json:"claim,omitempty"`
	Request      *HTTPRequest       `json:"request,omitempty"`
	Response     *HTTPResponse      `json:"response,omitempty"`
	Fault        *model.FaultAction `json:"fault,omitempty"`
	Hold         *Hold              `json:"hold,omitempty"`
	Release      *Release           `json:"release,omitempty"`
	Stall        *Stall             `json:"stall,omitempty"`
	Snapshot     *Snapshot          `json:"snapshot,omitempty"`
	Divergence   *Divergence        `json:"divergence,omitempty"`
	Span         *Span              `json:"span,omitempty"`
	Note         *Note              `json:"note,omitempty"`
}

// TrialStart opens a trial journal.
type TrialStart struct {
	Run        string        `json:"run"`
	Scenario   string        `json:"scenario"`
	Index      int           `json:"index"`
	Attempt    int           `json:"attempt"`
	Seed       seed.Seed     `json:"seed"`
	SpecDigest string        `json:"specDigest"`
	Mode       model.RunMode `json:"mode"`
	// ReplayOf is the trial key being replayed (replay mode).
	ReplayOf string `json:"replayOf,omitempty"`
	// Sessions lists every session key in declaration order.
	Sessions []string      `json:"sessions"`
	Strategy spec.Strategy `json:"strategy,omitempty"`
	Version  string        `json:"version"`
}

// TrialEnd closes a trial journal.
type TrialEnd struct {
	Verdict model.Verdict `json:"verdict"`
	Reason  string        `json:"reason,omitempty"`
}

// Step records one setup or teardown step.
type Step struct {
	Name  string `json:"name"`
	Phase string `json:"phase"` // setup | teardown
	// Kind: http | sql | plugin.
	Kind     string `json:"kind"`
	OK       bool   `json:"ok"`
	Detail   string `json:"detail,omitempty"`
	Duration int64  `json:"durationNs"`
}

// SessionStart records the start of one agent session.
type SessionStart struct {
	Name    string `json:"name"`
	Replica int    `json:"replica"`
	Input   *Body  `json:"input,omitempty"`
	// Upstreams maps upstream name to the proxy base URL given to the session.
	Upstreams   map[string]string `json:"upstreams"`
	Seed        seed.Seed         `json:"seed"`
	TraceParent string            `json:"traceparent,omitempty"`
}

// SessionEnd records the end of one agent session.
type SessionEnd struct {
	Status   model.SessionStatus `json:"status"`
	Output   *Body               `json:"output,omitempty"`
	ExitCode *int                `json:"exitCode,omitempty"`
	Error    string              `json:"error,omitempty"`
	Stdout   *Body               `json:"stdout,omitempty"`
	Stderr   *Body               `json:"stderr,omitempty"`
}

// Body references content in the blob store.
type Body struct {
	Digest      string `json:"digest"`
	Size        int64  `json:"size"`
	ContentType string `json:"contentType,omitempty"`
	// Truncated is set when the captured bytes are a prefix of the real
	// body (capture limit reached). It describes the journal only: the
	// client received the complete upstream response body. Request bodies
	// above the limit are refused with 413 rather than captured truncated.
	Truncated bool `json:"truncated,omitempty"`
	// Redacted is set when redaction changed the content.
	Redacted bool `json:"redacted,omitempty"`
}

// HTTPRequest records an intercepted request on arrival at the proxy.
type HTTPRequest struct {
	Method   string      `json:"method"`
	Path     string      `json:"path"`
	RawQuery string      `json:"rawQuery,omitempty"`
	Header   http.Header `json:"header,omitempty"`
	Body     *Body       `json:"body,omitempty"`
	// SessionSeq is the 0-based index of this request among the session's
	// requests to this upstream, in arrival order.
	SessionSeq int `json:"sessionSeq"`
	// Attribution: listener | header | trace | unattributed.
	Attribution string `json:"attribution"`
	TraceParent string `json:"traceparent,omitempty"`
	Proto       string `json:"proto,omitempty"`
}

// Delivery is what the client observed.
type Delivery string

const (
	// DeliveryDelivered: the response was delivered as received upstream
	// (possibly delayed).
	DeliveryDelivered Delivery = "delivered"
	// DeliveryAltered: a response was delivered but its body was corrupted
	// or truncated by a fault.
	DeliveryAltered Delivery = "altered"
	// DeliverySynthesized: a fault produced the response; nothing was
	// forwarded (error, throttle).
	DeliverySynthesized Delivery = "synthesized"
	// DeliveryWithheld: no response was delivered; the proxy held the
	// connection until the client gave up or holdFor elapsed.
	DeliveryWithheld Delivery = "withheld"
	// DeliveryReset: the connection (or HTTP/2 stream) was reset.
	DeliveryReset Delivery = "reset"
	// DeliveryClientGone: the client disconnected before delivery.
	DeliveryClientGone Delivery = "client_gone"
	// DeliveryProxyError: the proxy could not reach the upstream and
	// returned 502 (no fault involved).
	DeliveryProxyError Delivery = "proxy_error"
	// DeliveryDivergence: replay could not match the request; the proxy
	// returned 502 with a Crucible-Divergence header and the runner aborts
	// the trial.
	DeliveryDivergence Delivery = "divergence"
)

// Chunk records streaming timing: the body offset at which a chunk begins
// and when it arrived, in nanoseconds since the upstream response headers.
type Chunk struct {
	Offset int64 `json:"offset"`
	At     int64 `json:"at"`
}

// HTTPResponse records the completion of an exchange: what the upstream
// returned (if forwarded) and what the client observed.
type HTTPResponse struct {
	// Forwarded means the request was written to the upstream, not that a
	// response came back: with UpstreamStatus 0 and an UpstreamError the
	// upstream may or may not have acted on it (trace commit state
	// unknown).
	Forwarded bool `json:"forwarded"`
	// UpstreamStatus is 0 when not forwarded or on transport error.
	UpstreamStatus int         `json:"upstreamStatus,omitempty"`
	UpstreamError  string      `json:"upstreamError,omitempty"`
	UpstreamHeader http.Header `json:"upstreamHeader,omitempty"`
	UpstreamBody   *Body       `json:"upstreamBody,omitempty"`
	// Chunks is set for streamed responses (text/event-stream or chunked
	// without Content-Length).
	Chunks   []Chunk  `json:"chunks,omitempty"`
	Delivery Delivery `json:"delivery"`
	// ClientStatus is the status line the client received (0 if none).
	ClientStatus int `json:"clientStatus,omitempty"`
	// ClientBody is set when the client received a body that differs from
	// UpstreamBody (altered or synthesized).
	ClientBody *Body `json:"clientBody,omitempty"`
	// Fault is the applied fault rule name, if any.
	Fault     string         `json:"fault,omitempty"`
	FaultType spec.FaultType `json:"faultType,omitempty"`
	Replayed  bool           `json:"replayed,omitempty"`
	// UpstreamLatency is from forward to upstream response headers.
	UpstreamLatency int64 `json:"upstreamLatencyNs,omitempty"`
}

// Hold records that the scheduler held a request at the boundary.
type Hold struct {
	SessionSeq int `json:"sessionSeq"`
}

// HeldRef identifies a held request in scheduling decisions: session key
// and per-session request index.
type HeldRef struct {
	Session    string `json:"session"`
	Upstream   string `json:"upstream"`
	SessionSeq int    `json:"sessionSeq"`
	Exchange   uint64 `json:"exchange"`
}

// Choice renders the timing-independent identity of a held request:
// "<session>@<upstream>:<sessionSeq>".
func (h HeldRef) Choice() string {
	return h.Session + "@" + h.Upstream + ":" + strconv.Itoa(h.SessionSeq)
}

// Release records one scheduling decision.
type Release struct {
	Step     int           `json:"step"`
	Strategy spec.Strategy `json:"strategy"`
	Enabled  []HeldRef     `json:"enabled"`
	Chosen   []HeldRef     `json:"chosen"`
	// Forced is set when the decision came from a forced prefix.
	Forced bool `json:"forced,omitempty"`
	// Partial is set when the decision was taken on stall timeout without
	// every live session at the boundary.
	Partial bool `json:"partial,omitempty"`
}

// Stall records that the barrier was not reached within stallTimeout.
type Stall struct {
	Step int `json:"step"`
	// Busy lists sessions that were neither held nor finished.
	Busy []string `json:"busy"`
}

// Snapshot records one probe snapshot; rows are stored as a JSON array blob.
type Snapshot struct {
	Probe    string      `json:"probe"`
	Phase    state.Phase `json:"phase"`
	Key      []string    `json:"key,omitempty"`
	Rows     *Body       `json:"rows,omitempty"`
	RowCount int         `json:"rowCount"`
	Error    string      `json:"error,omitempty"`
}

// DivergenceKind classifies replay divergences.
type DivergenceKind string

const (
	// DivergenceUnexpected: a request had no matching recorded exchange.
	DivergenceUnexpected DivergenceKind = "unexpected_request"
	// DivergenceMissing: recorded exchanges were never requested.
	DivergenceMissing DivergenceKind = "missing_request"
	// DivergenceAlias: a volatile value was used inconsistently with the
	// alias bound earlier in the replay.
	DivergenceAlias DivergenceKind = "alias_conflict"
)

// FieldDiff is one difference between a live request and its closest
// recorded candidate.
type FieldDiff struct {
	// Field: method, path, query.NAME, header.NAME, body, a JSON pointer
	// prefixed with "json:", or, when the closest recorded candidate sits
	// at another position, session, upstream or sessionSeq.
	Field    string `json:"field"`
	Recorded string `json:"recorded"`
	Live     string `json:"live"`
}

// Divergence records a replay mismatch.
type Divergence struct {
	Kind DivergenceKind `json:"kind"`
	// RecordedExchange is the closest (or missing) recorded exchange id.
	RecordedExchange uint64      `json:"recordedExchange,omitempty"`
	RecordedSeq      int         `json:"recordedSessionSeq,omitempty"`
	Diffs            []FieldDiff `json:"diffs,omitempty"`
	Message          string      `json:"message"`
}

// Span is one ingested OpenTelemetry span from the target.
type Span struct {
	TraceID      string         `json:"traceId"`
	SpanID       string         `json:"spanId"`
	ParentSpanID string         `json:"parentSpanId,omitempty"`
	Name         string         `json:"name"`
	Kind         int            `json:"kind"`
	Start        time.Time      `json:"start"`
	End          time.Time      `json:"end"`
	StatusCode   int            `json:"statusCode"`
	StatusMsg    string         `json:"statusMessage,omitempty"`
	Attributes   map[string]any `json:"attributes,omitempty"`
	Resource     map[string]any `json:"resource,omitempty"`
}

// Note is a runner annotation (quiesce timeout, late request, teardown
// warning).
type Note struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// payloadCount returns how many payload fields are set.
func (e *Event) payloadCount() int {
	n := 0
	for _, set := range []bool{
		e.Trial != nil, e.TrialEnd != nil, e.Step != nil, e.SessionStart != nil, e.SessionEnd != nil,
		e.Claim != nil, e.Request != nil, e.Response != nil, e.Fault != nil, e.Hold != nil,
		e.Release != nil, e.Stall != nil, e.Snapshot != nil, e.Divergence != nil, e.Span != nil, e.Note != nil,
	} {
		if set {
			n++
		}
	}
	return n
}

// Check verifies that exactly the payload matching Kind is set.
func (e *Event) Check() bool {
	if e.payloadCount() != 1 {
		return false
	}
	switch e.Kind {
	case KindTrialStarted:
		return e.Trial != nil
	case KindTrialFinished:
		return e.TrialEnd != nil
	case KindStep:
		return e.Step != nil
	case KindSessionStarted:
		return e.SessionStart != nil
	case KindSessionFinished:
		return e.SessionEnd != nil
	case KindClaim:
		return e.Claim != nil
	case KindHTTPRequest:
		return e.Request != nil
	case KindHTTPResponse:
		return e.Response != nil
	case KindFault:
		return e.Fault != nil
	case KindHold:
		return e.Hold != nil
	case KindRelease:
		return e.Release != nil
	case KindStall:
		return e.Stall != nil
	case KindSnapshot:
		return e.Snapshot != nil
	case KindDivergence:
		return e.Divergence != nil
	case KindSpan:
		return e.Span != nil
	case KindNote:
		return e.Note != nil
	}
	return false
}
