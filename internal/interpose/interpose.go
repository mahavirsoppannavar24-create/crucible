// Package interpose defines the contracts of the interposition plane: the
// per-trial proxy set, and the three pluggable decisions the proxy consults
// for every intercepted request: scheduling (internal/sched), fault planning
// (internal/fault, or internal/replay in replay mode) and forwarding (a live
// HTTP transport, or internal/replay).
//
// Pipeline contract. For every request accepted by a proxy listener the
// proxy MUST, in this order:
//
//  1. attribute the request to a session and assign a trial-unique
//     exchange id and the per-(session, upstream) SessionSeq;
//  2. read the complete body and append an http.request event (redacted).
//     A request body larger than spec.ProxySpec.MaxBodyBytes is refused
//     with 413 before step 1 assigns an exchange id; the refusal is
//     journaled as note proxy.body_too_large, so exchange ids and
//     SessionSeq stay gapless. Response bodies are never refused: they are
//     delivered in full and only their journaled capture is cut at the
//     limit (journal.Body.Truncated);
//  3. if Scheduler != nil and Scheduler.Controls(req): call Scheduler.Hold,
//     which blocks until the scheduler releases the request (the scheduler
//     journals sched.hold / sched.release itself);
//  4. call FaultPlanner.Plan exactly once (when a planner is configured) on
//     the same *Request; if it returns an action, append a fault.applied
//     event. Planning after the hold makes occurrence counting follow the
//     release order, which the scheduler makes deterministic. When the
//     request was held and the scheduler implements PlanSequencer, call
//     Planned(req) next, so requests released by one decision are planned
//     in the decision's order;
//  5. execute the action: pre-forward faults (error, throttle, reset,
//     timeout, request-phase latency) or Forwarder.Forward followed by
//     post-forward faults (uncertain, malformed, truncate, stream_cut,
//     response-phase latency);
//  6. deliver (or withhold) the response, then append http.response with
//     what the upstream returned and what the client observed;
//  7. call Scheduler.Done(req) (when a scheduler is configured), on every
//     path, including errors and client disconnects.
package interpose

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Request is one intercepted request.
type Request struct {
	// Exchange is unique within the trial, assigned in arrival order.
	Exchange uint64
	// Session is the session key, or "" when unattributed.
	Session  string
	Upstream string
	Method   string
	// URL holds the path and query relative to the upstream base URL
	// (scheme and host empty).
	URL *url.URL
	// Header is the original, unredacted request header.
	Header http.Header
	// Body is the complete request body.
	Body []byte
	// SessionSeq is the 0-based index among this session's requests to this
	// upstream, in arrival order.
	SessionSeq int
	Arrived    time.Time
	// Operation is the scenario operation this request is classified as,
	// or "".
	Operation string
}

// Response is an upstream response (live or replayed).
type Response struct {
	Status int
	Header http.Header
	// Body may stream; the proxy reads it to EOF (or to a fault cut-off) and
	// closes it.
	Body io.ReadCloser
	// Replayed is set by the replay forwarder.
	Replayed bool
}

// Forwarder sends a request to its upstream. The live implementation is an
// http.Transport-backed client (internal/proxy); the replay implementation
// serves recorded responses (internal/replay).
type Forwarder interface {
	// Forward returns the upstream response or a transport error. It must
	// honour ctx cancellation. Transport errors are classified into one of
	// the ErrClass* values for the journal; an error that implements
	// ClassifiedError (anywhere in its chain) supplies its class directly.
	// A replay mismatch is an *errs.Error of kind errs.KindDivergence whose
	// chain should contain a DivergenceDetail. A transport error that came
	// after the complete request was written to the upstream should
	// implement SentError, so the exchange is journaled as forwarded with
	// no upstream status (outcome unknown: the upstream may have committed
	// it).
	Forward(ctx context.Context, req *Request) (*Response, error)
}

// ClassifiedError is implemented by forwarder errors that already know their
// transport error class, such as transport errors re-raised from a
// recording. The proxy journals the class as given instead of re-deriving
// it from the error chain.
type ClassifiedError interface {
	error
	TransportErrorClass() string
}

// SentError is implemented by forwarder errors that know whether the
// complete request reached the upstream before the error (a response
// timeout or a reset after the write, an abort while waiting for the
// answer). When RequestSent returns true the proxy journals the exchange
// with forwarded=true and upstreamStatus 0, which the trace reads as commit
// state unknown. Errors that do not implement it mean nothing was sent.
type SentError interface {
	error
	RequestSent() bool
}

// DivergenceDetail is implemented by replay divergence errors. The proxy
// renders the record (kind, closest recorded exchange, field diffs) into
// the body of its 502 divergence response, so an agent's logs show what
// did not match.
type DivergenceDetail interface {
	error
	DivergenceRecord() journal.Divergence
}

// FaultPlanner decides the fault applied to a request, or nil for none.
// Implementations must be deterministic in (trial seed, rule, scope,
// occurrence index) and safe for concurrent use.
type FaultPlanner interface {
	Plan(ctx context.Context, req *Request) (*model.FaultAction, error)
}

// Scheduler controls the release order of requests at the boundary.
// Implementations must be safe for concurrent use.
type Scheduler interface {
	// SessionStarted and SessionFinished are called by the runner; the
	// scheduler never waits for a finished session.
	SessionStarted(session string)
	SessionFinished(session string)
	// Controls reports whether req is a scheduling point.
	Controls(req *Request) bool
	// Hold blocks until req is released or ctx is done.
	Hold(ctx context.Context, req *Request) error
	// Done reports that the exchange completed and its session is
	// computing again (or will issue no further requests for it).
	Done(req *Request)
	// Info returns the schedule description for the trial result.
	Info() *model.ScheduleInfo
}

// PlanSequencer is implemented by schedulers whose decisions can release
// several held requests at once (the race strategy). Fault planning counts
// occurrences in call order, so requests released together must be planned
// one after another in the decision's order, or which of them receives a
// given occurrence would depend on goroutine timing. Such a scheduler lets
// Hold return for one request of the decision at a time, in the order of
// its recorded choice, and lets the next one go when the proxy reports
// that the previous one was planned. The proxy calls Planned exactly once
// for every request whose Hold returned nil, after step 4 (whether or not
// a fault planner is configured) and before forwarding; Done also ends a
// request's turn, so a request that never reaches Planned cannot block
// the rest of its decision.
type PlanSequencer interface {
	Planned(req *Request)
}

// UpstreamBinding configures the proxy for one upstream.
type UpstreamBinding struct {
	Spec *spec.Upstream
	// Headers are the resolved (secret-expanded) headers added when
	// forwarding. They are never journaled.
	Headers http.Header
	// Forwarder sends requests for this upstream.
	Forwarder Forwarder
}

// SetConfig configures a per-trial proxy set.
type SetConfig struct {
	Upstreams []UpstreamBinding
	// Sessions lists the session keys of the trial.
	Sessions   []string
	Proxy      spec.ProxySpec
	Operations []spec.Operation
	Journal    journal.Sink
	Blobs      journal.BlobStore
	Redactor   journal.Redactor
	Faults     FaultPlanner // may be nil
	Scheduler  Scheduler    // may be nil
	// OnDivergence is called when a forwarder reports errs.KindDivergence;
	// the runner uses it to abort the trial.
	OnDivergence func(err error)
}

// Set is the set of proxy listeners serving one trial.
type Set interface {
	// BaseURL returns the base URL given to a session for an upstream. In
	// listener attribution each (session, upstream) has its own listener.
	BaseURL(session, upstream string) (string, error)
	// RegisterTrace maps a W3C trace id to a session for header attribution.
	RegisterTrace(session, traceID string)
	// InFlight returns the number of exchanges not yet completed.
	InFlight() int
	// Quiesce waits until no exchange is in flight or ctx is done.
	Quiesce(ctx context.Context) error
	// Close stops all listeners; held or in-flight requests are aborted and
	// journaled as such.
	Close(ctx context.Context) error
}

// Transport error classes recorded in HTTPResponse.UpstreamError.
const (
	ErrClassTimeout  = "timeout"
	ErrClassRefused  = "connection_refused"
	ErrClassReset    = "connection_reset"
	ErrClassTLS      = "tls"
	ErrClassDNS      = "dns"
	ErrClassCanceled = "canceled"
	ErrClassOther    = "other"
)

// Header names used on the interposition plane.
const (
	// HeaderSession carries the session key for header attribution.
	HeaderSession = "Crucible-Session"
	// HeaderDivergence is set on responses the proxy returns when replay
	// cannot match a request.
	HeaderDivergence = "Crucible-Divergence"
	// HeaderExchange is set on every proxied response with the exchange id,
	// for correlation in target logs.
	HeaderExchange = "Crucible-Exchange"
)
