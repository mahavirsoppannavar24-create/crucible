// Package dist implements distributed execution: a coordinator that owns
// runs and a task queue in PostgreSQL, workers that lease trials and execute
// them through a core.TrialExecutor, and a client for both.
//
// # Protocol
//
// JSON over HTTP/2 (h2c on trusted networks, TLS otherwise); HTTP/1.1 is
// also served. Run endpoints authenticate with the client token, worker
// endpoints with the worker token; read-only endpoints a worker needs
// (bundle, blob content) accept either. Request bodies are decoded strictly
// (unknown fields and trailing data are errors) under per-endpoint size
// limits. Every error is {"error": {"kind", "message", "hint"}} with the HTTP
// status derived from the errs kind.
//
// The API has no browser clients. Requests carrying Origin or a
// cross-context Sec-Fetch-Site are refused, every POST must declare
// application/json (so no browser can send one without a CORS preflight,
// which is never granted), and an endpoint class without a token admits
// only loopback peers that address the coordinator as 127.0.0.1, [::1] or
// localhost, which defeats DNS rebinding.
//
// # Guarantees
//
// Execution is at-least-once: a trial whose worker disappears is re-leased
// after its lease expires. Recording is exactly-once: every lease carries a
// fencing token from a global sequence, a completion is accepted only while
// its token is the task's current token, and the result insert, the task
// transition and the scenario advance commit in one transaction keyed by the
// trial. Per-target concurrency is bounded by counting active leases under a
// row lock on the target's limits row. Sequential stopping decisions are
// recomputed from recorded results in trial-index order on every advance, so
// they do not depend on completion order and survive coordinator restarts.
// The coordinator keeps no state outside PostgreSQL that affects
// correctness; its in-memory caches hold immutable data (parsed bundles)
// and its wake-up signals only shorten polling.
package dist

import (
	"time"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
)

// SubmitRequest is the body of POST /v1/runs.
type SubmitRequest struct {
	// Label tags the run for listing and comparison.
	Label string `json:"label,omitempty"`
	// Seed fixes the run seed; a random seed is chosen (and recorded) when
	// absent.
	Seed *seed.Seed `json:"seed,omitempty"`
	// Trials overrides trials.count of every scenario when positive.
	Trials int `json:"trials,omitempty"`
	// Actor names who submitted the run, for the audit log.
	Actor string `json:"actor,omitempty"`
	// Bundle holds the raw specification documents. Secret references stay
	// unresolved; workers resolve them locally.
	Bundle spec.Bundle `json:"bundle"`
}

// ScenarioProgress reports one scenario of a run.
type ScenarioProgress struct {
	Name string `json:"name"`
	// State: running, decided, completed or cancelled.
	State string `json:"state"`
	// Decision is the stopping decision (accept, reject, exhausted) once
	// taken.
	Decision string `json:"decision,omitempty"`
	Planned  int    `json:"planned"`
	// Enqueued is the number of trial indices handed to the queue so far.
	Enqueued int `json:"enqueued"`
	// Done is the number of recorded trial results.
	Done      int `json:"done"`
	Pending   int `json:"pending"`
	Leased    int `json:"leased"`
	Cancelled int `json:"cancelled"`
}

// RunStatus is a run with its progress.
type RunStatus struct {
	Run       model.Run          `json:"run"`
	Scenarios []ScenarioProgress `json:"scenarios"`
	// Version changes whenever the run state or any progress counter
	// changes. GET /v1/runs/{id}/wait?version=V returns as soon as the
	// current version differs from V.
	Version string `json:"version"`
}

// RunList is the body of GET /v1/runs.
type RunList struct {
	Runs []model.Run `json:"runs"`
}

// TrialList is the body of GET /v1/runs/{id}/trials.
type TrialList struct {
	Trials []model.TrialResult `json:"trials"`
}

// MissingRequest is the body of POST /v1/blobs/missing.
type MissingRequest struct {
	Digests []string `json:"digests"`
}

// MissingResponse lists the digests the coordinator does not store.
type MissingResponse struct {
	Missing []string `json:"missing"`
}

// RegisterRequest is the body of POST /v1/workers/register.
type RegisterRequest struct {
	ID       ids.WorkerID      `json:"id"`
	Hostname string            `json:"hostname"`
	Version  string            `json:"version"`
	Capacity int               `json:"capacity"`
	Labels   map[string]string `json:"labels,omitempty"`
}

// LeaseRequest is the body of POST /v1/leases.
type LeaseRequest struct {
	Worker ids.WorkerID `json:"worker"`
	// Max is the number of tasks wanted (the worker's free capacity).
	Max int `json:"max"`
	// Wait is how long to long-poll for work when none is available, as a
	// Go duration ("20s"); empty means return immediately.
	Wait string `json:"wait,omitempty"`
}

// Task is one leased trial. The bundle is fetched separately (GET
// /v1/runs/{id}/bundle) and cached by workers per run.
type Task struct {
	ID       int64     `json:"id"`
	Run      model.Run `json:"run"`
	Scenario string    `json:"scenario"`
	Index    int       `json:"index"`
	Attempt  int       `json:"attempt"`
	// SchedulePrefix is the forced scheduling prefix of an exhaustive
	// exploration trial.
	SchedulePrefix []string `json:"schedulePrefix,omitempty"`
}

// Lease is the fenced grant for one task.
type Lease struct {
	// Token is the fencing token: globally unique and strictly greater
	// than every earlier token of the same task.
	Token     int64     `json:"token"`
	ExpiresAt time.Time `json:"expiresAt"`
	TTLMs     int64     `json:"ttlMs"`
}

// LeasedTask is one element of the POST /v1/leases response array.
type LeasedTask struct {
	Task  Task  `json:"task"`
	Lease Lease `json:"lease"`
}

// HeartbeatResponse is the body of a successful heartbeat.
type HeartbeatResponse struct {
	ExpiresAt time.Time `json:"expiresAt"`
	// Cancel asks the worker to abort the trial and acknowledge with fail.
	Cancel bool `json:"cancel"`
}

// CompleteRequest is the body of POST /v1/leases/{token}/complete.
type CompleteRequest struct {
	Result model.TrialResult `json:"result"`
	// Blobs lists every blob the result references besides the journal;
	// all must have been uploaded.
	Blobs []string `json:"blobs"`
}

// FailRequest is the body of POST /v1/leases/{token}/fail.
type FailRequest struct {
	Error string `json:"error"`
	// Retryable requeues the task (with backoff) while attempts remain.
	Retryable bool `json:"retryable"`
}

// Accepted is the body of a successful complete or fail.
type Accepted struct {
	Accepted bool `json:"accepted"`
	// State is the task state after the call.
	State string `json:"state"`
}

// ErrorBody is the error envelope.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail describes one error.
type ErrorDetail struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
	Hint    string `json:"hint,omitempty"`
}

// Request body limits. Bundles are a handful of YAML files; results carry
// assertion values and findings; blobs are journals and captured bodies
// (each body is capped at the proxy's 16 MiB capture limit).
const (
	maxSmallBody  = 1 << 20
	maxSubmitBody = 32 << 20
	maxResultBody = 16 << 20
	maxBlobBody   = 64 << 20
	maxDigests    = 100000
	maxLeaseBatch = 64
	maxLeaseWait  = 60 * time.Second
	maxRunWait    = 120 * time.Second
	defaultWait   = 30 * time.Second
	headerAuth    = "Authorization"
)
