// Package core declares the contracts between Crucible's components that do
// not belong to the interposition plane (see internal/interpose for those):
// target adapters, systems-of-record access (probes and setup steps), claim
// extractors, assertion evaluation, trace analyzers, sequential stopping
// rules, schedule exploration, replay, the authorization guard, telemetry
// ingest, trial execution for distributed workers, and auditing.
//
// The runner (internal/runner) composes implementations of these interfaces
// through Components; cmd/crucible wires the production implementations and
// tests wire their own. Every implementation is developed and tested against
// the interfaces alone.
package core

import (
	"context"
	"time"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/tmpl"
	"github.com/crucible-verify/crucible/internal/trace"
)

// TrialEnv is the per-trial context shared with adapters, probes and steps.
type TrialEnv struct {
	Run      ids.RunID
	Mode     model.RunMode
	Scenario *spec.Scenario
	Env      *spec.Environment
	Index    int
	Attempt  int
	Seed     seed.Seed
	// Vars holds the template namespaces for this trial (run, scenario,
	// trial, vars, environment). Session namespaces are added per session.
	Vars     tmpl.Vars
	Journal  journal.Sink
	Blobs    journal.BlobStore
	Redactor journal.Redactor
	Secrets  secret.Provider
	// Plugins provides plugin connections declared in the environment (nil
	// when the environment declares none).
	Plugins PluginHost
	// Started is the trial start time (journal At origin).
	Started time.Time
}

// Session is the input to Target.RunSession.
type Session struct {
	Key     string
	Name    string
	Replica int
	// Input is the templated session input.
	Input map[string]any
	// Upstreams maps upstream name to the proxy base URL for this session.
	Upstreams map[string]string
	// Env holds variables to inject into subprocess targets: one entry per
	// upstream inject.env name, plus the CRUCIBLE_* protocol variables.
	Env  map[string]string
	Seed seed.Seed
	// Now is the logical session start time handed to the agent
	// (CRUCIBLE_NOW). In replay it is the recorded value.
	Now         time.Time
	TraceParent string
	Deadline    time.Time
	// Claims receives claims reported during the session; each is journaled
	// immediately so its Seq orders it relative to exchanges.
	Claims ClaimSink
}

// ClaimSink journals claims as they are reported.
type ClaimSink interface {
	Claim(ctx context.Context, c model.Claim) error
}

// Target drives the agent under test for one trial. Sessions of a trial
// run concurrently, so RunSession must be safe for concurrent use.
type Target interface {
	// RunSession drives one session to completion. Agent failures (non-zero
	// exit, HTTP 5xx from the agent, timeout) are reported in the outcome
	// with a nil error; the error is reserved for failures to drive the
	// agent at all (spawn failure, connection refused), which make the
	// trial an error rather than a failure.
	RunSession(ctx context.Context, s *Session) (*model.SessionOutcome, error)
	// Close releases per-trial resources after all sessions ended.
	Close(ctx context.Context) error
}

// TargetFactory prepares the target adapter for one trial (for plugin
// targets this performs target/prepare).
type TargetFactory func(ctx context.Context, trial *TrialEnv) (Target, error)

// Prober takes snapshots for one probe declaration.
type Prober interface {
	Name() string
	Snapshot(ctx context.Context, trial *TrialEnv, phase state.Phase) (state.Snapshot, error)
}

// StepRunner executes setup and teardown steps.
type StepRunner interface {
	// Run executes one step and journals a step event (ok or not). A
	// returned error means the step failed.
	Run(ctx context.Context, trial *TrialEnv, phase string, step *spec.Step) error
}

// Systems gives probes and steps direct (non-proxied) access to the
// systems of record declared in an environment: database pools and HTTP
// clients to real upstream URLs with their configured headers. One Systems
// instance serves a whole run and is safe for concurrent use.
type Systems interface {
	Prober(p *spec.Probe) (Prober, error)
	Steps() StepRunner
	Close() error
}

// SystemsFactory opens the systems of record of an environment.
type SystemsFactory func(ctx context.Context, env *spec.Environment, secrets secret.Provider) (Systems, error)

// Extractor derives claims from a finished session's output. Structured
// claims arrive through ClaimSink and need no extractor.
type Extractor interface {
	Extract(ctx context.Context, trial *TrialEnv, outcome *model.SessionOutcome) ([]model.Claim, error)
}

// ExtractorFactory builds the extractor for a scenario's claim spec. It
// returns (nil, nil) for source=structured.
type ExtractorFactory func(c *spec.ClaimSpec, secrets secret.Provider) (Extractor, error)

// PluginHost starts and caches plugin processes for a run.
type PluginHost interface {
	// Call invokes method on the named plugin and decodes the result into
	// out (which may be nil).
	Call(ctx context.Context, plugin, method string, params any, out any) error
	// Notify registers a handler for notifications from a plugin
	// (session/claim, log); it replaces any previous handler for method.
	Notify(plugin, method string, handler func(params []byte))
	Close(ctx context.Context) error
}

// PluginHostFactory builds the plugin host for an environment.
type PluginHostFactory func(env *spec.Environment, secrets secret.Provider) (PluginHost, error)

// EvalInput is everything assertions and analyzers can see.
type EvalInput struct {
	Scenario *spec.Scenario
	Env      *spec.Environment
	Trace    *trace.Trace
	Deltas   map[string]state.Delta
	// Vars are the resolved scenario vars; EnvVars the environment vars.
	Vars    map[string]string
	EnvVars map[string]string
	Run     ids.RunID
	Index   int
	Seed    seed.Seed
	Mode    model.RunMode
}

// Evaluator evaluates a scenario's assertions.
type Evaluator interface {
	Evaluate(ctx context.Context, in *EvalInput) ([]model.AssertionResult, error)
}

// EvaluatorFactory compiles a scenario's assertions once per run.
type EvaluatorFactory func(s *spec.Scenario) (Evaluator, error)

// Analyzer is one built-in trace analyzer.
type Analyzer interface {
	// Name is the kebab-case analyzer name used in findings and reports.
	Name() string
	Analyze(ctx context.Context, in *EvalInput) ([]model.Finding, error)
}

// AnalyzerFactory returns the analyzers enabled for a scenario.
type AnalyzerFactory func(s *spec.Scenario) ([]Analyzer, error)

// Decision is a sequential stopping decision.
type Decision string

const (
	// Continue: run more trials.
	Continue Decision = "continue"
	// Accept: the scenario passes (H0 accepted).
	Accept Decision = "accept"
	// Reject: the scenario fails (H0 rejected).
	Reject Decision = "reject"
	// Exhausted: the trial budget ran out without a decision.
	Exhausted Decision = "exhausted"
)

// StoppingRule consumes valid trial outcomes in trial-index order and
// decides whether more trials are needed. Feeding outcomes in index order
// (not completion order) keeps the decision deterministic under parallel
// and distributed execution. Error trials are not fed.
type StoppingRule interface {
	Observe(pass bool) Decision
	Decision() Decision
	// Observed returns the number of outcomes consumed.
	Observed() int
}

// StoppingRuleFactory builds the stopping rule for a scenario's trials
// spec. Without trials.sequential the rule continues until trials.count
// valid outcomes were observed, then reports Exhausted.
type StoppingRuleFactory func(t *spec.Trials) (StoppingRule, error)

// NextSchedule computes the forced prefix for the next exhaustive
// exploration trial from the schedule of the previous one (nil for the
// first trial). ok is false when every schedule has been explored.
type NextSchedule func(prev *model.ScheduleInfo) (prefix []string, ok bool)

// SchedulerFactory builds the scheduler for one trial. It returns (nil,
// nil) when the scenario has no concurrency spec or strategy none. A
// non-empty forced prefix is replayed choice by choice before the strategy
// takes over; in replay mode the prefix is the complete recorded schedule.
type SchedulerFactory func(trial *TrialEnv, forced []string) (interpose.Scheduler, error)

// FaultPlannerFactory builds the live fault planner for one trial. It
// returns (nil, nil) when the scenario declares no faults.
type FaultPlannerFactory func(trial *TrialEnv) (interpose.FaultPlanner, error)

// LiveForwarderFactory builds the forwarder for one upstream; it is created
// once per run so connection pools are reused across trials.
type LiveForwarderFactory func(up *spec.Upstream) (interpose.Forwarder, error)

// ProxyFactory starts the proxy listeners for one trial.
type ProxyFactory func(ctx context.Context, cfg interpose.SetConfig) (interpose.Set, error)

// RedactorFactory builds the redactor for a run. Besides the configured
// rules it redacts the literal value of every secret reference in env
// (resolved through secrets). runKey is a per-run secret that keys the HMAC
// in redaction tags, so equal secrets map to equal tags within a run and to
// unrelated tags across runs.
type RedactorFactory func(ctx context.Context, env *spec.Environment, project *spec.Project, secrets secret.Provider, runKey []byte) (journal.Redactor, error)

// Replay pacing of streamed responses.
const (
	// PacingOriginal re-emits recorded chunks with their recorded timing.
	PacingOriginal = "original"
	// PacingFast re-emits recorded chunks immediately.
	PacingFast = "fast"
)

// Recording is a recorded trial to replay.
type Recording struct {
	Result model.TrialResult
	Events []journal.Event
	Blobs  journal.BlobReader
	// Pacing is PacingOriginal (default when empty) or PacingFast.
	// Injected latency faults are reproduced under both.
	Pacing string
}

// Replayer serves one replayed trial.
type Replayer interface {
	// Forwarder returns the replay forwarder for an upstream. Unmatched
	// requests yield an error of kind errs.KindDivergence and a
	// replay.divergence event.
	Forwarder(upstream string) interpose.Forwarder
	// Faults reproduces the recorded fault action of each matched exchange.
	Faults() interpose.FaultPlanner
	// Schedule returns the recorded release choices (nil when the recording
	// had no scheduler).
	Schedule() []string
	// Snapshot returns the recorded snapshot for a probe and phase; replay
	// does not contact systems of record.
	Snapshot(probe string, phase state.Phase) (state.Snapshot, bool)
	// Finish journals recorded exchanges that were never requested as
	// missing_request divergences and returns all divergences.
	Finish(ctx context.Context) ([]journal.Divergence, error)
}

// ReplayFactory prepares replay of one recorded trial.
type ReplayFactory func(ctx context.Context, trial *TrialEnv, rec *Recording) (Replayer, error)

// GuardRequest describes what a run is about to touch.
type GuardRequest struct {
	Run       ids.RunID
	Actor     string
	Env       *spec.Environment
	Project   *spec.Project
	Scenarios []*spec.Scenario
	Mode      model.RunMode
}

// Guard authorizes a run before anything is contacted. It records every
// decision (allow and refuse, per upstream and database) to its audit sink
// and returns an error of kind errs.KindGuard on refusal.
type Guard interface {
	Authorize(ctx context.Context, req GuardRequest) error
}

// Telemetry receives OpenTelemetry spans exported by the target and routes
// them to trial journals by trace id.
type Telemetry interface {
	// Endpoint is the OTLP/HTTP base URL to hand to targets
	// (OTEL_EXPORTER_OTLP_ENDPOINT), or "" when ingest is disabled.
	Endpoint() string
	// Route appends spans of traceID to sink as otel.span events (with the
	// session key) until the returned function is called. Every string of
	// a span (name, status message, attribute and resource values) passes
	// through red.Text first: spans routinely carry URLs with credentials
	// and prompt text. red may be nil only in tests.
	Route(traceID, session string, sink journal.Sink, red journal.Redactor) (unroute func())
	Close(ctx context.Context) error
}

// TelemetryFactory starts span ingest for an environment. It returns (nil,
// nil) when spec.telemetry.ingest is not configured.
type TelemetryFactory func(ctx context.Context, env *spec.Environment) (Telemetry, error)

// TrialTask is one unit of distributed work.
type TrialTask struct {
	Run      model.Run
	Bundle   *spec.Bundle
	Scenario string
	Index    int
	Attempt  int
	// SchedulePrefix carries a forced scheduling prefix (exhaustive
	// exploration), in ScheduleInfo choice format.
	SchedulePrefix []string
}

// TrialArtifacts is what executing a trial produces.
type TrialArtifacts struct {
	Result model.TrialResult
	// Blobs holds every blob the journal references, plus the journal
	// itself under Result.JournalBlob.
	Blobs journal.BlobReader
	// BlobDigests lists every digest to upload.
	BlobDigests []string
}

// TrialExecutor executes one trial (implemented by the runner, used by
// distributed workers).
type TrialExecutor interface {
	ExecuteTrial(ctx context.Context, task *TrialTask) (*TrialArtifacts, error)
}

// AuditSink records guard and operator decisions.
type AuditSink interface {
	Audit(ctx context.Context, r model.AuditRecord) error
}

// Components are the implementations the runner composes. All fields are
// required except Telemetry (nil disables span ingest) and Clock (nil
// means the system clock).
type Components struct {
	Guard         Guard
	Secrets       secret.Provider
	Redactors     RedactorFactory
	Proxies       ProxyFactory
	Forwarders    LiveForwarderFactory
	Faults        FaultPlannerFactory
	Schedulers    SchedulerFactory
	Explore       NextSchedule
	Replays       ReplayFactory
	Targets       TargetFactory
	Systems       SystemsFactory
	Plugins       PluginHostFactory
	Extractors    ExtractorFactory
	Evaluators    EvaluatorFactory
	Analyzers     AnalyzerFactory
	StoppingRules StoppingRuleFactory
	Telemetry     TelemetryFactory
	Clock         journal.Clock
}
