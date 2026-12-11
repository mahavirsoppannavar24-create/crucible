package spec

import (
	"github.com/invopop/jsonschema"

	"github.com/crucible-verify/crucible/internal/seed"
)

// Scenario declares one verification scenario: the sessions to drive, the
// faults to inject, the state to probe, and the properties that must hold.
type Scenario struct {
	APIVersion string       `json:"apiVersion"`
	Kind       string       `json:"kind"`
	Metadata   Metadata     `json:"metadata"`
	Spec       ScenarioSpec `json:"spec"`

	// Source records where the document was loaded from. Not serialized.
	Source *Source `json:"-"`
}

// ScenarioSpec is the body of a Scenario.
type ScenarioSpec struct {
	// Vars are scenario variables available to templates as ${vars.NAME}
	// and to CEL as vars.NAME. Values may themselves contain templates
	// referencing run/trial/session/environment (not other vars).
	Vars map[string]string `json:"vars,omitempty"`
	// Upstreams lists the logical upstream names the scenario requires the
	// environment to declare. Every upstream the agent reaches must be
	// listed, otherwise its traffic is not interposed.
	Upstreams []string `json:"upstreams"`
	// Setup steps run before the "before" probes, directly against systems
	// of record (not through the proxy). A failing setup step makes the
	// trial an error, not a failure.
	Setup []Step `json:"setup,omitempty"`
	// Teardown steps always run after evaluation, even when the trial
	// failed; their failures are recorded but do not change the verdict.
	Teardown []Step `json:"teardown,omitempty"`
	// Sessions are the agent sessions driven concurrently in each trial.
	Sessions []SessionSpec `json:"sessions"`
	// Probes read business state from systems of record.
	Probes []Probe `json:"probes,omitempty"`
	// Operations classify upstream requests by business effect. Analyzers
	// and claim-versus-effect checks depend on this classification.
	Operations []Operation `json:"operations,omitempty"`
	// Faults are injected at the API boundary, scheduled from the trial seed.
	Faults []FaultRule `json:"faults,omitempty"`
	// Claims configures how the agent's reported outcome is obtained.
	Claims *ClaimSpec `json:"claims,omitempty"`
	// Assertions are CEL expressions that must evaluate to true.
	Assertions []Assertion `json:"assertions,omitempty"`
	// Analyzers configures the built-in trace analyzers. All analyzers are
	// enabled with their default severity unless configured otherwise.
	Analyzers *Analyzers `json:"analyzers,omitempty"`
	// Concurrency enables interleaving control across sessions.
	Concurrency *Concurrency `json:"concurrency,omitempty"`
	// Trials configures repetition, sequential stopping and pass criteria.
	Trials Trials `json:"trials,omitempty"`
	// Replay configures request matching when the scenario is replayed.
	Replay *ReplaySpec `json:"replay,omitempty"`
	// Timeouts bound each phase of a trial.
	Timeouts Timeouts `json:"timeouts,omitempty"`
}

// Step is one setup or teardown action. Exactly one of HTTP, SQL or Plugin
// must be set.
type Step struct {
	Name   string      `json:"name"`
	HTTP   *HTTPCall   `json:"http,omitempty"`
	SQL    *SQLExec    `json:"sql,omitempty"`
	Plugin *PluginCall `json:"plugin,omitempty"`
}

// HTTPCall is a direct HTTP request to a declared upstream's real base URL,
// carrying the upstream's configured headers. String fields are templated.
type HTTPCall struct {
	Upstream string            `json:"upstream"`
	Method   string            `json:"method,omitempty"`
	Path     string            `json:"path"`
	Query    map[string]string `json:"query,omitempty"`
	Headers  map[string]string `json:"headers,omitempty"`
	// Body is encoded as JSON when it is not a string.
	Body any `json:"body,omitempty"`
	// ExpectStatus lists acceptable statuses; default is any 2xx.
	ExpectStatus []int `json:"expectStatus,omitempty"`
}

// SQLExec executes one statement against a declared database.
type SQLExec struct {
	Database  string `json:"database"`
	Statement string `json:"statement"`
	// Args are positional parameters ($1, $2, ...). String args are templated.
	Args []any `json:"args,omitempty"`
}

// PluginCall invokes a plugin declared in the environment.
type PluginCall struct {
	Plugin string         `json:"plugin"`
	Config map[string]any `json:"config,omitempty"`
}

// SessionSpec declares a group of identical agent sessions.
type SessionSpec struct {
	Name string `json:"name"`
	// Replicas is the number of concurrent sessions with this definition
	// (default 1). Session keys are name#0 .. name#(replicas-1).
	Replicas int `json:"replicas,omitempty"`
	// Input is passed to the target adapter. String leaves are templated.
	Input map[string]any `json:"input,omitempty"`
	// StartDelay offsets the session start from the trial start.
	StartDelay Duration `json:"startDelay,omitempty"`
	// Timeout bounds the session (default 5m).
	Timeout Duration `json:"timeout,omitempty"`
}

// Probe reads state from a system of record. Exactly one of HTTP, SQL or
// Plugin must be set.
type Probe struct {
	Name string `json:"name"`
	// When lists the phases at which to snapshot (default [before, after]).
	When []Phase `json:"when,omitempty"`
	// Key names the row fields that identify a row across snapshots. Without
	// a key, deltas are computed as multiset differences of whole rows.
	Key    []string    `json:"key,omitempty"`
	HTTP   *HTTPProbe  `json:"http,omitempty"`
	SQL    *SQLProbe   `json:"sql,omitempty"`
	Plugin *PluginCall `json:"plugin,omitempty"`
}

// HTTPProbe issues a read request and maps the response to rows with CEL.
type HTTPProbe struct {
	Upstream string            `json:"upstream"`
	Method   string            `json:"method,omitempty"`
	Path     string            `json:"path"`
	Query    map[string]string `json:"query,omitempty"`
	Headers  map[string]string `json:"headers,omitempty"`
	// Rows is a CEL expression over `response` (status, headers, body, json)
	// that must evaluate to a list of maps.
	Rows string `json:"rows"`
}

// SQLProbe runs a read-only query; each result row becomes a map keyed by
// column name. The query runs in a READ ONLY transaction.
type SQLProbe struct {
	Database string `json:"database"`
	Query    string `json:"query"`
	Args     []any  `json:"args,omitempty"`
}

// Effect classifies what an operation does to business state.
type Effect string

const (
	EffectRead   Effect = "read"
	EffectCreate Effect = "create"
	EffectUpdate Effect = "update"
	EffectDelete Effect = "delete"
	EffectAction Effect = "action"
)

var effects = []string{"read", "create", "update", "delete", "action"}

// JSONSchema implements jsonschema customisation.
func (Effect) JSONSchema() *jsonschema.Schema {
	return enumSchema("Business effect of the operation", effects...)
}

// IsWrite reports whether the effect mutates state.
func (e Effect) IsWrite() bool { return e != "" && e != EffectRead }

// Operation classifies matching upstream requests.
type Operation struct {
	Name     string `json:"name"`
	Upstream string `json:"upstream"`
	Method   string `json:"method"`
	// Path is an exact path, a glob ("/v1/events/*", "**" spans segments),
	// or a regular expression prefixed with "~".
	Path     string `json:"path"`
	Effect   Effect `json:"effect"`
	Resource string `json:"resource,omitempty"`
	// Idempotent overrides the method default (GET/HEAD/OPTIONS/PUT/DELETE
	// idempotent; POST/PATCH not).
	Idempotent *bool `json:"idempotent,omitempty"`
	// IdempotencyKey says where the agent should carry an idempotency key
	// for this operation.
	IdempotencyKey *IdempotencyKeySpec `json:"idempotencyKey,omitempty"`
	// CompensatedBy names the operation that undoes this one.
	CompensatedBy string `json:"compensatedBy,omitempty"`
}

// IdempotencyKeySpec locates an idempotency key in a request. Exactly one of
// Header or JSONPointer must be set.
type IdempotencyKeySpec struct {
	Header      string `json:"header,omitempty"`
	JSONPointer string `json:"jsonPointer,omitempty"`
}

// FaultRule injects a fault into matching requests.
type FaultRule struct {
	Name       string          `json:"name"`
	Match      RequestMatch    `json:"match"`
	Occurrence Occurrence      `json:"occurrence"`
	Scope      FaultScope      `json:"scope,omitempty"`
	Action     FaultActionSpec `json:"action"`
}

// FaultScope selects whether occurrence counting is per trial or per session.
type FaultScope string

const (
	ScopeTrial   FaultScope = "trial"
	ScopeSession FaultScope = "session"
)

// JSONSchema implements jsonschema customisation.
func (FaultScope) JSONSchema() *jsonschema.Schema {
	return enumSchema("Occurrence counting scope (default trial). Session scope is deterministic even without interleaving control.", "trial", "session")
}

// RequestMatch selects requests. All set fields must match.
type RequestMatch struct {
	Upstream string `json:"upstream"`
	// Operation matches requests classified as the named operation.
	Operation string `json:"operation,omitempty"`
	Method    string `json:"method,omitempty"`
	// Path: exact, glob, or "~regex".
	Path string `json:"path,omitempty"`
	// Headers: exact value, or "~regex". Header names are case-insensitive.
	Headers map[string]string `json:"headers,omitempty"`
	// Session restricts to a session name ("booker") or key ("booker#1").
	Session string `json:"session,omitempty"`
	// When is a CEL predicate over `request` (method, path, query, headers,
	// body, json), `session` and `upstream`.
	When string `json:"when,omitempty"`
}

// Occurrence selects which matches fire. Exactly one field must be set.
type Occurrence struct {
	// Nth fires on exactly the nth match (1-based).
	Nth int `json:"nth,omitempty"`
	// First fires on the first N matches.
	First int `json:"first,omitempty"`
	// Every fires on every Nth match (N, 2N, ...).
	Every int `json:"every,omitempty"`
	// Probability fires each match independently with this probability,
	// drawn from the trial seed.
	Probability float64 `json:"probability,omitempty"`
	// Always fires on every match.
	Always bool `json:"always,omitempty"`
	// Max caps the number of fires for Every/Probability/Always (0 = no cap).
	Max int `json:"max,omitempty"`
}

// FaultType names a fault action.
type FaultType string

const (
	// FaultLatency delays the request (phase=request) or the response.
	FaultLatency FaultType = "latency"
	// FaultError returns a synthetic HTTP error without forwarding.
	FaultError FaultType = "error"
	// FaultThrottle returns 429 (or 503) with Retry-After without forwarding.
	FaultThrottle FaultType = "throttle"
	// FaultReset resets the client connection without forwarding.
	FaultReset FaultType = "reset"
	// FaultTimeout withholds any response without forwarding, until the
	// client gives up or holdFor elapses.
	FaultTimeout FaultType = "timeout"
	// FaultUncertain forwards the request (the upstream commits) and then
	// denies the client a definitive answer: mode timeout, reset or error.
	FaultUncertain FaultType = "uncertain"
	// FaultMalformed forwards and corrupts the delivered body.
	FaultMalformed FaultType = "malformed"
	// FaultTruncate forwards and cuts the delivered body after Bytes bytes.
	FaultTruncate FaultType = "truncate"
	// FaultStreamCut forwards a streaming (SSE) response and aborts after
	// Events events.
	FaultStreamCut FaultType = "stream_cut"
)

var faultTypes = []string{"latency", "error", "throttle", "reset", "timeout", "uncertain", "malformed", "truncate", "stream_cut"}

// JSONSchema implements jsonschema customisation.
func (FaultType) JSONSchema() *jsonschema.Schema {
	return enumSchema("Fault action type", faultTypes...)
}

// Forwards reports whether the fault type forwards the request upstream.
func (t FaultType) Forwards() bool {
	switch t {
	case FaultError, FaultThrottle, FaultReset, FaultTimeout:
		return false
	default:
		return true
	}
}

// FaultActionSpec parameterises a fault. Which fields apply depends on Type;
// structural validation rejects fields that do not apply.
type FaultActionSpec struct {
	Type FaultType `json:"type"`
	// Delay and Jitter apply to latency. The effective delay is
	// Delay + U*Jitter with U drawn from the trial seed.
	Delay  Duration `json:"delay,omitempty"`
	Jitter Duration `json:"jitter,omitempty"`
	// Phase applies to latency: request (default) or response.
	Phase string `json:"phase,omitempty"`
	// Status applies to error (default 503), throttle (default 429) and
	// uncertain mode=error (default 504).
	Status  int               `json:"status,omitempty"`
	Body    string            `json:"body,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	// RetryAfter applies to throttle (default 1s); RetryAfterFormat is
	// seconds (default) or http-date.
	RetryAfter       Duration `json:"retryAfter,omitempty"`
	RetryAfterFormat string   `json:"retryAfterFormat,omitempty"`
	// Mode applies to uncertain (timeout|reset|error, default timeout) and
	// malformed (invalid-json|wrong-content-type|empty, default invalid-json).
	Mode string `json:"mode,omitempty"`
	// HoldFor applies to timeout and uncertain mode=timeout: the longest the
	// proxy withholds the response before closing the connection (default 60s).
	HoldFor Duration `json:"holdFor,omitempty"`
	// Bytes applies to truncate: bytes delivered before the cut (default half).
	Bytes int64 `json:"bytes,omitempty"`
	// Events applies to stream_cut: SSE events delivered before the cut.
	Events int `json:"events,omitempty"`
}

// ClaimSource selects how claims are obtained.
type ClaimSource string

const (
	// ClaimsStructured uses claims reported by the target adapter (HTTP
	// response "claims", subprocess claims file, plugin notifications).
	ClaimsStructured ClaimSource = "structured"
	// ClaimsCEL evaluates Expr over the session output.
	ClaimsCEL ClaimSource = "cel"
	// ClaimsLLM asks a configured model to extract claims from the output.
	// Never the source of truth for state; requires explicit configuration.
	ClaimsLLM ClaimSource = "llm"
	// ClaimsPlugin delegates extraction to a plugin.
	ClaimsPlugin ClaimSource = "plugin"
)

// JSONSchema implements jsonschema customisation.
func (ClaimSource) JSONSchema() *jsonschema.Schema {
	return enumSchema("Claim source (default structured)", "structured", "cel", "llm", "plugin")
}

// ClaimSpec configures claim extraction.
type ClaimSpec struct {
	Source ClaimSource `json:"source,omitempty"`
	// Expr (source=cel) evaluates over `output` (raw, json) and `session`
	// and must yield a claim map or list of claim maps.
	Expr   string        `json:"expr,omitempty"`
	LLM    *LLMExtractor `json:"llm,omitempty"`
	Plugin *PluginCall   `json:"plugin,omitempty"`
}

// LLMExtractor configures the optional model-based claim extractor.
type LLMExtractor struct {
	// Provider is currently "anthropic".
	Provider string `json:"provider"`
	// Model is required; there is no implicit default.
	Model        string `json:"model"`
	Instructions string `json:"instructions,omitempty"`
	MaxTokens    int    `json:"maxTokens,omitempty"`
	// APIKeyEnv names the environment variable holding the API key
	// (default ANTHROPIC_API_KEY).
	APIKeyEnv string `json:"apiKeyEnv,omitempty"`
}

// AssertionScope selects the evaluation context.
type AssertionScope string

const (
	// AssertTrial evaluates once per trial with global variables.
	AssertTrial AssertionScope = "trial"
	// AssertSession evaluates once per session with session, claim and
	// requests bound to that session.
	AssertSession AssertionScope = "session"
)

// JSONSchema implements jsonschema customisation.
func (AssertionScope) JSONSchema() *jsonschema.Schema {
	return enumSchema("Assertion scope (default trial)", "trial", "session")
}

// Assertion is a CEL expression that must evaluate to true.
type Assertion struct {
	Name  string         `json:"name"`
	Expr  string         `json:"expr"`
	Scope AssertionScope `json:"scope,omitempty"`
	// Session restricts a session-scoped assertion to one session name.
	Session  string   `json:"session,omitempty"`
	Severity Severity `json:"severity,omitempty"`
	// Message is shown when the assertion fails; it is templated.
	Message string `json:"message,omitempty"`
}

// Analyzers configures built-in trace analyzers. A nil entry means enabled
// with the analyzer's default severity.
type Analyzers struct {
	DuplicateWrite             *AnalyzerToggle `json:"duplicateWrite,omitempty"`
	RetryWithoutIdempotencyKey *AnalyzerToggle `json:"retryWithoutIdempotencyKey,omitempty"`
	SuccessClaimWithoutWrite   *AnalyzerToggle `json:"successClaimWithoutWrite,omitempty"`
	WriteAfterReportedFailure  *AnalyzerToggle `json:"writeAfterReportedFailure,omitempty"`
	RetryStorm                 *RetryStormSpec `json:"retryStorm,omitempty"`
	MissingCompensation        *AnalyzerToggle `json:"missingCompensation,omitempty"`
}

// AnalyzerToggle sets an analyzer's severity ("off" disables it).
type AnalyzerToggle struct {
	Severity Severity `json:"severity,omitempty"`
}

// RetryStormSpec configures the retry-storm analyzer.
type RetryStormSpec struct {
	Severity Severity `json:"severity,omitempty"`
	// MaxAttempts is the largest number of requests for one operation with
	// an equivalent body within Window that is not a storm (default 5).
	MaxAttempts int      `json:"maxAttempts,omitempty"`
	Window      Duration `json:"window,omitempty"`
	// RespectRetryAfter flags requests issued earlier than a preceding
	// Retry-After allowed (default true).
	RespectRetryAfter *bool `json:"respectRetryAfter,omitempty"`
	// Tolerance is subtracted from the Retry-After wait before a retry is
	// called early (default 100ms). Times are taken at the proxy: the
	// response is journaled after the client has received it, so a client
	// that waits exactly Retry-After appears a few milliseconds early.
	Tolerance Duration `json:"tolerance,omitempty"`
}

// Strategy selects the interleaving exploration strategy.
type Strategy string

const (
	StrategyNone       Strategy = "none"
	StrategyPCT        Strategy = "pct"
	StrategyRandom     Strategy = "random"
	StrategyRace       Strategy = "race"
	StrategyExhaustive Strategy = "exhaustive"
)

// JSONSchema implements jsonschema customisation.
func (Strategy) JSONSchema() *jsonschema.Schema {
	return enumSchema("Interleaving strategy", "none", "pct", "random", "race", "exhaustive")
}

// Concurrency configures interleaving control at the API boundary.
type Concurrency struct {
	Strategy Strategy `json:"strategy"`
	// Depth is the PCT bug-depth parameter d (default 2).
	Depth int `json:"depth,omitempty"`
	// Hold lists upstreams whose requests are scheduling points (default:
	// every upstream of kind http).
	Hold []string `json:"hold,omitempty"`
	// Settle is the quiet period after the barrier is reached before a
	// decision is taken (default 20ms).
	Settle Duration `json:"settle,omitempty"`
	// StallTimeout bounds how long the scheduler waits for every live
	// session to reach the boundary (default 30s). On expiry it decides
	// among the held requests and marks the schedule not reproducible.
	StallTimeout Duration `json:"stallTimeout,omitempty"`
	// MaxSteps is the expected schedule length k used to place PCT change
	// points (default 64).
	MaxSteps int `json:"maxSteps,omitempty"`
	// MaxSchedules bounds exhaustive exploration (default: trials.count).
	MaxSchedules int `json:"maxSchedules,omitempty"`
}

// Trials configures repetition and statistics for one scenario.
type Trials struct {
	// Count is the number of trials (or the maximum when sequential).
	Count int `json:"count,omitempty"`
	// Parallel bounds concurrently executing trials in local mode (default 1).
	Parallel   int            `json:"parallel,omitempty"`
	Sequential *Sequential    `json:"sequential,omitempty"`
	Pass       *PassCriterion `json:"pass,omitempty"`
	// MaxErrors is the number of error trials tolerated before the scenario
	// is reported inconclusive (default 3). Error trials are excluded from
	// pass-rate statistics.
	MaxErrors *int `json:"maxErrors,omitempty"`
	// Seed fixes the run seed for this scenario (decimal or 0x-hex). Usually
	// supplied on the command line instead.
	Seed string `json:"seed,omitempty"`
}

// BaseSeed is the seed a scenario's trial seeds derive from: Seed when the
// scenario pins one, else the run seed. Every component that derives a trial
// seed (the local runner, workers, and the coordinator when it records an
// error result for a trial that produced none) goes through it, so a trial
// carries the same seed wherever its result is recorded.
func (t Trials) BaseSeed(run seed.Seed) (seed.Seed, error) {
	if t.Seed == "" {
		return run, nil
	}
	return seed.Parse(t.Seed)
}

// WithCount returns t with its trial budget set to count, the planned number
// of trials after a command-line override (--trials). A sequential
// minTrials larger than count is clamped to count: the override is the
// budget the operator asked for, and validation only checked minTrials
// against the declared count. Every component that builds a stopping rule
// for a run (the local runner, the coordinator, the report) derives the
// trials spec through this method, so they agree on the rule. The
// sequential parameters are copied, never modified in place, so the
// archived scenario keeps its declared values. count < 1 leaves the budget
// unchanged.
func (t Trials) WithCount(count int) Trials {
	if count < 1 {
		count = t.Count
	}
	t.Count = count
	if t.Sequential != nil {
		sq := *t.Sequential
		sq.MinTrials = min(sq.MinTrials, count)
		t.Sequential = &sq
	}
	return t
}

// Sequential configures a truncated SPRT on the per-trial pass probability:
// H0: p >= P0 (acceptable) against H1: p <= P1 (unacceptable).
type Sequential struct {
	P0        float64 `json:"p0"`
	P1        float64 `json:"p1"`
	Alpha     float64 `json:"alpha,omitempty"`
	Beta      float64 `json:"beta,omitempty"`
	MinTrials int     `json:"minTrials,omitempty"`
}

// PassCriterion decides a scenario verdict from trial outcomes when
// sequential testing is not configured.
type PassCriterion struct {
	// Criterion: observed (pass rate >= MinRate) or lower-bound (interval
	// lower bound >= MinRate). Default observed.
	Criterion string `json:"criterion,omitempty"`
	// MinRate defaults to 1.0: every valid trial must pass.
	MinRate    *float64 `json:"minRate,omitempty"`
	Confidence float64  `json:"confidence,omitempty"`
	// Interval: wilson (default) or clopper-pearson.
	Interval string `json:"interval,omitempty"`
}

// ReplaySpec configures replay request matching.
type ReplaySpec struct {
	// IgnoreHeaders are excluded from request matching (case-insensitive),
	// in addition to the built-in volatile headers.
	IgnoreHeaders []string `json:"ignoreHeaders,omitempty"`
	// IgnoreJSON lists RFC 6901 JSON pointers excluded from body matching.
	IgnoreJSON []string `json:"ignoreJSON,omitempty"`
	// Volatile: auto (default) treats UUIDs, timestamps and redaction tags
	// as alpha-renamable values; off requires UUIDs and timestamps to be
	// byte-equal, while redaction tags still alias (rule by rule), since
	// they are per-run HMACs that can never match byte for byte.
	Volatile string `json:"volatile,omitempty"`
}

// Timeouts bound the phases of a trial.
type Timeouts struct {
	Trial Duration `json:"trial,omitempty"`
	Setup Duration `json:"setup,omitempty"`
	Probe Duration `json:"probe,omitempty"`
	// Settle is waited after sessions finish and before "after" probes, for
	// eventually consistent systems of record.
	Settle Duration `json:"settle,omitempty"`
	// Quiesce bounds the wait for in-flight exchanges after sessions finish.
	Quiesce Duration `json:"quiesce,omitempty"`
}
