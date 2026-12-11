package spec

import "github.com/invopop/jsonschema"

// Environment binds a scenario's logical upstreams, databases and target to
// a concrete deployment (developer laptop, CI, staging). The same scenarios
// run against different environment files.
type Environment struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Metadata   Metadata        `json:"metadata"`
	Spec       EnvironmentSpec `json:"spec"`

	Source *Source `json:"-"`
}

// EnvironmentSpec is the body of an Environment.
type EnvironmentSpec struct {
	// Designation is the default designation for upstreams and databases
	// that do not declare their own.
	Designation Designation `json:"designation"`
	Upstreams   []Upstream  `json:"upstreams"`
	Databases   []Database  `json:"databases,omitempty"`
	Target      Target      `json:"target"`
	Plugins     []PluginDef `json:"plugins,omitempty"`
	Proxy       ProxySpec   `json:"proxy,omitempty"`
	Guard       GuardSpec   `json:"guard,omitempty"`
	Redaction   Redaction   `json:"redaction,omitempty"`
	Limits      Limits      `json:"limits,omitempty"`
	Telemetry   Telemetry   `json:"telemetry,omitempty"`
	// Vars are environment parameters available to templates as
	// ${environment.NAME}. They must not contain secrets.
	Vars map[string]string `json:"vars,omitempty"`
}

// UpstreamKind distinguishes business APIs from model providers.
type UpstreamKind string

const (
	UpstreamHTTP UpstreamKind = "http"
	UpstreamLLM  UpstreamKind = "llm"
)

// JSONSchema implements jsonschema customisation.
func (UpstreamKind) JSONSchema() *jsonschema.Schema {
	return enumSchema("http for business APIs, llm for model providers (default http)", "http", "llm")
}

// Upstream declares one dependency the agent reaches through the proxy.
type Upstream struct {
	Name string `json:"name"`
	// URL is the real base URL (scheme://host[:port][/base-path]).
	URL         string       `json:"url"`
	Kind        UpstreamKind `json:"kind,omitempty"`
	Designation Designation  `json:"designation,omitempty"`
	// Inject lists environment variable names that receive the proxy base
	// URL for this upstream in subprocess targets (for example
	// CALENDAR_BASE_URL or ANTHROPIC_BASE_URL).
	Inject Inject `json:"inject,omitempty"`
	// Headers are added to forwarded requests, setup steps and probes.
	// Values may reference secrets: ${env:NAME} or ${file:/path}.
	Headers map[string]string `json:"headers,omitempty"`
	TLS     *TLS              `json:"tls,omitempty"`
	// Listen fixes the proxy listen address (host:port). Default is an
	// ephemeral loopback port per session; fixed addresses are required for
	// long-running targets that read upstream URLs once at startup.
	Listen string `json:"listen,omitempty"`
	// Timeout bounds one forwarded request (default 120s).
	Timeout Duration `json:"timeout,omitempty"`
	// PreserveAcceptEncoding forwards the client's Accept-Encoding. By
	// default the proxy requests identity encoding so bodies are inspectable.
	PreserveAcceptEncoding bool `json:"preserveAcceptEncoding,omitempty"`
	// GuardOverride acknowledges a denylist match for this host.
	GuardOverride *GuardOverride `json:"guardOverride,omitempty"`
}

// Inject configures base-URL injection into the target environment.
type Inject struct {
	Env []string `json:"env,omitempty"`
}

// TLS configures the proxy's client connection to an upstream.
type TLS struct {
	CAFile             string `json:"caFile,omitempty"`
	ServerName         string `json:"serverName,omitempty"`
	InsecureSkipVerify bool   `json:"insecureSkipVerify,omitempty"`
}

// GuardOverride acknowledges that a host matching a denylist pattern is
// nonetheless a non-production system. The reason is written to the audit log.
type GuardOverride struct {
	Pattern string `json:"pattern"`
	Reason  string `json:"reason"`
}

// Database declares a SQL system of record used by probes and steps.
type Database struct {
	Name string `json:"name"`
	// Driver is currently "postgres".
	Driver string `json:"driver,omitempty"`
	// DSN usually references a secret: ${env:CALENDAR_DATABASE_URL}.
	DSN           string         `json:"dsn"`
	Designation   Designation    `json:"designation,omitempty"`
	GuardOverride *GuardOverride `json:"guardOverride,omitempty"`
}

// Target declares how to drive the agent. Exactly one variant must be set.
type Target struct {
	HTTP       *HTTPTarget       `json:"http,omitempty"`
	Subprocess *SubprocessTarget `json:"subprocess,omitempty"`
	Plugin     *PluginCall       `json:"plugin,omitempty"`
}

// HTTPTarget drives a long-running agent service by POSTing one request per
// session.
type HTTPTarget struct {
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
	// Timeout bounds one session request (default: the session timeout).
	Timeout Duration `json:"timeout,omitempty"`
}

// SubprocessTarget runs one process per session.
type SubprocessTarget struct {
	Command []string `json:"command"`
	Dir     string   `json:"dir,omitempty"`
	// Env sets variables for the process; values may reference secrets.
	Env map[string]string `json:"env,omitempty"`
	// InheritEnv lists variables passed through from Crucible's environment
	// (for example PATH, HOME, ANTHROPIC_API_KEY). Nothing else is inherited.
	InheritEnv []string `json:"inheritEnv,omitempty"`
}

// PluginDef declares an out-of-process plugin (JSON-RPC over stdio).
type PluginDef struct {
	Name       string            `json:"name"`
	Command    []string          `json:"command"`
	Dir        string            `json:"dir,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	InheritEnv []string          `json:"inheritEnv,omitempty"`
	// StartTimeout bounds process start and initialize (default 10s).
	StartTimeout Duration `json:"startTimeout,omitempty"`
}

// Attribution selects how proxied requests are attributed to sessions.
type Attribution string

const (
	// AttributionListener gives every (session, upstream) its own listener.
	AttributionListener Attribution = "listener"
	// AttributionHeader uses one listener per upstream and reads the
	// Crucible-Session header (or the W3C traceparent trace id registered
	// for the session).
	AttributionHeader Attribution = "header"
)

// JSONSchema implements jsonschema customisation.
func (Attribution) JSONSchema() *jsonschema.Schema {
	return enumSchema("Session attribution mode (default listener)", "listener", "header")
}

// ProxySpec configures the interposition proxies.
type ProxySpec struct {
	Attribution Attribution `json:"attribution,omitempty"`
	// Bind is the listen host for ephemeral listeners (default 127.0.0.1).
	Bind string `json:"bind,omitempty"`
	// MaxBodyBytes bounds bodies (default 16 MiB). A larger request body
	// is refused with 413 and journaled as note proxy.body_too_large; a
	// larger response body is delivered in full and journaled truncated.
	MaxBodyBytes int64 `json:"maxBodyBytes,omitempty"`
}

// GuardSpec extends the authorization guard.
type GuardSpec struct {
	// DenyHosts are host glob patterns that are always refused unless an
	// upstream carries a matching guardOverride.
	DenyHosts []string `json:"denyHosts,omitempty"`
}

// Redaction adds redaction rules to the built-in defaults (which cannot be
// disabled).
type Redaction struct {
	Headers  []string        `json:"headers,omitempty"`
	JSONKeys []string        `json:"jsonKeys,omitempty"`
	Patterns []RedactPattern `json:"patterns,omitempty"`
}

// RedactPattern redacts every match of Regex in bodies and text.
type RedactPattern struct {
	Name  string `json:"name"`
	Regex string `json:"regex"`
}

// Limits constrain distributed execution against this environment.
type Limits struct {
	// ConcurrencyKey groups environments that share capacity (default: the
	// environment name).
	ConcurrencyKey string `json:"concurrencyKey,omitempty"`
	// MaxConcurrentTrials bounds trials executing at once across all
	// workers (0 = unlimited).
	MaxConcurrentTrials int `json:"maxConcurrentTrials,omitempty"`
}

// Telemetry configures trace ingest from the target.
type Telemetry struct {
	Ingest *Ingest `json:"ingest,omitempty"`
}

// Ingest enables the OTLP/HTTP receiver for target traces.
type Ingest struct {
	// Listen is the receiver address (default 127.0.0.1:0).
	Listen string `json:"listen,omitempty"`
}
