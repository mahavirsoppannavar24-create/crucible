// Package plugin implements the host side of Crucible's plugin protocol: a
// JSON-RPC 2.0 conversation over a child process's stdin and stdout, one
// JSON object per line, used for target adapters, state probes, setup and
// teardown steps, and claim extractors written in any language.
//
// # Lifecycle
//
// A plugin process is started lazily on its first use and lives until the
// host is closed (one host per run, shared by every trial). Start covers
// process creation and the initialize handshake and is bounded by the
// plugin's startTimeout. The process is never restarted: if it exits, every
// call in flight fails with a KindTarget error naming the exit status and the
// tail of the plugin's stderr, and so does every later call.
//
// # Messages
//
// Host to plugin requests: initialize, shutdown, target/prepare,
// target/runSession, probe/snapshot, step/run, extractor/extract. Host to
// plugin notifications: $/cancelRequest {id}, exit. Plugin to host
// notifications: session/claim {session, claim} and log {level, message}.
// The host answers requests the plugin sends with -32601 (method not found).
//
// Calls run concurrently; the host keeps a map from request id to waiter.
// When a call's context ends before the response arrives, the host sends
// $/cancelRequest and returns the context error without waiting; a late
// response is discarded. A plugin that supports cancellation should answer
// the cancelled request with -32800.
//
// Notifications are dispatched sequentially, in the order the plugin wrote
// them, from the goroutine that reads the plugin's stdout, and before any
// later response is processed. A handler may therefore rely on every
// notification a plugin wrote before answering a request having been handled
// when that request's Call returns. Handlers must not block for long and must
// not call back into the host.
//
// # Limits
//
// A message line may be at most 16 MiB. A longer line, a line that is not a
// JSON object, or a response that carries neither result nor error is a
// protocol violation: the plugin is killed and its calls fail.
//
// # Errors
//
// An error response is mapped to an *errs.Error that wraps the *RPCError.
// The kind depends on the code and on the method's family:
//
//	-32800 request cancelled        KindCancelled
//	-32601 method not found         KindConfig (plugin lacks the capability)
//	-32602 invalid params           KindInvalidSpec (usually the config block)
//	-32700, -32600                  KindInternal (the host sent a malformed message)
//	-32603 and -32000..-32099       KindTarget for target/* and extractor/*,
//	                                KindProbe for probe/* and step/*
//	any other code                  as -32603
//
// Failures to start (spawn error, handshake timeout, protocol mismatch) are
// KindUnavailable; calling a plugin the environment does not declare is
// KindConfig; a plugin that crashed or violated the protocol is KindTarget.
package plugin

import (
	"encoding/json"
	"strings"

	"github.com/crucible-verify/crucible/internal/core"
)

// ProtocolVersion is the only protocol version this host speaks.
const ProtocolVersion = "1"

// Method and notification names.
const (
	MethodInitialize       = "initialize"
	MethodShutdown         = "shutdown"
	MethodExit             = "exit"
	MethodCancelRequest    = "$/cancelRequest"
	MethodTargetPrepare    = "target/prepare"
	MethodTargetRunSession = "target/runSession"
	MethodProbeSnapshot    = "probe/snapshot"
	MethodStepRun          = "step/run"
	MethodExtract          = "extractor/extract"

	// NotifySessionClaim carries one claim reported while a session runs.
	NotifySessionClaim = "session/claim"
	// NotifyLog carries a log record from the plugin.
	NotifyLog = "log"
)

// Capabilities a plugin may declare in its initialize result.
const (
	CapTarget    = "target"
	CapProbe     = "probe"
	CapStep      = "step"
	CapExtractor = "extractor"
)

// JSON-RPC error codes. The range -32099..-32000 is reserved for errors
// defined by individual plugins.
const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternalError  = -32603
	CodeCancelled      = -32800
)

// InitializeParams is the params object of the initialize request.
type InitializeParams struct {
	Protocol string `json:"protocol"`
	Crucible string `json:"crucible"`
	Plugin   string `json:"plugin"`
	// Config is always an empty object: plugin definitions carry no
	// configuration of their own. Per-use configuration travels in the
	// config member of each request.
	Config map[string]any `json:"config"`
}

// InitializeResult is the result of the initialize request.
type InitializeResult struct {
	Protocol     string   `json:"protocol"`
	Capabilities []string `json:"capabilities"`
}

// Trial is the trial context sent with target, probe and step requests.
type Trial struct {
	Run      string `json:"run"`
	Scenario string `json:"scenario"`
	Index    int    `json:"index"`
	Attempt  int    `json:"attempt"`
	// Seed is the trial seed in its canonical 0x-prefixed form.
	Seed string `json:"seed"`
	Mode string `json:"mode"`
	// Vars are the template namespaces of the trial (run, scenario, trial,
	// vars, environment), for example vars["trial"]["uid"].
	Vars map[string]map[string]string `json:"vars,omitempty"`
}

// TrialOf builds the trial context of a trial.
func TrialOf(t *core.TrialEnv) Trial {
	out := Trial{
		Run:     string(t.Run),
		Index:   t.Index,
		Attempt: t.Attempt,
		Seed:    t.Seed.String(),
		Mode:    string(t.Mode),
	}
	if t.Scenario != nil {
		out.Scenario = t.Scenario.Metadata.Name
	}
	if len(t.Vars) > 0 {
		out.Vars = make(map[string]map[string]string, len(t.Vars))
		for ns, m := range t.Vars {
			c := make(map[string]string, len(m))
			for k, v := range m {
				c[k] = v
			}
			out.Vars[ns] = c
		}
	}
	return out
}

// CapabilityFor returns the capability a method requires, or "" for
// lifecycle methods that every plugin must implement.
func CapabilityFor(method string) string {
	switch {
	case strings.HasPrefix(method, "target/"):
		return CapTarget
	case strings.HasPrefix(method, "probe/"):
		return CapProbe
	case strings.HasPrefix(method, "step/"):
		return CapStep
	case strings.HasPrefix(method, "extractor/"):
		return CapExtractor
	}
	return ""
}

// RPCError is a JSON-RPC error object received from a plugin.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string {
	if e.Message == "" {
		return "plugin error " + itoa(e.Code)
	}
	return e.Message + " (code " + itoa(e.Code) + ")"
}

// PluginDefined reports whether code lies in the plugin-defined range.
func (e *RPCError) PluginDefined() bool { return e.Code >= -32099 && e.Code <= -32000 }

func itoa(i int) string {
	b, _ := json.Marshal(i)
	return string(b)
}
