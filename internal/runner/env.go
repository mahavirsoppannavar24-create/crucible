package runner

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// Protocol variables handed to subprocess targets (protocol version 1). The
// subprocess adapter reads CRUCIBLE_CLAIMS_FILE and CRUCIBLE_OUTPUT_FILE;
// the runner only allocates them.
const (
	EnvProtocol           = "CRUCIBLE_PROTOCOL"
	EnvRunID              = "CRUCIBLE_RUN_ID"
	EnvScenario           = "CRUCIBLE_SCENARIO"
	EnvTrial              = "CRUCIBLE_TRIAL"
	EnvSession            = "CRUCIBLE_SESSION"
	EnvSessionName        = "CRUCIBLE_SESSION_NAME"
	EnvSessionReplica     = "CRUCIBLE_SESSION_REPLICA"
	EnvSeed               = "CRUCIBLE_SEED"
	EnvNow                = "CRUCIBLE_NOW"
	EnvDeadline           = "CRUCIBLE_DEADLINE"
	EnvUpstreams          = "CRUCIBLE_UPSTREAMS"
	EnvClaimsFile         = "CRUCIBLE_CLAIMS_FILE"
	EnvOutputFile         = "CRUCIBLE_OUTPUT_FILE"
	EnvTraceParent        = "TRACEPARENT"
	EnvOTLPEndpoint       = "OTEL_EXPORTER_OTLP_ENDPOINT"
	EnvOTLPProtocol       = "OTEL_EXPORTER_OTLP_PROTOCOL"
	EnvOTLPTracesProtocol = "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"
	EnvOTelMetrics        = "OTEL_METRICS_EXPORTER"
	EnvOTelLogs           = "OTEL_LOGS_EXPORTER"
	// OTLPProtocol is the only transport the ingest receiver serves:
	// OTLP/HTTP (it accepts protobuf and JSON bodies; protobuf is what
	// every SDK's HTTP exporter sends by default).
	OTLPProtocol = "http/protobuf"
	// ProtocolVersion is the session protocol version.
	ProtocolVersion = "1"
)

// trialVars builds the template namespaces of a trial (without vars, which
// ResolveScenarioVars adds, and without session).
func trialVars(rr *runRes, sc *spec.Scenario, index int, trialSeed seed.Seed) tmpl.Vars {
	v := tmpl.Vars{}
	v.Set("run", "id", string(rr.agentRun))
	v.Set("run", "seed", rr.agentSeed.String())
	v.Set("run", "label", rr.agentLabel)
	v.Set("scenario", "name", sc.Metadata.Name)
	v.Set("trial", "index", strconv.Itoa(index))
	v.Set("trial", "key", ids.TrialKey{Run: rr.agentRun, Scenario: sc.Metadata.Name, Index: index}.String())
	v.Set("trial", "seed", trialSeed.String())
	v.Set("trial", "uid", seed.UID(trialSeed))
	env := map[string]string{}
	for k, x := range rr.env.Spec.Vars {
		env[k] = x
	}
	v["environment"] = env
	return v
}

// sessionVars adds the session namespace to a copy of the trial vars.
func sessionVars(trial tmpl.Vars, key, name string, replica int) tmpl.Vars {
	v := trial.Clone()
	v.Set("session", "key", key)
	v.Set("session", "name", name)
	v.Set("session", "replica", strconv.Itoa(replica))
	return v
}

// traceParent derives a W3C trace context (traceparent version 00) for a
// session from its seed, so the trace id is stable across replays and can
// route the agent's spans to the trial journal. Trace id and parent id must
// not be all zeros; flags 01 marks the trace sampled. The derivation labels
// are pinned by a golden test.
func traceParent(sessionSeed seed.Seed) (header, traceID string) {
	hi := uint64(seed.Derive(sessionSeed, "traceparent", "trace-id", "hi"))
	lo := uint64(seed.Derive(sessionSeed, "traceparent", "trace-id", "lo"))
	if hi == 0 && lo == 0 {
		lo = 1
	}
	span := uint64(seed.Derive(sessionSeed, "traceparent", "parent-id"))
	if span == 0 {
		span = 1
	}
	traceID = fmt.Sprintf("%016x%016x", hi, lo)
	return fmt.Sprintf("00-%s-%016x-01", traceID, span), traceID
}

// sessionEnvSpec is the input of sessionEnv.
type sessionEnvSpec struct {
	env         *spec.Environment
	upstreams   []string          // scenario upstream names, declaration order
	baseURLs    map[string]string // upstream -> proxy base URL for the session
	run         ids.RunID
	scenario    string
	index       int
	key, name   string
	replica     int
	seed        seed.Seed
	now         time.Time
	deadline    time.Time
	claimsFile  string
	outputFile  string
	traceParent string
	otlp        string
}

// sessionEnv builds the variables injected into a session: one per
// upstream inject.env name (the session's proxy base URL) plus the
// CRUCIBLE_* protocol variables.
func sessionEnv(s sessionEnvSpec) (map[string]string, error) {
	out := map[string]string{}
	for _, name := range s.upstreams {
		up, ok := s.env.Upstream(name)
		if !ok {
			continue
		}
		for _, v := range up.Inject.Env {
			out[v] = s.baseURLs[name]
		}
	}
	ups, err := json.Marshal(s.baseURLs)
	if err != nil {
		return nil, err
	}
	out[EnvProtocol] = ProtocolVersion
	out[EnvRunID] = string(s.run)
	out[EnvScenario] = s.scenario
	out[EnvTrial] = strconv.Itoa(s.index)
	out[EnvSession] = s.key
	out[EnvSessionName] = s.name
	out[EnvSessionReplica] = strconv.Itoa(s.replica)
	out[EnvSeed] = s.seed.String()
	out[EnvNow] = s.now.UTC().Format(time.RFC3339)
	out[EnvDeadline] = s.deadline.UTC().Format(time.RFC3339)
	out[EnvUpstreams] = string(ups)
	out[EnvClaimsFile] = s.claimsFile
	out[EnvOutputFile] = s.outputFile
	out[EnvTraceParent] = s.traceParent
	if s.otlp != "" {
		out[EnvOTLPEndpoint] = s.otlp
		// The receiver speaks OTLP/HTTP only (no gRPC, no h2c), but the
		// protocol default differs between SDKs: opentelemetry-distro for
		// Python (opentelemetry-instrument) defaults to grpc, whose
		// HTTP/2 stream the receiver cannot answer, so the agent's spans
		// would be lost with nothing but exporter errors on its stderr.
		// The traces-specific variable is set as well because SDKs prefer
		// it over the generic one, so a value configured for the agent
		// (target env, inherited variables) cannot select gRPC either.
		out[EnvOTLPProtocol] = OTLPProtocol
		out[EnvOTLPTracesProtocol] = OTLPProtocol
		// The ingest receiver serves traces only; most SDKs also export
		// metrics and logs by default and would retry 404s against it.
		out[EnvOTelMetrics] = "none"
		out[EnvOTelLogs] = "none"
	}
	return out, nil
}
