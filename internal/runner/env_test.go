package runner

import (
	"strings"
	"testing"
	"time"
)

// The ingest receiver speaks OTLP/HTTP only. Sessions must be told so,
// because some SDKs (opentelemetry-distro for Python) default to gRPC; and
// without ingest no OpenTelemetry variable may be set at all, so the
// agent's own exporter configuration is left alone.
func TestSessionEnvOTLPVariables(t *testing.T) {
	h := newHarness(t)
	base := sessionEnvSpec{env: h.env, upstreams: []string{"calendar"}, baseURLs: map[string]string{"calendar": "http://127.0.0.1:1"},
		key: "booker#0", name: "booker", now: time.Unix(0, 0), deadline: time.Unix(60, 0)}

	without, err := sessionEnv(base)
	if err != nil {
		t.Fatal(err)
	}
	for k := range without {
		if strings.HasPrefix(k, "OTEL_") {
			t.Fatalf("%s set without ingest", k)
		}
	}

	base.otlp = "http://127.0.0.1:4318"
	with, err := sessionEnv(base)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		EnvOTLPEndpoint: "http://127.0.0.1:4318", EnvOTLPProtocol: "http/protobuf", EnvOTLPTracesProtocol: "http/protobuf",
		EnvOTelMetrics: "none", EnvOTelLogs: "none",
	}
	for k, v := range want {
		if with[k] != v {
			t.Fatalf("%s = %q, want %q", k, with[k], v)
		}
	}
}
