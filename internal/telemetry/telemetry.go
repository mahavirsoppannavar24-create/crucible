// Package telemetry connects Crucible to OpenTelemetry in both directions.
//
// Outbound, Setup configures the OpenTelemetry SDK so that Crucible's own
// spans (run, scenario, trial, trial phases, session, coordinator operations)
// are exported over OTLP/HTTP when an endpoint is configured through the
// standard environment variables. Without one nothing is installed and the
// global no-op provider stays in place, so the span helpers cost next to
// nothing. The session span's ids are derived from the session seed, and the
// traceparent the agent receives is that span's context, so the agent's spans
// are its children (spans.go).
//
// Inbound, StartIngest runs an OTLP/HTTP receiver for the spans an agent
// under test exports. Spans are routed by trace id to the trial journal that
// registered the trace and recorded there as otel.span events (see ingest.go).
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/crucible-verify/crucible/internal/errs"
)

// TracerName is the instrumentation scope of Crucible's own spans.
const TracerName = "github.com/crucible-verify/crucible"

// Tracer returns Crucible's tracer from the current global provider.
func Tracer() trace.Tracer { return otel.Tracer(TracerName) }

// Standard OpenTelemetry environment variables read by Setup.
const (
	envEndpoint       = "OTEL_EXPORTER_OTLP_ENDPOINT"
	envTracesEndpoint = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	envProtocol       = "OTEL_EXPORTER_OTLP_PROTOCOL"
	envTracesProtocol = "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"
	envSDKDisabled    = "OTEL_SDK_DISABLED"
	envTracesExporter = "OTEL_TRACES_EXPORTER"
)

var errHandlerOnce sync.Once

// Setup configures the OpenTelemetry SDK. It installs an OTLP/HTTP trace
// exporter only when OTEL_EXPORTER_OTLP_ENDPOINT or
// OTEL_EXPORTER_OTLP_TRACES_ENDPOINT is set (and OTEL_SDK_DISABLED is not
// true and OTEL_TRACES_EXPORTER is not "none"); everything else about the
// exporter (headers, timeout, compression, certificates) is read by the
// exporter itself from the standard variables. The returned function flushes
// and shuts the provider down; it is safe to call more than once and is never
// nil.
//
// Only the http/protobuf protocol is supported; any other
// OTEL_EXPORTER_OTLP_PROTOCOL is a configuration error rather than a silent
// fallback.
func Setup(ctx context.Context, version string) (shutdown func(context.Context) error, err error) {
	noop := func(context.Context) error { return nil }
	// Trace context propagation is installed regardless, so that
	// traceparent headers can be produced and consumed even when spans are
	// not exported.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	errHandlerOnce.Do(func() {
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
			slog.Warn("opentelemetry", "error", err)
		}))
	})

	if strings.EqualFold(strings.TrimSpace(os.Getenv(envSDKDisabled)), "true") {
		return noop, nil
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv(envTracesExporter)), "none") {
		return noop, nil
	}
	if strings.TrimSpace(os.Getenv(envEndpoint)) == "" && strings.TrimSpace(os.Getenv(envTracesEndpoint)) == "" {
		return noop, nil
	}
	proto := firstNonEmpty(os.Getenv(envTracesProtocol), os.Getenv(envProtocol))
	if proto != "" && proto != "http/protobuf" {
		return noop, errs.Newf(errs.KindConfig, "telemetry.setup", "OTLP protocol %q is not supported", proto).
			WithHint("Crucible exports traces over http/protobuf; unset OTEL_EXPORTER_OTLP_PROTOCOL or set it to http/protobuf")
	}

	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return noop, errs.Wrap(errs.KindConfig, "telemetry.setup", err, "cannot create the OTLP trace exporter")
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(attribute.String("service.name", "crucible"), attribute.String("service.version", version)),
		resource.WithFromEnv(), // OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES win over the defaults above
		resource.WithTelemetrySDK(),
	)
	if err != nil {
		_ = exp.Shutdown(ctx)
		return noop, errs.Wrap(errs.KindConfig, "telemetry.setup", err, "invalid OpenTelemetry resource configuration")
	}
	tp := NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res))
	otel.SetTracerProvider(tp)

	var once sync.Once
	var shutErr error
	return func(ctx context.Context) error {
		once.Do(func() { shutErr = tp.Shutdown(ctx) })
		return shutErr
	}, nil
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}

// Span helpers. Each starts a child of the span in ctx (or a root) and
// returns the new context and the span; end it with End.

// StartRun starts the span of a whole run.
func StartRun(ctx context.Context, run string) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "crucible.run", trace.WithAttributes(attribute.String("crucible.run", run)))
}

// StartScenario starts the span of one scenario within a run.
func StartScenario(ctx context.Context, scenario string) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "crucible.scenario", trace.WithAttributes(attribute.String("crucible.scenario", scenario)))
}

// StartTrial starts the span of one trial attempt.
func StartTrial(ctx context.Context, scenario string, index, attempt int) (context.Context, trace.Span) {
	return Tracer().Start(ctx, "crucible.trial", trace.WithAttributes(
		attribute.String("crucible.scenario", scenario),
		attribute.Int("crucible.trial.index", index),
		attribute.Int("crucible.trial.attempt", attempt),
	))
}

// End finishes a span, recording err (when not nil) as its status.
func End(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// TraceParent renders the W3C traceparent of the span in ctx, or "" when ctx
// carries no valid span (the no-op provider produces invalid span contexts).
func TraceParent(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	return fmt.Sprintf("00-%s-%s-%s", sc.TraceID(), sc.SpanID(), flags)
}
