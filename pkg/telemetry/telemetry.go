// Package telemetry sets up OpenTelemetry for a service: traces and metrics exported over OTLP,
// and the W3C trace context that carries a saga from the HTTP request through every event.
//
// The services stay vendor neutral. Where the data goes is decided by the standard OTEL_*
// environment variables: in docker-compose.datadog.yml they point at the Datadog Agent, which
// receives OTLP. Without an endpoint nothing is exported, and the traces still exist: their ids are in
// the logs, in X-Trace-ID and in the messages, so one id follows a saga in the plain stack too.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"

	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

// InstrumentationName names the tracers and meters of the shared packages.
const InstrumentationName = "github.com/guttosm/x-wallet/pkg"

// The environment variables that turn the export on, as the OpenTelemetry specification names them.
const (
	envEndpoint       = "OTEL_EXPORTER_OTLP_ENDPOINT"
	envTracesEndpoint = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	envSDKDisabled    = "OTEL_SDK_DISABLED"
)

// serviceName is the service set up last, for the instrumentation that needs to name it.
var serviceName atomic.Value

// ServiceName returns the name the service was set up with, or an empty text before Setup.
func ServiceName() string {
	name, _ := serviceName.Load().(string)
	return name
}

// Shutdown flushes what was not exported yet and stops the exporters.
type Shutdown func(ctx context.Context) error

// Setup installs the propagator and the tracer provider, and exports when an OTLP endpoint is set.
//
//   - The W3C trace context and baggage propagator is always installed, so a trace that comes in an
//     HTTP request or a message goes on even when this service exports nothing.
//   - A tracer provider is always installed, so every request and message has a trace id. Without an
//     export its spans go nowhere, and there is no meter provider: the metrics stay off.
//   - Traces and metrics are exported over OTLP/gRPC when OTEL_EXPORTER_OTLP_ENDPOINT (or the
//     traces endpoint) is set and OTEL_SDK_DISABLED is not "true". The exporters, the sampler, the
//     export interval and the resource read the standard OTEL_* variables, such as
//     OTEL_RESOURCE_ATTRIBUTES for deployment.environment and service.version.
//   - With an export, the Go runtime metrics (memory, goroutines, GC) are reported too.
//   - Errors of the SDK, such as an agent that cannot be reached, are logged as warnings.
//   - service: the name of the service, the service.name of everything it reports.
//     OTEL_SERVICE_NAME overrides it.
//
// The returned function flushes and stops the exporters. It does nothing when nothing is exported.
func Setup(ctx context.Context, service string) (Shutdown, error) {
	serviceName.Store(service)

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	if !exportEnabled() {
		// No span processor: the spans carry their ids from one service to the next, and end there
		otel.SetTracerProvider(sdktrace.NewTracerProvider())

		return func(context.Context) error { return nil }, nil
	}

	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		slog.Warn("OpenTelemetry export failed", "error", err)
	}))

	// The attributes of the environment come last, so OTEL_SERVICE_NAME wins over the default name
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(service)),
		resource.WithTelemetrySDK(),
		resource.WithFromEnv(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to describe the service for OpenTelemetry: %w", err)
	}

	traceExporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create the OTLP trace exporter: %w", err)
	}

	metricExporter, err := otlpmetricgrpc.New(ctx)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("failed to create the OTLP metric exporter: %w", err),
			traceExporter.Shutdown(ctx),
		)
	}

	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
	)

	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
		sdkmetric.WithResource(res),
	)

	otel.SetTracerProvider(tracerProvider)
	otel.SetMeterProvider(meterProvider)

	if err := runtime.Start(runtime.WithMeterProvider(meterProvider)); err != nil {
		slog.WarnContext(ctx, "Go runtime metrics unavailable", "error", err)
	}

	slog.InfoContext(ctx, "OpenTelemetry export enabled", "endpoint", endpoint())

	return func(ctx context.Context) error {
		return errors.Join(tracerProvider.Shutdown(ctx), meterProvider.Shutdown(ctx))
	}, nil
}

// exportEnabled reports whether the environment asks for the telemetry to be exported.
func exportEnabled() bool {
	if strings.EqualFold(strings.TrimSpace(os.Getenv(envSDKDisabled)), "true") {
		return false
	}

	return endpoint() != ""
}

// endpoint returns where the traces are exported, as the environment sets it.
func endpoint() string {
	if value := strings.TrimSpace(os.Getenv(envTracesEndpoint)); value != "" {
		return value
	}

	return strings.TrimSpace(os.Getenv(envEndpoint))
}
