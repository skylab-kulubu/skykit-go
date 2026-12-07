package obs

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Config is what Setup and NewLogHandler need from the service. Everything
// else comes from OpenTelemetry's standard environment variables.
type Config struct {
	// ServiceName is the service's name (core-backend) when
	// OTEL_SERVICE_NAME is not set: the resource's service.name and the
	// logs' service.
	ServiceName string
	// ServiceVersion is the resource's service.version; empty sets none.
	ServiceVersion string
	// Logger receives the SDK's own errors (an export that failed), at
	// warn; nil is slog.Default().
	Logger *slog.Logger
}

// serviceName is OTEL_SERVICE_NAME, else ServiceName.
func (c Config) serviceName() string {
	if name := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME")); name != "" {
		return name
	}
	return c.ServiceName
}

// Setup installs the process's global TracerProvider and propagator (the
// contract's §2.3) and returns the function that flushes and stops them at
// shutdown.
//
// The propagator is W3C Trace Context alone (traceparent, tracestate): no
// baggage, which could carry personal data from a caller. The resource is
// ServiceName and ServiceVersion, then OTEL_SERVICE_NAME and
// OTEL_RESOURCE_ATTRIBUTES (deployment.environment.name=production) over
// them. The sampler is the SDK's, from OTEL_TRACES_SAMPLER (the default,
// and the contract's, parentbased_always_on).
//
// Spans are exported over OTLP/HTTP only when the environment names an
// endpoint, OTEL_EXPORTER_OTLP_ENDPOINT or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT
// (one of only spaces is none), and OTEL_TRACES_EXPORTER is unset or otlp:
// otlp without an endpoint exports nothing rather than to the exporter's
// default, localhost:4318. The
// exporter reads its other OTEL_EXPORTER_OTLP_* variables itself (headers,
// timeout, CA and client certificate for mTLS). Otherwise there is no
// exporter and nothing ever connects anywhere: spans are still made, so
// their ids reach the log lines and traceparent goes on to the next
// service, and the service behaves as before. OTEL_TRACES_EXPORTER=none
// turns the exporter off whatever else is set; OTEL_SDK_DISABLED=true
// installs no TracerProvider (spans then only pass a caller's trace
// through).
//
// An exporter other than otlp or none, an OTLP protocol other than
// http/protobuf, and a resource attribute it cannot read are errors, with
// nothing installed.
func Setup(ctx context.Context, cfg Config) (shutdown func(context.Context) error, err error) {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true") {
		otel.SetTextMapPropagator(traceContext)
		return func(context.Context) error { return nil }, nil
	}
	provider, _, err := newProvider(ctx, cfg)
	if err != nil {
		return nil, err
	}
	logger := cfg.Logger
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		l := logger
		if l == nil {
			l = slog.Default()
		}
		l.Warn("opentelemetry error", "error", err.Error())
	}))
	otel.SetTextMapPropagator(traceContext)
	otel.SetTracerProvider(provider)
	return provider.Shutdown, nil
}

// newProvider is the TracerProvider Setup installs, and whether it exports.
func newProvider(ctx context.Context, cfg Config) (*sdktrace.TracerProvider, bool, error) {
	export, err := exporting()
	if err != nil {
		return nil, false, err
	}
	res, err := newResource(ctx, cfg)
	if err != nil {
		return nil, false, err
	}
	options := []sdktrace.TracerProviderOption{sdktrace.WithResource(res)}
	if export {
		// New only builds the client: nothing connects until the first
		// batch goes.
		exporter, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, false, fmt.Errorf("obs: OTLP exporter: %w", err)
		}
		options = append(options, sdktrace.WithBatcher(exporter))
	}
	return sdktrace.NewTracerProvider(options...), export, nil
}

// exporting reports whether the environment asks for the OTLP exporter.
func exporting() (bool, error) {
	exporters := strings.TrimSpace(os.Getenv("OTEL_TRACES_EXPORTER"))
	// The OTLP exporter's own default is localhost:4318: without an
	// endpoint, otlp asked for or not, nothing is exported.
	endpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")) != ""
	export := false
	if exporters == "" {
		export = endpoint
	} else {
		for name := range strings.SplitSeq(exporters, ",") {
			switch strings.TrimSpace(name) {
			case "none":
				return false, nil
			case "otlp":
				export = true
			default:
				return false, fmt.Errorf("obs: OTEL_TRACES_EXPORTER %q is not supported (otlp or none)", strings.TrimSpace(name))
			}
		}
	}
	if !export || !endpoint {
		return false, nil
	}
	for _, name := range []string{"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "OTEL_EXPORTER_OTLP_PROTOCOL"} {
		if protocol := strings.TrimSpace(os.Getenv(name)); protocol != "" {
			if protocol != "http/protobuf" {
				return false, fmt.Errorf("obs: %s %q is not supported (http/protobuf)", name, protocol)
			}
			break
		}
	}
	return true, nil
}

// newResource is ServiceName and ServiceVersion with the environment's
// attributes over them, and the SDK's own.
func newResource(ctx context.Context, cfg Config) (*resource.Resource, error) {
	var attrs []attribute.KeyValue
	if cfg.ServiceName != "" {
		attrs = append(attrs, attribute.String("service.name", cfg.ServiceName))
	}
	if cfg.ServiceVersion != "" {
		attrs = append(attrs, attribute.String("service.version", cfg.ServiceVersion))
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(attrs...),
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
	)
	if err != nil {
		return nil, fmt.Errorf("obs: resource: %w", err)
	}
	return res, nil
}
