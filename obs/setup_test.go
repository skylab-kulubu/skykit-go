package obs

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// otelVariables are cleared for every Setup test, so the developer's or the
// runner's environment does not decide the outcome.
var otelVariables = []string{
	"OTEL_SDK_DISABLED", "OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES", "OTEL_TRACES_EXPORTER",
	"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
	"OTEL_EXPORTER_OTLP_PROTOCOL", "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "OTEL_TRACES_SAMPLER",
}

func cleanEnv(t *testing.T, set map[string]string) {
	t.Helper()
	for _, name := range otelVariables {
		t.Setenv(name, set[name])
	}
}

// collector is an OTLP/HTTP endpoint that counts what reaches it: every
// connection and every export request.
type collector struct {
	url         string
	connections atomic.Int64
	exports     atomic.Int64
}

func newCollector(t *testing.T) *collector {
	t.Helper()
	c := &collector{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/traces" {
			c.exports.Add(1)
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			c.connections.Add(1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	c.url = server.URL
	return c
}

// makeSpan starts and ends one span on the global provider and returns its
// ids.
func makeSpan(t *testing.T) (traceID, spanID string) {
	t.Helper()
	_, span := otel.Tracer("test").Start(context.Background(), "work")
	span.End()
	sc := span.SpanContext()
	if !sc.IsValid() || !sc.IsSampled() {
		t.Fatalf("the span has no valid, sampled context: %+v", sc)
	}
	return sc.TraceID().String(), sc.SpanID().String()
}

// Without an endpoint there is no exporter: spans and their ids are made,
// and nothing connects anywhere, the OTLP default (localhost:4318)
// included.
func TestSetupWithoutAnEndpointExportsNothing(t *testing.T) {
	cleanEnv(t, nil)
	restoreGlobals(t)
	if _, export, err := newProvider(context.Background(), Config{}); err != nil || export {
		t.Fatalf("export = %v, err = %v; want no exporter", export, err)
	}

	// The default endpoint, watched where the port is free: nothing may
	// arrive there. (Where something else holds the port the check above
	// stands alone.)
	var defaultConnections atomic.Int64
	if listener, err := net.Listen("tcp", "127.0.0.1:4318"); err == nil {
		go func() {
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defaultConnections.Add(1)
				_ = conn.Close()
			}
		}()
		t.Cleanup(func() { _ = listener.Close() })
	}

	shutdown, err := Setup(context.Background(), Config{ServiceName: "skykit-test"})
	if err != nil {
		t.Fatal(err)
	}
	makeSpan(t)
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if n := defaultConnections.Load(); n != 0 {
		t.Fatalf("%d connections to the default OTLP endpoint", n)
	}
}

// OTEL_TRACES_EXPORTER=none wins over an endpoint: the collector it names
// sees no connection.
func TestSetupExporterNone(t *testing.T) {
	c := newCollector(t)
	cleanEnv(t, map[string]string{"OTEL_TRACES_EXPORTER": "none", "OTEL_EXPORTER_OTLP_ENDPOINT": c.url})
	restoreGlobals(t)
	shutdown, err := Setup(context.Background(), Config{ServiceName: "skykit-test"})
	if err != nil {
		t.Fatal(err)
	}
	makeSpan(t)
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := c.connections.Load(); n != 0 {
		t.Fatalf("%d connections with the exporter off", n)
	}
}

// With an endpoint the spans go over OTLP/HTTP to it, at the latest when
// shutdown flushes them.
func TestSetupExportsToTheEndpoint(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"endpoint":               {"OTEL_EXPORTER_OTLP_ENDPOINT": ""},
		"traces endpoint":        {"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "/v1/traces"},
		"exporter otlp":          {"OTEL_TRACES_EXPORTER": "otlp", "OTEL_EXPORTER_OTLP_ENDPOINT": ""},
		"protocol http/protobuf": {"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf", "OTEL_EXPORTER_OTLP_ENDPOINT": ""},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCollector(t)
			set := map[string]string{}
			for k, v := range env {
				if strings.HasSuffix(k, "ENDPOINT") {
					v = c.url + v
				}
				set[k] = v
			}
			cleanEnv(t, set)
			restoreGlobals(t)
			shutdown, err := Setup(context.Background(), Config{ServiceName: "skykit-test"})
			if err != nil {
				t.Fatal(err)
			}
			makeSpan(t)
			if err := shutdown(context.Background()); err != nil {
				t.Fatal(err)
			}
			if n := c.exports.Load(); n < 1 {
				t.Fatalf("exports = %d", n)
			}
		})
	}
}

func TestSetupRefusesWhatItCannotDo(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"zipkin":   {"OTEL_TRACES_EXPORTER": "zipkin"},
		"console":  {"OTEL_TRACES_EXPORTER": "otlp,console"},
		"grpc":     {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4317", "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"},
		"json":     {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318", "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/json"},
		"resource": {"OTEL_RESOURCE_ATTRIBUTES": "deployment.environment.name"},
	} {
		t.Run(name, func(t *testing.T) {
			cleanEnv(t, env)
			restoreGlobals(t)
			before := otel.GetTracerProvider()
			if _, err := Setup(context.Background(), Config{}); err == nil {
				t.Fatal("no error")
			}
			if otel.GetTracerProvider() != before {
				t.Fatal("a provider was installed despite the error")
			}
		})
	}
	// A protocol is only read when there is an exporter.
	cleanEnv(t, map[string]string{"OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"})
	restoreGlobals(t)
	if _, err := Setup(context.Background(), Config{}); err != nil {
		t.Fatalf("protocol without an exporter: %v", err)
	}
}

// The resource is the service's name and version, the environment's over
// them; the propagator is Trace Context alone.
func TestSetupResourceAndPropagator(t *testing.T) {
	cleanEnv(t, map[string]string{
		"OTEL_SERVICE_NAME":        "core-backend",
		"OTEL_RESOURCE_ATTRIBUTES": "deployment.environment.name=production,service.namespace=skylab",
	})
	provider, _, err := newProvider(context.Background(), Config{ServiceName: "fallback", ServiceVersion: "1.2.3"})
	if err != nil {
		t.Fatal(err)
	}
	recorder := &resourceRecorder{}
	provider.RegisterSpanProcessor(recorder)
	_, span := provider.Tracer("test").Start(context.Background(), "x")
	span.End()
	got := map[string]string{}
	for _, kv := range recorder.resource {
		got[string(kv.Key)] = kv.Value.String()
	}
	for key, want := range map[string]string{
		"service.name": "core-backend", "service.version": "1.2.3",
		"deployment.environment.name": "production", "service.namespace": "skylab",
		"telemetry.sdk.language": "go",
	} {
		if got[key] != want {
			t.Errorf("%s = %q, want %q (all: %v)", key, got[key], want, got)
		}
	}

	cleanEnv(t, nil)
	provider, _, err = newProvider(context.Background(), Config{ServiceName: "fallback"})
	if err != nil {
		t.Fatal(err)
	}
	recorder = &resourceRecorder{}
	provider.RegisterSpanProcessor(recorder)
	_, span = provider.Tracer("test").Start(context.Background(), "x")
	span.End()
	if !slices.Contains(recorder.resource, attribute.String("service.name", "fallback")) {
		t.Fatalf("service.name without OTEL_SERVICE_NAME: %v", recorder.resource)
	}

	restoreGlobals(t)
	if _, err := Setup(context.Background(), Config{}); err != nil {
		t.Fatal(err)
	}
	fields := otel.GetTextMapPropagator().Fields()
	slices.Sort(fields)
	if !slices.Equal(fields, []string{"traceparent", "tracestate"}) {
		t.Fatalf("propagator fields = %v, want traceparent and tracestate alone", fields)
	}
}

// OTEL_SDK_DISABLED installs no provider: a caller's trace still passes.
func TestSetupDisabled(t *testing.T) {
	cleanEnv(t, map[string]string{"OTEL_SDK_DISABLED": "true", "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318"})
	restoreGlobals(t)
	before := otel.GetTracerProvider()
	shutdown, err := Setup(context.Background(), Config{})
	if err != nil || shutdown(context.Background()) != nil {
		t.Fatal(err)
	}
	if otel.GetTracerProvider() != before {
		t.Fatal("a provider was installed")
	}
}

// resourceRecorder keeps the resource of the spans that end.
type resourceRecorder struct{ resource []attribute.KeyValue }

func (r *resourceRecorder) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (r *resourceRecorder) OnEnd(s sdktrace.ReadOnlySpan)                   { r.resource = s.Resource().Attributes() }
func (r *resourceRecorder) Shutdown(context.Context) error                  { return nil }
func (r *resourceRecorder) ForceFlush(context.Context) error                { return nil }

// OTEL_TRACES_EXPORTER=otlp without an endpoint exports nothing (the OTLP
// default, localhost:4318, is never dialled); an endpoint of only spaces is
// no endpoint.
func TestSetupOTLPNeedsAnEndpoint(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"otlp, no endpoint":         {"OTEL_TRACES_EXPORTER": "otlp"},
		"otlp, blank endpoint":      {"OTEL_TRACES_EXPORTER": "otlp", "OTEL_EXPORTER_OTLP_ENDPOINT": "  "},
		"no exporter, blank traces": {"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": " \t"},
	} {
		t.Run(name, func(t *testing.T) {
			cleanEnv(t, env)
			if _, export, err := newProvider(context.Background(), Config{}); err != nil || export {
				t.Fatalf("export = %v, err = %v; want no exporter", export, err)
			}
		})
	}
	c := newCollector(t)
	cleanEnv(t, map[string]string{"OTEL_TRACES_EXPORTER": "otlp", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": c.url + "/v1/traces"})
	if _, export, err := newProvider(context.Background(), Config{}); err != nil || !export {
		t.Fatalf("export = %v, err = %v; want the exporter", export, err)
	}
}
