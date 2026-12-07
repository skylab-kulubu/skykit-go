// Package obs is the observability every SKY LAB Go service has alike (the
// internal observability design of 2026-12-07, §2): JSON log lines that
// carry the request's and the trace's ids, the X-Request-Id rule, W3C
// Trace Context on HTTP (and, through the events package, on RabbitMQ),
// OpenTelemetry tracing configured from the standard OTEL_* environment
// variables, and the HTTP RED metrics and the Go runtime's and the
// process's families on the service's Prometheus route.
//
// A service wires it at start:
//
//	shutdown, err := obs.Setup(ctx, obs.Config{ServiceName: "core-backend"})
//	slog.SetDefault(slog.New(obs.NewLogHandler(os.Stdout, obs.LogOptions{Service: "core-backend"})))
//	httpObs := obs.NewHTTP(obs.HTTPOptions{})
//	app.Use(httpObs.Middleware()) // first, before recover
//	client := &http.Client{Transport: obs.Transport(nil)}
//	// metrics route: httpObs.Prometheus() + obs.RuntimePrometheus() + ...
//	// at shutdown: shutdown(ctx)
//
// Without OTEL_EXPORTER_OTLP_ENDPOINT (or OTEL_TRACES_EXPORTER=otlp) no span
// leaves the process and nothing connects anywhere; the ids still reach the
// log lines and traceparent the next service.
//
// A request a middleware mounted with app.Use at the root answers itself (a
// global auth gate's 401, a CORS preflight) is UnmatchedRoute: mount an auth
// gate on the group it guards, whose prefix then labels what it refuses.
//
// The access line goes to HTTPOptions.Logger, else slog.Default(): a
// service that logs with zerolog and sets neither gets Go's default text
// line, not JSON.
//
// A service that logs with zerolog uses the module
// github.com/skylab-kulubu/skykit-go/obs/zerologobs (the same members, from
// the same IDsFrom); this module does not depend on zerolog.
package obs
