package obs

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gofiber/fiber/v3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// tracerName is the instrumentation scope of the middleware's and the
// transport's spans.
const tracerName = "github.com/skylab-kulubu/skykit-go/obs"

// UnmatchedRoute is the route of a request no route matched (a 404, a 405):
// its path is not a label, so a scan of random paths adds no series.
const UnmatchedRoute = "unmatched"

// DefaultSkip are the paths the middleware neither logs, traces nor
// measures (the contract's §2.1): the health checks and the metrics route,
// asked every few seconds by machines (core's container check is
// /v1/ready?gate=skip, SkyNotify's /ready?gate=skip; the query is not part
// of the path).
var DefaultSkip = []string{
	"/health", "/ready", "/healthz", "/readyz", "/livez", "/metrics",
	"/v1/health", "/v1/ready", "/v1/metrics",
}

// HTTPOptions are NewHTTP's settings.
type HTTPOptions struct {
	// Skip are the paths that are not logged, traced or measured; they
	// still get their X-Request-Id. A path matches whatever its case and a
	// trailing slash (/Healthz/ is /healthz), as Fiber's default routing
	// does. nil is DefaultSkip; an empty, non-nil list skips nothing.
	Skip []string
	// Logger writes the access lines; nil is slog.Default() at the time of
	// the request.
	Logger *slog.Logger
}

// HTTP is a Fiber v3 service's HTTP observability: its middleware and the
// metrics the middleware keeps.
type HTTP struct {
	skip     map[string]bool
	logger   *slog.Logger
	duration *histogram
	active   atomic.Int64
}

// NewHTTP builds a service's HTTP observability. One per Fiber app; its
// Prometheus goes on the service's metrics route.
func NewHTTP(opts HTTPOptions) *HTTP {
	skip := opts.Skip
	if skip == nil {
		skip = DefaultSkip
	}
	h := &HTTP{skip: map[string]bool{}, logger: opts.Logger, duration: newHistogram()}
	for _, path := range skip {
		h.skip[skipKey(path)] = true
	}
	return h
}

// skipKey is a path as Skip compares it: lower case, without a trailing
// slash (the root stays "/").
func skipKey(path string) string {
	if len(path) > 1 {
		path = strings.TrimRight(path, "/")
		if path == "" {
			path = "/"
		}
	}
	return strings.ToLower(path)
}

// Middleware is the first handler of a Fiber v3 app (app.Use before every
// other middleware and route, recover included, so it sees a recovered
// panic's 500):
//
//   - X-Request-Id: the caller's when it is valid (ValidRequestID), else a
//     new one; set on the response and carried in the request's context
//     (RequestID, IDsFrom; Transport puts it on outgoing requests).
//   - The caller's traceparent is the parent of the request's server span,
//     named "METHOD /route/:template" (only the method for a request no
//     route matched). The span is in c.Context() (and in c itself).
//   - When the request is done, one access line at info (error for a 5xx):
//     method, route (the template, never the path or the query), status,
//     duration_ms, request_id, trace_id. And
//     http_server_request_duration_seconds{method,route,status_code},
//     http_server_active_requests.
//
// The route is the template the request matched, or that would have
// served it when a middleware answered first (an auth gate's 401, mounted on
// the app or on a group: Fiber's Endpoint, read before the chain runs). A
// request no route would serve is labelled by the prefix of the deepest Use
// it reached (a handler on app.Use("/t/o", ...), a group's gate: /t/o, /v1),
// UnmatchedRoute when that is the root (a 404, a preflight the root answers
// for a path without an OPTIONS route). An error a handler returns goes to the app's error handler
// here, so the status logged and measured is the one the caller gets;
// Middleware itself then returns nil.
func (h *HTTP) Middleware() fiber.Handler {
	return func(c fiber.Ctx) error {
		// A copy: Fiber's header strings are valid only during the
		// request, and the id lives on in the context.
		id := strings.Clone(c.Get(RequestIDHeader))
		if !ValidRequestID(id) {
			id = NewRequestID()
			c.Request().Header.Set(RequestIDHeader, id)
		}
		c.Set(RequestIDHeader, id)
		c.Locals(requestIDKey{}, id)
		ctx := context.WithValue(c.Context(), requestIDKey{}, id)
		if h.skip[skipKey(c.Path())] {
			c.SetContext(ctx)
			return c.Next()
		}

		start := time.Now()
		h.active.Add(1)
		defer h.active.Add(-1)

		method := methodLabel(c.Method())
		// The route that will serve the request, read before any middleware
		// after this one can answer for it.
		endpoint := c.Endpoint()
		ctx = traceContext.Extract(ctx, headerCarrier{c})
		ctx, span := otel.Tracer(tracerName).Start(ctx, method,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", method),
				attribute.String("url.scheme", c.Scheme()),
			))
		defer span.End()
		c.SetContext(ctx)
		c.Locals(spanKey{}, span)

		if err := c.Next(); err != nil {
			if handled := c.App().ErrorHandler(c, err); handled != nil {
				_ = c.SendStatus(fiber.StatusInternalServerError)
			}
		}

		elapsed := time.Since(start)
		status := c.Response().StatusCode()
		route := routeLabel(c, endpoint)
		if route != UnmatchedRoute {
			span.SetName(method + " " + route)
			span.SetAttributes(attribute.String("http.route", route))
		}
		span.SetAttributes(attribute.Int("http.response.status_code", status))
		if status >= 500 {
			span.SetStatus(codes.Error, "")
			span.SetAttributes(attribute.String("error.type", strconv.Itoa(status)))
		}
		h.duration.observe(method, route, strconv.Itoa(status), elapsed.Seconds())

		level := slog.LevelInfo
		if status >= 500 {
			level = slog.LevelError
		}
		logger := h.logger
		if logger == nil {
			logger = slog.Default()
		}
		attrs := []slog.Attr{
			slog.String("method", method),
			slog.String("route", route),
			slog.Int("status", status),
			slog.Float64("duration_ms", float64(elapsed.Microseconds())/1000),
			slog.String(RequestIDKey, id),
		}
		if sc := span.SpanContext(); sc.IsValid() {
			attrs = append(attrs, slog.String(TraceIDKey, sc.TraceID().String()))
		}
		logger.LogAttrs(ctx, level, "http request", attrs...)
		return nil
	}
}

// routeLabel is the request's route: the template of the route it matched;
// else of the route that would have served it (endpoint, Fiber's look-ahead
// taken before the chain ran: a middleware answered first); else the prefix
// of the deepest Use middleware it reached, when that is not the root; else
// UnmatchedRoute. All are registered paths, never the request's own, so the
// labels are as many as the app's routes.
func routeLabel(c fiber.Ctx, endpoint *fiber.Route) string {
	if c.Matched() {
		return c.Route().Path
	}
	if endpoint != nil {
		return endpoint.Path
	}
	// Without a match the route Fiber reached last is a Use (IsMiddleware
	// is false when it reached none; Route would then be the path).
	if c.IsMiddleware() {
		if path := c.Route().Path; path != "" && path != "/" {
			return path
		}
	}
	return UnmatchedRoute
}

// methods are the request methods a label names; any other is _OTHER
// (OpenTelemetry's semantic conventions), so a caller cannot add series
// with methods of its own.
var methods = map[string]string{
	fiber.MethodGet: fiber.MethodGet, fiber.MethodHead: fiber.MethodHead, fiber.MethodPost: fiber.MethodPost,
	fiber.MethodPut: fiber.MethodPut, fiber.MethodPatch: fiber.MethodPatch, fiber.MethodDelete: fiber.MethodDelete,
	fiber.MethodConnect: fiber.MethodConnect, fiber.MethodOptions: fiber.MethodOptions, fiber.MethodTrace: fiber.MethodTrace,
}

// methodLabel is the method's own constant (never the request's bytes) or
// _OTHER.
func methodLabel(method string) string {
	if label, ok := methods[method]; ok {
		return label
	}
	return "_OTHER"
}

// headerCarrier reads a Fiber request's traceparent for the propagator, as
// a copy: Fiber's header strings point into buffers the connection's next
// request reuses, and the span outlives the request. A caller's tracestate
// is not read (Transport sends none on either): the propagator sees none.
type headerCarrier struct{ c fiber.Ctx }

func (h headerCarrier) Get(key string) string {
	if !strings.EqualFold(key, "traceparent") {
		return ""
	}
	return strings.Clone(h.c.Get("traceparent"))
}
func (h headerCarrier) Set(string, string) {}
func (h headerCarrier) Keys() []string     { return []string{"traceparent"} }
