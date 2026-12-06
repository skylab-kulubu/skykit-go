package obs

import (
	"context"
	"regexp"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// RequestIDHeader is the request id's header, on the request and on the
// response.
const RequestIDHeader = "X-Request-Id"

// requestIDFormat is a request id the service accepts from a caller (the
// contract's §2.2): anything else could put a line break or markup in a log
// line, so it gives way to a new one.
var requestIDFormat = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// ValidRequestID reports whether id may be taken from a caller as the
// request's id: 1 to 128 of A-Z, a-z, 0-9, '.', '_' and '-'.
func ValidRequestID(id string) bool { return requestIDFormat.MatchString(id) }

// NewRequestID is a request id for a request that came without a valid one:
// a random UUID.
func NewRequestID() string { return uuid.NewString() }

type requestIDKey struct{}

// spanKey holds the request's span in a Fiber context's locals: fiber.Ctx is
// a context.Context whose Value reads the locals, and OpenTelemetry's own
// key cannot be set there, so a handler that passes c rather than
// c.Context() still has its ids found.
type spanKey struct{}

// WithRequestID returns ctx carrying id as the request id; an id that is not
// valid (ValidRequestID) leaves ctx as it is.
func WithRequestID(ctx context.Context, id string) context.Context {
	if !ValidRequestID(id) {
		return ctx
	}
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestID is the request id ctx carries, empty without one.
func RequestID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// IDs are the ids a log line carries to tie it to its request and its trace
// (the contract's §2.1): empty when the context has none.
type IDs struct {
	// RequestID is the X-Request-Id.
	RequestID string
	// TraceID is the W3C trace id, 32 lower-case hex digits.
	TraceID string
	// SpanID is the current span's id, 16 lower-case hex digits.
	SpanID string
}

// IDsFrom reads the request id and the current span's trace and span ids
// from ctx: for a logger of the service's own (a zerolog hook) to write as
// request_id, trace_id and span_id. A fiber.Ctx passed as ctx works too.
func IDsFrom(ctx context.Context) IDs {
	var ids IDs
	if ctx == nil {
		return ids
	}
	ids.RequestID = RequestID(ctx)
	if sc := spanContext(ctx); sc.IsValid() {
		ids.TraceID = sc.TraceID().String()
		ids.SpanID = sc.SpanID().String()
	}
	return ids
}

// spanContext is the current span's context: OpenTelemetry's, or the one a
// Fiber context's locals hold.
func spanContext(ctx context.Context) trace.SpanContext {
	return currentSpan(ctx).SpanContext()
}

// currentSpan is ctx's span: OpenTelemetry's, or the one a Fiber context's
// locals hold; a span that records nothing when there is none.
func currentSpan(ctx context.Context) trace.Span {
	if span := trace.SpanFromContext(ctx); span.SpanContext().IsValid() {
		return span
	}
	if span, ok := ctx.Value(spanKey{}).(trace.Span); ok {
		return span
	}
	return trace.SpanFromContext(ctx)
}

// withCurrentSpan returns ctx with its span where OpenTelemetry looks for it,
// for a ctx that is a Fiber context.
func withCurrentSpan(ctx context.Context) context.Context {
	if trace.SpanFromContext(ctx).SpanContext().IsValid() {
		return ctx
	}
	if span, ok := ctx.Value(spanKey{}).(trace.Span); ok {
		return trace.ContextWithSpan(ctx, span)
	}
	return ctx
}

// traceContext is the only propagator (the contract's §2.3): W3C
// traceparent and tracestate, no baggage. The middleware, the transport and
// the events package use it directly, so they carry traceparent even in a
// process that never called Setup.
var traceContext = propagation.TraceContext{}

// TraceParent is ctx's span as a W3C traceparent header value, empty when
// ctx has no valid span: for a message or a record (an outbox row) to carry
// the trace further.
func TraceParent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	traceContext.Inject(withCurrentSpan(ctx), carrier)
	return carrier.Get("traceparent")
}

// ContextWithTraceParent returns ctx with traceparent as its remote parent
// span, for work that continues a trace a message or a record carried; an
// invalid value leaves ctx as it is.
func ContextWithTraceParent(ctx context.Context, traceparent string) context.Context {
	return traceContext.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
}
