package events

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Trace Context on RabbitMQ (the observability design of 2026-12-07, §2.3):
// a publisher puts the span of its context into the message as the
// CloudEvents traceparent extension when the message carries none, and the
// consumer handles each event in a consumer span whose parent is the
// event's traceparent, the span in the handler's context. Both use W3C
// Trace Context directly, not the global propagator, so the chain holds in
// a process that never set OpenTelemetry up; the spans themselves are
// recorded and exported only when it did (obs.Setup).

// tracerName is the instrumentation scope of the consumer's spans.
const tracerName = "github.com/skylab-kulubu/skykit-go/events"

var traceContext = propagation.TraceContext{}

// traceParentOf is ctx's span as a traceparent value, empty when ctx has no
// valid span.
func traceParentOf(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	traceContext.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// WithTraceParent is a structured-mode CloudEvent's body with ctx's span as
// its traceparent member, when ctx has a valid span and the body is a JSON
// object without one: for a row written to an outbox, so the relay that
// publishes it later (with no span of the request) carries the request's
// trace on. Anything else comes back as it was.
func WithTraceParent(ctx context.Context, body []byte) []byte {
	return withTraceParent(body, traceParentOf(ctx))
}

// withTraceParent is a structured-mode CloudEvent's body with traceparent
// as its traceparent member, when the body is a JSON object that has no
// traceparent member (an outbox row's traceparent, stored when it was
// written, stays). Anything else comes back as it was.
func withTraceParent(body []byte, traceparent string) []byte {
	if traceparent == "" {
		return body
	}
	var members map[string]json.RawMessage
	if json.Unmarshal(body, &members) != nil || members == nil {
		return body
	}
	if _, ok := members["traceparent"]; ok {
		return body
	}
	open := bytes.IndexByte(body, '{')
	member, _ := json.Marshal(traceparent)
	out := make([]byte, 0, len(body)+len(member)+16)
	out = append(out, body[:open+1]...)
	out = append(out, `"traceparent":`...)
	out = append(out, member...)
	if rest := bytes.TrimLeft(body[open+1:], " \t\r\n"); len(rest) > 0 && rest[0] != '}' {
		out = append(out, ',')
	}
	return append(out, body[open+1:]...)
}

// withTraceHeader is msg's headers with ctx's span as traceparent, when ctx
// has a valid span and the headers carry no traceparent: the CloudEvents
// header (cloudEvents_traceparent) for a binary-mode CloudEvent, else the
// plain traceparent header (W3C Trace Context's AMQP draft), which its
// reader takes with TraceParentFromHeaders. The caller's table is not
// changed.
func withTraceHeader(ctx context.Context, headers amqp.Table) amqp.Table {
	traceparent := traceParentOf(ctx)
	if traceparent == "" {
		return headers
	}
	for _, name := range []string{binaryPrefix + "traceparent", binaryPrefixColon + "traceparent", "traceparent"} {
		if _, ok := headers[name]; ok {
			return headers
		}
	}
	out := make(amqp.Table, len(headers)+1)
	maps.Copy(out, headers)
	if HasBinaryAttributes(headers) {
		out[binaryPrefix+"traceparent"] = traceparent
	} else {
		out["traceparent"] = traceparent
	}
	return out
}

// TraceParentFromHeaders is the traceparent a message's AMQP headers carry,
// for a service that reads a queue with a loop of its own (StartProcess):
// a binary-mode CloudEvent's cloudEvents_traceparent (or
// cloudEvents:traceparent), else the plain traceparent header
// MessagePublisher writes. Empty without one, or for a value that is not a
// valid traceparent.
func TraceParentFromHeaders(headers map[string]any) string {
	for _, name := range []string{binaryPrefix + "traceparent", binaryPrefixColon + "traceparent", "traceparent"} {
		var value string
		switch v := headers[name].(type) {
		case string:
			value = v
		case []byte:
			value = string(v)
		default:
			continue
		}
		raw, err := json.Marshal(value)
		if err != nil {
			return ""
		}
		return traceParent(raw)
	}
	return ""
}

// StartProcess starts the consumer span of a message's handling, as the
// Consumer does for each event: named "process <queue>", a child of
// event.TraceParent, a root without one. The returned context carries the
// span: the work, its log lines and what it publishes continue the trace.
// The caller ends the span.
//
// It is for a service that reads a queue with a loop of its own (Dial):
// event.Queue is the queue, event.ID the message's id, event.TraceParent
// from TraceParentFromHeaders, routingKey the key it was published with
// (may be empty). The cloudevents.* attributes are set only for a
// CloudEvent (event.Source not empty).
func StartProcess(ctx context.Context, event Event, routingKey string) (context.Context, trace.Span) {
	if event.TraceParent != "" {
		ctx = traceContext.Extract(ctx, propagation.MapCarrier{"traceparent": event.TraceParent})
	}
	attrs := []attribute.KeyValue{
		attribute.String("messaging.system", "rabbitmq"),
		attribute.String("messaging.operation.type", "process"),
		attribute.String("messaging.operation.name", "process"),
		attribute.String("messaging.destination.name", event.Queue),
	}
	if event.ID != "" {
		attrs = append(attrs, attribute.String("messaging.message.id", event.ID))
	}
	if event.Source != "" {
		attrs = append(attrs,
			attribute.String("cloudevents.event_id", event.ID),
			attribute.String("cloudevents.event_source", event.Source),
			attribute.String("cloudevents.event_type", event.Type))
	}
	if routingKey != "" {
		attrs = append(attrs, attribute.String("messaging.rabbitmq.destination.routing_key", routingKey))
	}
	if event.Redelivered {
		attrs = append(attrs, attribute.Bool("skylab.events.redelivered", true))
	}
	return otel.Tracer(tracerName).Start(ctx, "process "+event.Queue,
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...))
}
