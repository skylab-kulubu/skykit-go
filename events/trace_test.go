package events

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// recordSpans installs a TracerProvider that keeps every ended span, for one
// test.
func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	return recorder
}

const testTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestWithTraceParent(t *testing.T) {
	for body, want := range map[string]string{
		`{"id":"1"}`:   `{"traceparent":"` + testTraceParent + `","id":"1"}`,
		`{}`:           `{"traceparent":"` + testTraceParent + `"}`,
		" \n{ }":       " \n{\"traceparent\":\"" + testTraceParent + "\" }",
		"{\n \"a\":1}": "{\"traceparent\":\"" + testTraceParent + "\",\n \"a\":1}",
		// A traceparent it has stays, valid or not; what is not a JSON
		// object is not touched.
		`{"traceparent":"00-11111111111111111111111111111111-2222222222222222-01","id":"1"}`: `{"traceparent":"00-11111111111111111111111111111111-2222222222222222-01","id":"1"}`,
		`{"traceparent":null}`: `{"traceparent":null}`,
		`[1]`:                  `[1]`,
		`null`:                 `null`,
		`not json`:             `not json`,
		`{"a":1}{"b":2}`:       `{"a":1}{"b":2}`,
	} {
		got := string(withTraceParent([]byte(body), testTraceParent))
		if got != want {
			t.Errorf("withTraceParent(%q) = %q, want %q", body, got, want)
		}
		if strings.HasPrefix(want, `{"traceparent":"`+testTraceParent) && !json.Valid([]byte(got)) {
			t.Errorf("%q is not JSON", got)
		}
	}
	if got := string(withTraceParent([]byte(`{"a":1}`), "")); got != `{"a":1}` {
		t.Fatalf("without a traceparent: %q", got)
	}
}

// The publisher puts the span of its context into an event that has no
// traceparent; the event's own stays.
func TestPublisherMessageTraceParent(t *testing.T) {
	recordSpans(t)
	p := NewPublisher(nil, "core.events", "core")
	ctx, span := otel.Tracer("test").Start(context.Background(), "request")
	defer span.End()
	m := Publishing{ID: "e1", RoutingKey: "core.member.joined", Type: "t", Body: []byte(event("e1")), Time: time.Now()}

	msg := p.message(ctx, m)
	decoded, err := DecodeCloudEvent(Message{Body: msg.Body, ContentType: msg.ContentType})
	if err != nil {
		t.Fatal(err)
	}
	want := "00-" + span.SpanContext().TraceID().String() + "-" + span.SpanContext().SpanID().String() + "-01"
	if decoded.TraceParent != want || decoded.ID != "e1" || string(decoded.Data) != `{"formId":"f"}` {
		t.Fatalf("decoded %+v, want traceparent %s", decoded, want)
	}

	stored := `{"specversion":"1.0","id":"e2","source":"/core","type":"t","traceparent":"` + testTraceParent + `"}`
	if got := p.message(ctx, Publishing{ID: "e2", Body: []byte(stored)}); string(got.Body) != stored {
		t.Fatalf("an outbox row's traceparent was replaced: %s", got.Body)
	}
	if got := p.message(context.Background(), m); string(got.Body) != event("e1") {
		t.Fatalf("without a span the body changed: %s", got.Body)
	}
}

// From the publisher's span to the handler: the handler runs in a consumer
// span, a child of the span that published, in the same trace; the log
// lines keep their trace_id.
func TestTraceParentChainPublisherToHandler(t *testing.T) {
	recorder := recordSpans(t)
	ctx, publisherSpan := otel.Tracer("test").Start(context.Background(), "POST /v1/members")
	msg := NewPublisher(nil, "core.events", "core").message(ctx, Publishing{ID: "e1", Body: []byte(event("e1"))})
	publisherSpan.End()

	var handled trace.SpanContext
	c, s, logs := testConsumer(t, &memoryStore{}, func(ctx context.Context, _ pgx.Tx, e Event) error {
		handled = trace.SpanContextFromContext(ctx)
		return nil
	})
	c.deliver(context.Background(), s, amqp.Delivery{
		Acknowledger: &settlement{}, Body: msg.Body, ContentType: msg.ContentType, RoutingKey: "core.member.joined",
	})

	if handled.TraceID() != publisherSpan.SpanContext().TraceID() || handled.SpanID() == publisherSpan.SpanContext().SpanID() {
		t.Fatalf("handler span %v, publisher span %v", handled, publisherSpan.SpanContext())
	}
	var consumer sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		if span.SpanKind() == trace.SpanKindConsumer {
			consumer = span
		}
	}
	if consumer == nil || consumer.Name() != "process core.test" || consumer.SpanContext().SpanID() != handled.SpanID() ||
		consumer.Parent().SpanID() != publisherSpan.SpanContext().SpanID() || !consumer.Parent().IsRemote() {
		t.Fatalf("consumer span %v", consumer)
	}
	attrs := map[string]string{}
	for _, kv := range consumer.Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	if attrs["messaging.system"] != "rabbitmq" || attrs["messaging.message.id"] != "e1" || attrs["skylab.events.outcome"] != OutcomeProcessed ||
		attrs["messaging.rabbitmq.destination.routing_key"] != "core.member.joined" {
		t.Fatalf("attributes %v", attrs)
	}
	if len(*logs) != 1 || !strings.Contains((*logs)[0], `"trace_id":"`+publisherSpan.SpanContext().TraceID().String()+`"`) {
		t.Fatalf("log lines %v", *logs)
	}
}

// An event without traceparent is handled in a root consumer span; a dead
// letter marks its span as an error.
func TestConsumerSpanWithoutTraceParent(t *testing.T) {
	recorder := recordSpans(t)
	var handled trace.SpanContext
	c, s, _ := testConsumer(t, &memoryStore{}, func(ctx context.Context, _ pgx.Tx, _ Event) error {
		handled = trace.SpanContextFromContext(ctx)
		return Permanent(context.Canceled)
	})
	d, _ := delivery(event("1"), false)
	c.deliver(context.Background(), s, d)
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Parent().IsValid() || !handled.IsValid() || spans[0].SpanContext().SpanID() != handled.SpanID() {
		t.Fatalf("spans %v, handled %v", spans, handled)
	}
	if spans[0].Status().Code.String() != "Error" || spans[0].Status().Description != ReasonPermanent {
		t.Fatalf("status %v", spans[0].Status())
	}
}

// The message publisher sends the span of its context as a header when the
// message has none, without changing the caller's table.
func TestWithTraceHeader(t *testing.T) {
	recordSpans(t)
	ctx, span := otel.Tracer("test").Start(context.Background(), "work")
	defer span.End()
	want := "00-" + span.SpanContext().TraceID().String() + "-" + span.SpanContext().SpanID().String() + "-01"

	plain := amqp.Table{"x": "1"}
	if got := withTraceHeader(ctx, plain); got["traceparent"] != want || got["x"] != "1" || len(plain) != 1 {
		t.Fatalf("plain: %v (caller's %v)", got, plain)
	}
	if got := withTraceHeader(ctx, nil); got["traceparent"] != want {
		t.Fatalf("nil table: %v", got)
	}
	binary := amqp.Table{"cloudEvents_specversion": "1.0"}
	if got := withTraceHeader(ctx, binary); got["cloudEvents_traceparent"] != want || got["traceparent"] != nil {
		t.Fatalf("binary: %v", got)
	}
	for _, own := range []amqp.Table{{"traceparent": "x"}, {"cloudEvents_traceparent": "x"}, {"cloudEvents:traceparent": "x"}} {
		if got := withTraceHeader(ctx, own); len(got) != 1 {
			t.Fatalf("own traceparent replaced: %v", got)
		}
	}
	if got := withTraceHeader(context.Background(), plain); len(got) != 1 {
		t.Fatalf("without a span: %v", got)
	}
	// A binary-mode event with the header decodes with the span's trace.
	headers := withTraceHeader(ctx, binaryHeaders(nil))
	decoded, err := DecodeCloudEvent(Message{Body: []byte(`{"a":1}`), ContentType: "application/json", Headers: headers})
	if err != nil || decoded.TraceParent != want {
		t.Fatalf("decoded %+v, %v", decoded, err)
	}
}

// StartProcess is the consumer span for a service's own queue loop: the
// message's traceparent (TraceParentFromHeaders) is its parent; a message
// that is not a CloudEvent gets no cloudevents attributes.
func TestStartProcess(t *testing.T) {
	recorder := recordSpans(t)
	headers := amqp.Table{"traceparent": testTraceParent}
	ctx, span := StartProcess(context.Background(), Event{Queue: "skymail.exchange", ID: "m1", Type: "send", TraceParent: TraceParentFromHeaders(headers)}, "skymail.exchange.send")
	span.End()
	if got := trace.SpanContextFromContext(ctx); got.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || !got.Equal(span.SpanContext()) {
		t.Fatalf("context span %v", got)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "process skymail.exchange" || spans[0].SpanKind() != trace.SpanKindConsumer ||
		spans[0].Parent().SpanID().String() != "00f067aa0ba902b7" || !spans[0].Parent().IsRemote() {
		t.Fatalf("spans %v", spans)
	}
	attrs := map[string]string{}
	for _, kv := range spans[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	if attrs["messaging.destination.name"] != "skymail.exchange" || attrs["messaging.message.id"] != "m1" ||
		attrs["messaging.rabbitmq.destination.routing_key"] != "skymail.exchange.send" {
		t.Fatalf("attributes %v", attrs)
	}
	for key := range attrs {
		if strings.HasPrefix(key, "cloudevents.") {
			t.Fatalf("a message that is not a CloudEvent has %s: %v", key, attrs)
		}
	}
}

// TraceParentFromHeaders reads what MessagePublisher (withTraceHeader)
// writes: the plain header, or the CloudEvents one of a binary-mode event;
// an invalid value is none.
func TestTraceParentFromHeaders(t *testing.T) {
	recordSpans(t)
	ctx, span := otel.Tracer("test").Start(context.Background(), "work")
	defer span.End()
	want := "00-" + span.SpanContext().TraceID().String() + "-" + span.SpanContext().SpanID().String() + "-01"
	if got := TraceParentFromHeaders(withTraceHeader(ctx, nil)); got != want {
		t.Fatalf("plain: %q, want %q", got, want)
	}
	if got := TraceParentFromHeaders(withTraceHeader(ctx, binaryHeaders(nil))); got != want {
		t.Fatalf("binary: %q, want %q", got, want)
	}
	for headers, want := range map[string]struct {
		table amqp.Table
		want  string
	}{
		"colon":            {amqp.Table{"cloudEvents:traceparent": testTraceParent}, testTraceParent},
		"bytes":            {amqp.Table{"traceparent": []byte(testTraceParent)}, testTraceParent},
		"cloudevents wins": {amqp.Table{"cloudEvents_traceparent": testTraceParent, "traceparent": "00-11111111111111111111111111111111-2222222222222222-01"}, testTraceParent},
		"invalid":          {amqp.Table{"traceparent": "00-00000000000000000000000000000000-00f067aa0ba902b7-01"}, ""},
		"not a string":     {amqp.Table{"traceparent": int32(7)}, ""},
		"none":             {amqp.Table{}, ""},
		"nil":              {nil, ""},
	} {
		if got := TraceParentFromHeaders(want.table); got != want.want {
			t.Errorf("%s: %q, want %q", headers, got, want.want)
		}
	}
}

// WithTraceParent writes ctx's span into a body without a traceparent, and
// leaves the body as it was when ctx has no valid span.
func TestWithTraceParentFromContext(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled,
	}))
	if got := string(WithTraceParent(ctx, []byte(`{"id":"1"}`))); got != `{"traceparent":"`+testTraceParent+`","id":"1"}` {
		t.Fatalf("with a span: %s", got)
	}
	if got := string(WithTraceParent(context.Background(), []byte(`{"id":"1"}`))); got != `{"id":"1"}` {
		t.Fatalf("without a span: %s", got)
	}
}
