package events_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/testkit/rabbitmq"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// testTraceChain publishes a service's own event with a span in the
// context, through a real broker, and checks the handler runs in a consumer
// span of the same trace whose parent is the publisher's span.
func testTraceChain(t *testing.T, broker *rabbitmq.Broker, config events.Broker, pool *pgxpool.Pool) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	queue := declare(t, broker, "core.traced")
	admin := broker.Admin(t)
	if err := admin.ExchangeDeclare("core.events", "topic", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := admin.QueueBind(queue, "core.member.traced", "core.events", false, nil); err != nil {
		t.Fatal(err)
	}

	handled := make(chan trace.SpanContext, 1)
	c := start(t, config, pool, queue, func(ctx context.Context, _ pgx.Tx, _ events.Event) error {
		handled <- trace.SpanContextFromContext(ctx)
		return nil
	})
	waitFor(t, c, fmt.Sprintf(`skylab_events_consuming{queue=%q} 1`, queue))

	publishing := events.NewPublishConnection(config)
	defer publishing.Close()
	own := events.NewPublisher(publishing, "core.events", "core")
	defer own.Close()
	ctx, span := otel.Tracer("test").Start(context.Background(), "POST /v1/members")
	body := []byte(`{"specversion":"1.0","id":"traced-1","source":"/core","type":"com.yildizskylab.core.member.traced","data":{}}`)
	if err := own.Publish(ctx, events.Publishing{ID: "traced-1", RoutingKey: "core.member.traced", Type: "com.yildizskylab.core.member.traced", Body: body, Time: time.Now()}); err != nil {
		t.Fatal(err)
	}
	span.End()

	select {
	case got := <-handled:
		if got.TraceID() != span.SpanContext().TraceID() || got.SpanID() == span.SpanContext().SpanID() {
			t.Fatalf("handler span %v, publisher span %v", got, span.SpanContext())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the event never reached the handler")
	}
	waitFor(t, c, fmt.Sprintf(`skylab_events_consumed_total{queue=%q,outcome="processed"} 1`, queue))
	for _, s := range recorder.Ended() {
		if s.SpanKind() == trace.SpanKindConsumer && s.Parent().SpanID() == span.SpanContext().SpanID() {
			return
		}
	}
	t.Fatalf("no consumer span is the publisher span's child: %v", recorder.Ended())
}
