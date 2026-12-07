package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"
)

// slogConsumer is testConsumer with Options.Logger, a JSON handler; the
// lines are decoded.
func slogConsumer(t *testing.T, handle Handler) (*Consumer, *subscription, func() []map[string]any) {
	t.Helper()
	var mu sync.Mutex
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c := newConsumer(Broker{Host: "h", Port: 5672, Vhost: "v", Username: "u", Password: "the-password"}, &memoryStore{}, Options{
		RetryDelays: []time.Duration{time.Millisecond},
		Logger:      logger,
		// Logger wins: Logf writes nothing when both are set.
		Logf: func(format string, _ ...any) { t.Errorf("Logf called with Logger set: %s", format) },
	})
	c.retry = &fakeRetry{}
	if err := c.Subscribe(Subscription{Queue: "core.test", Handle: handle}); err != nil {
		t.Fatal(err)
	}
	return c, c.subs[0], func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		var out []map[string]any
		for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
			if line == "" {
				continue
			}
			var m map[string]any
			if err := json.Unmarshal([]byte(line), &m); err != nil {
				t.Fatalf("not a JSON line: %s", line)
			}
			out = append(out, m)
		}
		return out
	}
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// With Options.Logger the consumer's lines are slog records: the event's
// name as the message, warn as warn, members as attributes, and the
// consumer span's trace and span ids (not the publisher's span id).
func TestConsumerLogger(t *testing.T) {
	recordSpans(t)
	var handled trace.SpanContext
	calls := 0
	c, s, lines := slogConsumer(t, func(ctx context.Context, _ pgx.Tx, _ Event) error {
		handled = trace.SpanContextFromContext(ctx)
		calls++
		if calls == 1 {
			return errors.New("peer 203.0.113.7 answered 503")
		}
		return nil
	})
	body := `{"specversion":"1.0","id":"1","source":"/forms","type":"forms.form.updated","traceparent":"` + testTraceParent + `","data":{"email":"someone@example.com"}}`
	d, _ := delivery(body, false)
	c.deliver(context.Background(), s, d)

	got := lines()
	if len(got) != 2 {
		t.Fatalf("lines %v", got)
	}
	for i, want := range []struct{ msg, level string }{{"events_retry", "WARN"}, {"events_handled", "INFO"}} {
		line := got[i]
		if line["msg"] != want.msg || line["level"] != want.level || line["queue"] != "core.test" || line["id"] != "1" || line["type"] != "forms.form.updated" {
			t.Errorf("line %d = %v, want %+v", i, line, want)
		}
		if line["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" || line["span_id"] != handled.SpanID().String() {
			t.Errorf("line %d ids = %v %v, want the consumer span %s", i, line["trace_id"], line["span_id"], handled.SpanID())
		}
		if _, ok := line["event"]; ok {
			t.Errorf("line %d repeats the name as event: %v", i, line)
		}
	}
	if got[0]["error"] != "peer [ip] answered 503" || got[0]["attempt"] != float64(1) || got[1]["outcome"] != OutcomeProcessed {
		t.Fatalf("members %v", got)
	}
	for _, line := range got {
		if text := fmt.Sprint(line); strings.Contains(text, "someone@example.com") || strings.Contains(text, "00f067aa0ba902b7") {
			t.Fatalf("line carries data or the publisher's span id: %v", line)
		}
	}
}

// Without traceparent the consumer span is a root and the lines carry its
// ids; a line before the span (an envelope that does not decode) has none.
func TestConsumerLoggerRootSpanAndInvalidEnvelope(t *testing.T) {
	recordSpans(t)
	var handled trace.SpanContext
	c, s, lines := slogConsumer(t, func(ctx context.Context, _ pgx.Tx, _ Event) error {
		handled = trace.SpanContextFromContext(ctx)
		return nil
	})
	d, _ := delivery(event("1"), false)
	c.deliver(context.Background(), s, d)
	bad, _ := delivery(`not json`, false)
	c.deliver(context.Background(), s, bad)

	got := lines()
	if len(got) != 2 || got[0]["trace_id"] != handled.TraceID().String() || got[0]["span_id"] != handled.SpanID().String() {
		t.Fatalf("lines %v, handled %v", got, handled)
	}
	if got[1]["msg"] != "events_dead_lettered" || got[1]["level"] != "WARN" || got[1]["reason"] != ReasonInvalidEnvelope || got[1]["trace_id"] != nil {
		t.Fatalf("invalid envelope line %v", got[1])
	}
}

// Logf lines carry the consumer span's ids too: the trace id and, when a
// span of the process recorded the work, its span id (never the
// publisher's).
func TestConsumerLogfSpanIDs(t *testing.T) {
	recordSpans(t)
	var handled trace.SpanContext
	c, s, logs := testConsumer(t, &memoryStore{}, func(ctx context.Context, _ pgx.Tx, _ Event) error {
		handled = trace.SpanContextFromContext(ctx)
		return nil
	})
	body := `{"specversion":"1.0","id":"1","source":"/forms","type":"t","traceparent":"` + testTraceParent + `"}`
	d, _ := delivery(body, false)
	c.deliver(context.Background(), s, d)
	want := `{"event":"events_handled","queue":"core.test","type":"t","id":"1","outcome":"processed","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"` + handled.SpanID().String() + `"}`
	if len(*logs) != 1 || (*logs)[0] != want {
		t.Fatalf("lines %v, want %s", *logs, want)
	}
}

// A Logf line is JSON whatever a member holds: a percent sign is not a
// verb, a quote or a control character is escaped as JSON escapes it.
func TestConsumerLogfLineIsJSON(t *testing.T) {
	c, s, logs := testConsumer(t, &memoryStore{}, func(context.Context, pgx.Tx, Event) error {
		return Permanent(errors.New("100% \"bad\"\x01 <b>"))
	})
	d, _ := delivery(event("1"), false)
	c.deliver(context.Background(), s, d)
	if len(*logs) != 1 {
		t.Fatalf("lines %v", *logs)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte((*logs)[0]), &m); err != nil {
		t.Fatalf("not JSON: %s", (*logs)[0])
	}
	if m["error"] != "100% \"bad\"\x01 <b>" || m["level"] != "warn" || m["attempts"] != float64(1) {
		t.Fatalf("line %v", m)
	}
}

// The cleanup logs through its logger when it has one.
func TestRetentionLogger(t *testing.T) {
	var buf bytes.Buffer
	r := NewRetention(failingStore{&memoryStore{}}, func(format string, _ ...any) { t.Errorf("Logf called with a logger: %s", format) })
	r.SetLogger(slog.New(slog.NewJSONHandler(&buf, nil)))
	r.Once(context.Background())
	var m map[string]any
	if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
		t.Fatalf("not a JSON line: %q", buf.String())
	}
	if m["msg"] != "events_record_cleanup_failed" || m["level"] != "WARN" || m["deleted"] != float64(3) || m["error"] != "disk full" {
		t.Fatalf("line %v", m)
	}
}

type failingStore struct{ *memoryStore }

func (failingStore) DeleteBefore(context.Context, time.Time) (int64, error) {
	return 3, errors.New("disk full")
}

// A connection's error reaches the line masked as a handler's is: an IPv4
// address (a dial error names the broker's) as [ip], the password redacted.
func TestConsumerConnectFailedMasksTheError(t *testing.T) {
	var mu sync.Mutex
	var buf bytes.Buffer
	c := newConsumer(Broker{Host: "h", Port: 5672, Username: "u", Password: "the-password"}, &memoryStore{}, Options{
		Logger:     slog.New(slog.NewJSONHandler(lockedWriter{&mu, &buf}, nil)),
		MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
	})
	c.dial = func(Broker) (*amqp.Connection, error) {
		return nil, errors.New("dial tcp 10.0.1.5:5671: refused for the-password")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := c.Run(ctx)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		text := buf.String()
		mu.Unlock()
		if strings.Contains(text, "events_connect_failed") {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	line := strings.Split(buf.String(), "\n")[0]
	if !strings.Contains(line, `"error":"dial tcp [ip]:5671: refused for [redacted]"`) {
		t.Fatalf("line = %s", line)
	}
}
