package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/events/outbox"
	"go.opentelemetry.io/otel/trace"
)

func TestNewTakesOnlyTableNames(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"", "Outbox", "a b", "x; DROP TABLE y", "a.b.c", `"quoted"`, "1table", strings.Repeat("a", 56), "s." + strings.Repeat("a", 56)} {
		if _, err := outbox.New(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if _, err := outbox.New(strings.Repeat("a", 55)); err != nil {
		t.Errorf("55 characters: %v", err)
	}
	o, err := outbox.New("notify.event_outbox")
	if err != nil {
		t.Fatal(err)
	}
	if o.Table() != "notify.event_outbox" || o.Name() != "event_outbox" {
		t.Fatalf("table %q, name %q", o.Table(), o.Name())
	}
	if s := o.Source(); s.Outbox != "event_outbox" || s.Table != "notify.event_outbox" || s.Due != "created_at" || s.Where != "" {
		t.Fatalf("source %+v", s)
	}
	if m := o.Metric(); m.Name != "event_outbox" || len(m.Reasons) != 0 || m.NoAge {
		t.Fatalf("metric %+v", m)
	}
	schema := o.Schema()
	for _, want := range []string{
		`CREATE TABLE IF NOT EXISTS "notify"."event_outbox" (`,
		"id UUID PRIMARY KEY",
		"routing_key TEXT NOT NULL CHECK (length(routing_key) <= 255 AND routing_key ~ '^[a-z0-9]+([._-][a-z0-9]+)*$')",
		"body BYTEA NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 65536)",
		"attempt_count INTEGER NOT NULL DEFAULT 0",
		`CREATE INDEX IF NOT EXISTS "event_outbox_due_idx" ON "notify"."event_outbox" (next_attempt_at, created_at);`,
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("schema lacks %q:\n%s", want, schema)
		}
	}
}

func TestRetryWaitGrowsToFiveMinutesAndNeverStops(t *testing.T) {
	t.Parallel()
	want := map[int]time.Duration{
		-1: time.Second, 0: time.Second, 1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second,
		8: 128 * time.Second, 9: 256 * time.Second, 10: 5 * time.Minute, 11: 5 * time.Minute, 1000: 5 * time.Minute,
	}
	for attempts, w := range want {
		if got := outbox.RetryWait(attempts); got != w {
			t.Errorf("RetryWait(%d) = %s, want %s", attempts, got, w)
		}
	}
}

const testTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// spanContext is a context with the span testTraceParent names.
func spanContext() context.Context {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled,
	}))
}

// reply is SkyNotify's reply to an account erasure request (ADR-0106).
func reply(id string) outbox.Event {
	return outbox.Event{
		ID: id, Source: "https://notify.yildizskylab.com",
		Type:       "com.yildizskylab.skynotify.account.erasure_completed",
		RoutingKey: "skynotify.account.erasure_completed",
		DataSchema: "tag:yildizskylab.com,2026:schema:skynotify.account.erasure_completed:1",
		Time:       time.Date(2026, 12, 8, 10, 0, 0, 0, time.FixedZone("TR", 3*3600)),
		Data:       map[string]any{"request_id": "0193e7a4-0000-7000-8000-000000000001", "counts": map[string]int{"mails": 2}},
	}
}

func TestNewMessageIsAStructuredCloudEventWithTheRequestsTrace(t *testing.T) {
	t.Parallel()
	id := uuid.NewSHA1(uuid.MustParse("b7a04eb2-f1f7-4c61-a3d9-e5dfc0de34c6"), []byte("r/e")).String()
	m, err := outbox.NewMessage(spanContext(), reply(id))
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != id || m.RoutingKey != "skynotify.account.erasure_completed" || m.Type != "com.yildizskylab.skynotify.account.erasure_completed" {
		t.Fatalf("%+v", m)
	}
	var body map[string]any
	if err := json.Unmarshal(m.Body, &body); err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]string{
		"specversion": "1.0", "id": id, "source": "https://notify.yildizskylab.com",
		"type": "com.yildizskylab.skynotify.account.erasure_completed", "time": "2026-12-08T07:00:00Z",
		"datacontenttype": "application/json", "traceparent": testTraceParent,
		"dataschema": "tag:yildizskylab.com,2026:schema:skynotify.account.erasure_completed:1",
	} {
		if body[k] != v {
			t.Errorf("%s = %v, want %s", k, body[k], v)
		}
	}
	// The body decodes as events' consumer reads it.
	e, err := events.DecodeCloudEvent(events.Message{Body: m.Body, ContentType: events.CloudEventsContentType})
	if err != nil || e.ID != id || e.TraceParent != testTraceParent {
		t.Fatalf("%+v %v", e, err)
	}
	// Without a span, no traceparent.
	m, err = outbox.NewMessage(context.Background(), reply(id))
	if err != nil || strings.Contains(string(m.Body), "traceparent") {
		t.Fatalf("%s %v", m.Body, err)
	}
	for name, e := range map[string]outbox.Event{
		"no source": func() outbox.Event { e := reply(id); e.Source = ""; return e }(),
		"no time":   func() outbox.Event { e := reply(id); e.Time = time.Time{}; return e }(),
		"bad id":    func() outbox.Event { e := reply(id); e.ID = "r-1"; return e }(),
		"bad key":   func() outbox.Event { e := reply(id); e.RoutingKey = "a b"; return e }(),
		"bad data":  func() outbox.Event { e := reply(id); e.Data = func() {}; return e }(),
	} {
		if _, err := outbox.NewMessage(context.Background(), e); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestInsertRefusesInvalidMessagesBeforeTheDatabase(t *testing.T) {
	t.Parallel()
	o, err := outbox.New("event_outbox")
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.NewString()
	good, err := outbox.NewMessage(context.Background(), reply(id))
	if err != nil {
		t.Fatal(err)
	}
	with := func(f func(*outbox.Message)) outbox.Message { m := good; f(&m); return m }
	for name, m := range map[string]outbox.Message{
		"no id":           with(func(m *outbox.Message) { m.ID = "" }),
		"not a uuid":      with(func(m *outbox.Message) { m.ID = "request-1" }),
		"upper-case uuid": with(func(m *outbox.Message) { m.ID = strings.ToUpper(id) }),
		"braced uuid":     with(func(m *outbox.Message) { m.ID = "{" + id + "}" }),
		"no key":          with(func(m *outbox.Message) { m.RoutingKey = "" }),
		"key with space":  with(func(m *outbox.Message) { m.RoutingKey = "a b" }),
		"key with star":   with(func(m *outbox.Message) { m.RoutingKey = "core.*" }),
		"no type":         with(func(m *outbox.Message) { m.Type = "" }),
		"empty body":      with(func(m *outbox.Message) { m.Body = nil }),
		"body too large":  with(func(m *outbox.Message) { m.Body = make([]byte, events.MaxBody+1) }),
		"body not json":   with(func(m *outbox.Message) { m.Body = []byte("not json") }),
		"another id":      with(func(m *outbox.Message) { m.ID = uuid.NewString() }),
		"another type":    with(func(m *outbox.Message) { m.Type = "com.yildizskylab.skynotify.other" }),
		"no specversion":  with(func(m *outbox.Message) { m.Body = []byte(`{"id":"` + id + `","type":"` + good.Type + `"}`) }),
	} {
		// Refused before tx is used: a nil one would panic.
		if _, err := o.Insert(context.Background(), nil, m); !errors.Is(err, outbox.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPrometheusWritesEverySeriesFromTheStartOnce(t *testing.T) {
	t.Parallel()
	a, _ := outbox.New("a_outbox")
	b, _ := outbox.New("b_outbox")
	ra := outbox.NewRelay(nil, a, nil, outbox.RelayOptions{})
	rb := outbox.NewRelay(nil, b, nil, outbox.RelayOptions{})
	got := outbox.Prometheus(ra, nil, rb)
	want := []string{
		`skylab_outbox_published_total{outbox="a_outbox"} 0`,
		`skylab_outbox_published_total{outbox="b_outbox"} 0`,
	}
	for _, name := range []string{"a_outbox", "b_outbox"} {
		for _, reason := range events.PublishFailures {
			want = append(want, `skylab_outbox_publish_failures_total{outbox="`+name+`",reason="`+reason+`"} 0`)
		}
	}
	for _, w := range want {
		if !strings.Contains(got, w+"\n") {
			t.Errorf("lacks %q:\n%s", w, got)
		}
	}
	for _, family := range []string{"# TYPE skylab_outbox_published_total counter", "# TYPE skylab_outbox_publish_failures_total counter"} {
		if n := strings.Count(got, family+"\n"); n != 1 {
			t.Errorf("%q %d times", family, n)
		}
	}
	if ra.Prometheus() == "" || outbox.Prometheus() != "" {
		t.Error("one relay or none")
	}
	var nilRelay *outbox.Relay
	if nilRelay.Prometheus() != "" {
		t.Error("a nil relay wrote metrics")
	}
	nilRelay.Wake()
}
