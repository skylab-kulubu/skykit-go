package outbox_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/events/outbox"
)

func TestNewTakesOnlyTableNames(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"", "Outbox", "a b", "x; DROP TABLE y", "a.b.c", `"quoted"`, "1table", strings.Repeat("a", 64)} {
		if _, err := outbox.New(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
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
		"CREATE TABLE IF NOT EXISTS notify.event_outbox (",
		"id UUID PRIMARY KEY",
		"routing_key TEXT NOT NULL",
		"body BYTEA NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 65536)",
		"attempt_count INTEGER NOT NULL DEFAULT 0",
		"CREATE INDEX IF NOT EXISTS event_outbox_due_idx ON notify.event_outbox (next_attempt_at, created_at);",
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

// recorder is an Execer that records the statement and its arguments.
type recorder struct {
	sql  string
	args []any
	rows int64
}

func (r *recorder) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	r.sql, r.args = sql, args
	if r.rows == 0 {
		return pgconn.NewCommandTag("INSERT 0 0"), nil
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func TestInsertRefusesInvalidMessagesBeforeTheDatabase(t *testing.T) {
	t.Parallel()
	o, err := outbox.New("event_outbox")
	if err != nil {
		t.Fatal(err)
	}
	good := outbox.Message{
		ID: uuid.NewString(), RoutingKey: "skynotify.account.erasure_completed",
		Type: "com.yildizskylab.skynotify.account.erasure_completed", Body: []byte(`{}`),
	}
	for name, m := range map[string]outbox.Message{
		"no id":           {RoutingKey: good.RoutingKey, Type: good.Type, Body: good.Body},
		"not a uuid":      {ID: "request-1", RoutingKey: good.RoutingKey, Type: good.Type, Body: good.Body},
		"upper-case uuid": {ID: strings.ToUpper(good.ID), RoutingKey: good.RoutingKey, Type: good.Type, Body: good.Body},
		"braced uuid":     {ID: "{" + good.ID + "}", RoutingKey: good.RoutingKey, Type: good.Type, Body: good.Body},
		"no key":          {ID: good.ID, Type: good.Type, Body: good.Body},
		"key with space":  {ID: good.ID, RoutingKey: "a b", Type: good.Type, Body: good.Body},
		"key with star":   {ID: good.ID, RoutingKey: "core.*", Type: good.Type, Body: good.Body},
		"no type":         {ID: good.ID, RoutingKey: good.RoutingKey, Body: good.Body},
		"empty body":      {ID: good.ID, RoutingKey: good.RoutingKey, Type: good.Type},
		"body too large":  {ID: good.ID, RoutingKey: good.RoutingKey, Type: good.Type, Body: make([]byte, events.MaxBody+1)},
	} {
		var r recorder
		if _, err := o.Insert(context.Background(), &r, m); !errors.Is(err, outbox.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
		if r.sql != "" {
			t.Errorf("%s: written: %s", name, r.sql)
		}
	}
	r := recorder{rows: 1}
	inserted, err := o.Insert(context.Background(), &r, good)
	if err != nil || !inserted {
		t.Fatalf("inserted %v, %v", inserted, err)
	}
	if !strings.Contains(r.sql, "INSERT INTO event_outbox") || !strings.Contains(r.sql, "ON CONFLICT (id) DO NOTHING") || len(r.args) != 4 {
		t.Fatalf("%s %v", r.sql, r.args)
	}
	r = recorder{}
	if inserted, err := o.Insert(context.Background(), &r, good); err != nil || inserted {
		t.Fatalf("a row already there: inserted %v, %v", inserted, err)
	}
	// A deterministic id (ADR-0106's replies: UUIDv5) is a valid one.
	det := good
	det.ID = uuid.NewSHA1(uuid.MustParse("b7a04eb2-f1f7-4c61-a3d9-e5dfc0de34c6"), []byte("a/b")).String()
	if _, err := o.Insert(context.Background(), &recorder{rows: 1}, det); err != nil {
		t.Fatal(err)
	}
}

func TestPrometheusWritesEverySeriesFromTheStart(t *testing.T) {
	t.Parallel()
	o, err := outbox.New("event_outbox")
	if err != nil {
		t.Fatal(err)
	}
	got := outbox.NewRelay(nil, o, nil, outbox.RelayOptions{}).Prometheus()
	want := []string{
		"# TYPE skylab_outbox_published_total counter",
		`skylab_outbox_published_total{outbox="event_outbox"} 0`,
		"# TYPE skylab_outbox_publish_failures_total counter",
	}
	for _, reason := range events.PublishFailures {
		want = append(want, `skylab_outbox_publish_failures_total{outbox="event_outbox",reason="`+reason+`"} 0`)
	}
	for _, w := range want {
		if !strings.Contains(got, w+"\n") {
			t.Errorf("lacks %q:\n%s", w, got)
		}
	}
	var nilRelay *outbox.Relay
	if nilRelay.Prometheus() != "" {
		t.Error("a nil relay wrote metrics")
	}
	nilRelay.Wake()
}
