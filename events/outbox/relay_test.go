package outbox_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/events/outbox"
	"github.com/skylab-kulubu/skykit-go/outboxmetrics"
	"github.com/skylab-kulubu/skykit-go/testkit/postgres"
	"github.com/skylab-kulubu/skykit-go/testkit/rabbitmq"
	"go.opentelemetry.io/otel/trace"
)

var (
	databaseFixture = postgres.Fixture{Name: "skykit_outbox", ImageEnv: "SKYKIT_TEST_POSTGRES_IMAGE"}
	brokerFixture   = rabbitmq.Fixture{Name: "skykit-outbox"}
)

// created is a new outbox table on pool.
func created(t *testing.T, pool *pgxpool.Pool, table string) outbox.Outbox {
	t.Helper()
	o, err := outbox.New(table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), o.Schema()); err != nil {
		t.Fatal(err)
	}
	return o
}

// message is a reply to an account erasure request as SkyNotify writes one
// (ADR-0106).
func message(t *testing.T, id string) outbox.Message {
	t.Helper()
	m, err := outbox.NewMessage(context.Background(), reply(id))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// insertCtx writes ms with ctx in one committed transaction and says which
// went in.
func insertCtx(t *testing.T, ctx context.Context, pool *pgxpool.Pool, o outbox.Outbox, ms ...outbox.Message) []bool {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var out []bool
	for _, m := range ms {
		inserted, err := o.Insert(ctx, tx, m)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, inserted)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return out
}

func insert(t *testing.T, pool *pgxpool.Pool, o outbox.Outbox, ms ...outbox.Message) []bool {
	t.Helper()
	return insertCtx(t, context.Background(), pool, o, ms...)
}

type state struct {
	attempts  int
	lastError string
	due       bool
	waitAfter float64 // seconds from since to next_attempt_at
}

// rows is the outbox's rows by id; waitAfter is from since (the database's
// clock read before the pass).
func rows(t *testing.T, pool *pgxpool.Pool, o outbox.Outbox, since ...time.Time) map[string]state {
	t.Helper()
	ref := time.Now()
	if len(since) > 0 {
		ref = since[0]
	}
	r, err := pool.Query(context.Background(), fmt.Sprintf(
		`SELECT id::text, attempt_count, coalesce(last_error, ''), next_attempt_at <= clock_timestamp(),
			extract(epoch FROM next_attempt_at - $1::timestamptz)::float8 FROM %s`, o.Table()), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	out := map[string]state{}
	for r.Next() {
		var id string
		var s state
		if err := r.Scan(&id, &s.attempts, &s.lastError, &s.due, &s.waitAfter); err != nil {
			t.Fatal(err)
		}
		out[id] = s
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// dbNow is the database's clock.
func dbNow(t *testing.T, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var now time.Time
	if err := pool.QueryRow(context.Background(), `SELECT clock_timestamp()`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// within says whether the wait w (seconds) is base jittered: base/2 to base,
// with slack for the pass's own time.
func within(w float64, base time.Duration) bool {
	return between(w, base, base)
}

// between says whether w (seconds) is a jittered relay wait and a jittered
// row wait on top: relay/2 + row/2 to relay + row, with slack.
func between(w float64, relay, row time.Duration) bool {
	lo := (relay + row).Seconds() / 2
	if relay == row {
		lo = relay.Seconds() / 2
	}
	return w >= lo-0.05 && w <= (relay+row).Seconds()+2
}

// fake is a Publisher whose answer per message id is set by the test.
type fake struct {
	mu        sync.Mutex
	fail      map[string]error
	published []string
	bodies    map[string][]byte
	withSpan  bool          // a publish saw a span in its context
	hold      chan struct{} // when set, Publish waits on it (and says so on entered)
	entered   chan struct{}
	onPublish func() // called on every publish, before the answer
}

func (f *fake) Publish(ctx context.Context, m events.Publishing) error {
	if f.hold != nil {
		f.entered <- struct{}{}
		<-f.hold
	}
	if f.onPublish != nil {
		f.onPublish()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if trace.SpanContextFromContext(ctx).IsValid() {
		f.withSpan = true
	}
	if err := f.fail[m.ID]; err != nil {
		return err
	}
	f.published = append(f.published, m.ID)
	if f.bodies == nil {
		f.bodies = map[string][]byte{}
	}
	f.bodies[m.ID] = m.Body
	return nil
}

func (f *fake) sent() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.published...)
}

func ids(n int) []string {
	out := make([]string, n)
	for i := range out {
		id, _ := uuid.NewV7()
		out[i] = id.String()
	}
	return out
}

// The outbox on a real PostgreSQL: Insert in the caller's transaction, one
// row per id, the relay's pass deleting what was confirmed and putting off
// the rest, the backlog gauges over Source, and two relays never taking the
// same row.
func TestRelayOnPostgres(t *testing.T) {
	pool := databaseFixture.Start(t)
	ctx := context.Background()

	t.Run("insert is the caller's transaction and once per id", func(t *testing.T) {
		o := created(t, pool, "insert_outbox")
		id := ids(2)
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if inserted, err := o.Insert(ctx, tx, message(t, id[0])); err != nil || !inserted {
			t.Fatalf("%v %v", inserted, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if n := len(rows(t, pool, o)); n != 0 {
			t.Fatalf("%d rows after a rollback", n)
		}
		if got := insert(t, pool, o, message(t, id[1]), message(t, id[1])); !got[0] || got[1] {
			t.Fatalf("the same id twice in one transaction: %v", got)
		}
		if got := insert(t, pool, o, message(t, id[1])); got[0] {
			t.Fatal("the same id in a later transaction went in again")
		}
		if n := len(rows(t, pool, o)); n != 1 {
			t.Fatalf("%d rows, want 1", n)
		}
		// The schema refuses what Insert would: a key out of format.
		if _, err := pool.Exec(ctx, `INSERT INTO insert_outbox (id, routing_key, type, body) VALUES ($1, 'a b', 'x', '\x7b7d')`, uuid.New()); err == nil {
			t.Fatal("the schema took a routing key with a space")
		}
	})

	t.Run("a pass deletes the confirmed and puts the others off", func(t *testing.T) {
		o := created(t, pool, "pass_outbox")
		id := ids(4)
		f := &fake{fail: map[string]error{
			id[1]: fmt.Errorf("publish: %w", events.ErrReturned),
			id[2]: fmt.Errorf("publish: %w", events.ErrNacked),
		}}
		var logs bytes.Buffer
		var logMu sync.Mutex
		r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{Logf: func(format string, args ...any) {
			logMu.Lock()
			defer logMu.Unlock()
			fmt.Fprintf(&logs, format+"\n", args...)
		}})
		// A return and a nack are the one message's: the next ones still
		// go, in the order written.
		insert(t, pool, o, message(t, id[0]), message(t, id[1]), message(t, id[2]), message(t, id[3]))
		before := dbNow(t, pool)
		taken, err := r.Pass(ctx)
		if err != nil || taken != 4 {
			t.Fatalf("taken %d, %v", taken, err)
		}
		got := rows(t, pool, o, before)
		if len(got) != 2 {
			t.Fatalf("after the pass: %+v", got)
		}
		for i, reason := range map[int]string{1: "returned", 2: "nacked"} {
			s := got[id[i]]
			if s.attempts != 1 || s.lastError != reason || !within(s.waitAfter, time.Second) {
				t.Fatalf("%s row: %+v", reason, s)
			}
		}
		if strings.Join(f.sent(), ",") != id[0]+","+id[3] {
			t.Fatalf("published %v", f.sent())
		}
		// Its own count: the second failure of the row waits 2 s (the nacked
		// row out of the way, for slow runners).
		if _, err := pool.Exec(ctx, `UPDATE pass_outbox SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE id = $1`, id[2]); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE pass_outbox SET next_attempt_at = clock_timestamp() WHERE id = $1`, id[1]); err != nil {
			t.Fatal(err)
		}
		before = dbNow(t, pool)
		if _, err := r.Pass(ctx); err != nil {
			t.Fatal(err)
		}
		if s := rows(t, pool, o, before)[id[1]]; s.attempts != 2 || !within(s.waitAfter, 2*time.Second) {
			t.Fatalf("second failure: %+v", s)
		}
		metrics := r.Prometheus()
		for _, want := range []string{
			`skylab_outbox_published_total{outbox="pass_outbox"} 2`,
			`skylab_outbox_publish_failures_total{outbox="pass_outbox",reason="returned"} 2`,
			`skylab_outbox_publish_failures_total{outbox="pass_outbox",reason="nacked"} 1`,
		} {
			if !strings.Contains(metrics, want+"\n") {
				t.Errorf("lacks %q:\n%s", want, metrics)
			}
		}
		// The backlog through outboxmetrics: two rows still to go.
		sql, err := outboxmetrics.Query([]outboxmetrics.Source{o.Source()})
		if err != nil {
			t.Fatal(err)
		}
		gauges := outboxmetrics.NewGauges(outboxmetrics.PostgresReader(pool, sql), outboxmetrics.GaugeOptions{Outboxes: []outboxmetrics.Outbox{o.Metric()}})
		if err := gauges.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		if g := gauges.Prometheus(); !strings.Contains(g, `skylab_outbox_pending{outbox="pass_outbox"} 2`+"\n") ||
			!strings.Contains(g, `skylab_outbox_oldest_pending_seconds{outbox="pass_outbox"}`) {
			t.Fatalf("gauges:\n%s", g)
		}
		// The log has ids, types and reasons, never a body.
		logMu.Lock()
		defer logMu.Unlock()
		if !strings.Contains(logs.String(), `"reason":"returned"`) || !strings.Contains(logs.String(), `"event":"outbox_published"`) ||
			strings.Contains(logs.String(), "specversion") || strings.Contains(logs.String(), "request_id") {
			t.Fatalf("log:\n%s", logs.String())
		}
	})

	t.Run("a connection failure ends the pass and the relay waits as a whole", func(t *testing.T) {
		for i, failure := range []error{
			fmt.Errorf("%w: dial: connection refused", events.ErrNotConnected),
			fmt.Errorf("publish: %w", events.ErrChannelClosed),
			fmt.Errorf("publish: %w", events.ErrConfirmTimeout),
		} {
			reason := events.PublishFailure(failure)
			o := created(t, pool, fmt.Sprintf("conn_outbox_%d", i))
			id := ids(4)
			f := &fake{fail: map[string]error{id[0]: failure, id[1]: failure, id[2]: failure}}
			r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{})
			insert(t, pool, o, message(t, id[0]), message(t, id[1]))
			before := dbNow(t, pool)
			if taken, err := r.Pass(ctx); err != nil || taken != 1 {
				t.Fatalf("%s: taken %d, %v", reason, taken, err)
			}
			got := rows(t, pool, o, before)
			// The relay's wait (1 s) and the row's own (1 s) on top.
			if s := got[id[0]]; s.attempts != 1 || s.lastError != reason || !between(s.waitAfter, time.Second, time.Second) {
				t.Fatalf("%s: the failed row: %+v", reason, s)
			}
			if s := got[id[1]]; s.attempts != 0 || s.lastError != "" || !s.due {
				t.Fatalf("%s: the untouched row: %+v", reason, s)
			}
			// The relay's second failure in a row: a fresh row waits 2 s,
			// though it never failed before (an outage costs every row
			// alike). The rows before out of the way, for slow runners.
			if _, err := pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = $1`, o.Table()), id[1]); err != nil {
				t.Fatal(err)
			}
			park := func(id string) {
				t.Helper()
				if _, err := pool.Exec(ctx, fmt.Sprintf(`UPDATE %s SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE id = $1`, o.Table()), id); err != nil {
					t.Fatal(err)
				}
			}
			park(id[0])
			insert(t, pool, o, message(t, id[2]))
			before = dbNow(t, pool)
			if taken, err := r.Pass(ctx); err != nil || taken != 1 {
				t.Fatalf("%s: taken %d, %v", reason, taken, err)
			}
			if s := rows(t, pool, o, before)[id[2]]; s.attempts != 1 || !between(s.waitAfter, 2*time.Second, time.Second) {
				t.Fatalf("%s: the second failure in a row: %+v", reason, s)
			}
			// A confirm resets it.
			park(id[2])
			insert(t, pool, o, message(t, id[3]))
			if _, err := r.Pass(ctx); err != nil || len(f.sent()) != 1 {
				t.Fatalf("%s: %v, sent %v", reason, err, f.sent())
			}
			if _, err := pool.Exec(ctx, fmt.Sprintf(`UPDATE %s SET next_attempt_at = clock_timestamp() WHERE id = $1`, o.Table()), id[2]); err != nil {
				t.Fatal(err)
			}
			before = dbNow(t, pool)
			if _, err := r.Pass(ctx); err != nil {
				t.Fatal(err)
			}
			if s := rows(t, pool, o, before)[id[2]]; s.attempts != 2 || !between(s.waitAfter, time.Second, 2*time.Second) {
				t.Fatalf("%s: after a confirm: %+v", reason, s)
			}
		}
	})

	t.Run("a row whose channel always closes holds no other row up", func(t *testing.T) {
		// A refused topic permission on one routing key closes the channel
		// (ErrChannelClosed, "closed"): it looks like the connection's
		// failure, but only that row fails, every time.
		o := created(t, pool, "poison_outbox")
		id := ids(3)
		f := &fake{fail: map[string]error{id[0]: fmt.Errorf("publish: %w", events.ErrChannelClosed)}}
		insert(t, pool, o, message(t, id[0]))
		insert(t, pool, o, message(t, id[1]), message(t, id[2]))
		r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{Poll: 50 * time.Millisecond})
		runCtx, cancel := context.WithCancel(ctx)
		done := r.Run(runCtx)
		defer func() { cancel(); <-done }()
		deadline := time.Now().Add(15 * time.Second)
		for len(f.sent()) < 2 {
			if time.Now().After(deadline) {
				t.Fatalf("the good rows never went: sent %v, left %+v", f.sent(), rows(t, pool, o))
			}
			time.Sleep(50 * time.Millisecond)
		}
		if got := rows(t, pool, o); len(got) != 1 || got[id[0]].lastError != "closed" {
			t.Fatalf("left %+v", got)
		}
	})

	t.Run("a stop during a publish keeps the confirmed row's delete", func(t *testing.T) {
		o := created(t, pool, "stop_outbox")
		id := ids(2)
		insert(t, pool, o, message(t, id[0]), message(t, id[1]))
		passCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		f := &fake{onPublish: cancel}
		r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{})
		taken, err := r.Pass(passCtx)
		if err != nil || taken != 1 {
			t.Fatalf("taken %d, %v", taken, err)
		}
		got := rows(t, pool, o)
		if _, ok := got[id[0]]; ok || len(got) != 1 || got[id[1]].attempts != 0 {
			t.Fatalf("after the stop: %+v (sent %v)", got, f.sent())
		}
	})

	t.Run("the trace is the writer's, not the relay's", func(t *testing.T) {
		o := created(t, pool, "trace_outbox")
		id := ids(2)
		// A body without traceparent written under a span takes it.
		plain := message(t, id[0])
		insertCtx(t, spanContext(), pool, o, plain)
		insert(t, pool, o, message(t, id[1]))
		f := &fake{}
		var buf bytes.Buffer
		var mu sync.Mutex
		logger := slog.New(slog.NewJSONHandler(lockedWriter{&mu, &buf}, nil))
		r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{Logger: logger})
		// The relay's own context has a span: it must not reach the
		// messages.
		if _, err := r.Pass(spanContext()); err != nil {
			t.Fatal(err)
		}
		if f.withSpan {
			t.Fatal("the relay's span reached a publish")
		}
		if !strings.Contains(string(f.bodies[id[0]]), `"traceparent":"`+testTraceParent+`"`) {
			t.Fatalf("the writer's trace is lost: %s", f.bodies[id[0]])
		}
		if strings.Contains(string(f.bodies[id[1]]), "traceparent") {
			t.Fatalf("a trace nobody wrote: %s", f.bodies[id[1]])
		}
		mu.Lock()
		defer mu.Unlock()
		if !strings.Contains(buf.String(), `"msg":"outbox_published"`) || strings.Contains(buf.String(), "specversion") {
			t.Fatalf("slog lines:\n%s", buf.String())
		}
	})

	t.Run("two relays never take the same row", func(t *testing.T) {
		o := created(t, pool, "skip_outbox")
		id := ids(2)
		insert(t, pool, o, message(t, id[0]), message(t, id[1]))
		held := &fake{hold: make(chan struct{}), entered: make(chan struct{}, 2)}
		first := outbox.NewRelay(pool, o, held, outbox.RelayOptions{})
		other := &fake{}
		second := outbox.NewRelay(pool, o, other, outbox.RelayOptions{})
		done := make(chan error, 1)
		go func() {
			_, err := first.Pass(ctx)
			done <- err
		}()
		select {
		case <-held.entered:
		case <-time.After(30 * time.Second):
			t.Fatal("the first relay never published")
		}
		if taken, err := second.Pass(ctx); err != nil || taken != 0 {
			t.Fatalf("the second relay took %d, %v", taken, err)
		}
		close(held.hold)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(held.sent()) != 2 || len(other.sent()) != 0 || len(rows(t, pool, o)) != 0 {
			t.Fatalf("first %v, second %v, left %v", held.sent(), other.sent(), rows(t, pool, o))
		}
	})

	t.Run("run publishes on wake and stops with its context", func(t *testing.T) {
		o := created(t, pool, "run_outbox")
		f := &fake{}
		r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{Poll: time.Hour, Batch: 2})
		runCtx, cancel := context.WithCancel(ctx)
		done := r.Run(runCtx)
		// Five rows: the full batches go one after another without a wake.
		var ms []outbox.Message
		for _, id := range ids(5) {
			ms = append(ms, message(t, id))
		}
		insert(t, pool, o, ms...)
		r.Wake()
		deadline := time.Now().Add(30 * time.Second)
		for len(rows(t, pool, o)) != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("left: %v", rows(t, pool, o))
			}
			time.Sleep(20 * time.Millisecond)
		}
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the relay did not stop")
		}
	})
}

type lockedWriter struct {
	mu *sync.Mutex
	b  *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

// The relay against a real RabbitMQ 4 with SkyNotify's permissions (ops'
// users.json: write on skynotify.events alone): a row goes with its id,
// type and body as written; while the broker is down it stays and goes once
// the broker is back; a return (nothing bound for its key) leaves it.
func TestRelayOnRabbitMQ(t *testing.T) {
	broker := brokerFixture.Start(t)
	pool := databaseFixture.Start(t)
	ctx := context.Background()
	const user, password = "skynotify_test", "skynotify-test-password"
	broker.AddUser(t, user, password, "^$", `^skynotify\.events$`, "^$")
	admin := broker.Admin(t)
	if err := admin.ExchangeDeclare("skynotify.events", "topic", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.QueueDeclare("core.erasure", true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	if err := admin.QueueBind("core.erasure", "skynotify.account.erasure_completed", "skynotify.events", false, nil); err != nil {
		t.Fatal(err)
	}
	config := events.Broker{Host: broker.Host, Port: broker.Port, Vhost: rabbitmq.Vhost, Username: user, Password: password, ConnectionName: "skynotify-backend"}
	publishing := events.NewPublishConnection(config)
	t.Cleanup(publishing.Close)
	publisher := events.NewPublisher(publishing, "skynotify.events", "skynotify")
	t.Cleanup(publisher.Close)
	o := created(t, pool, "skynotify_event_outbox")
	r := outbox.NewRelay(pool, o, publisher, outbox.RelayOptions{Logf: t.Logf})

	// get takes one message from core.erasure as the administrator.
	get := func() amqp.Delivery {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		ch := broker.Admin(t)
		for {
			d, ok, err := ch.Get("core.erasure", true)
			if err == nil && ok {
				return d
			}
			if err != nil {
				ch = broker.Admin(t) // a failed get closes the channel
			}
			if time.Now().After(deadline) {
				t.Fatalf("nothing arrived on core.erasure (%v)", err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	first := ids(1)[0]
	want := message(t, first)
	insert(t, pool, o, want)
	if taken, err := r.Pass(ctx); err != nil || taken != 1 || len(rows(t, pool, o)) != 0 {
		t.Fatalf("taken %d, %v, left %v", taken, err, rows(t, pool, o))
	}
	d := get()
	if d.MessageId != first || d.Type != want.Type || d.AppId != "skynotify" || d.RoutingKey != want.RoutingKey ||
		!bytes.Equal(d.Body, want.Body) || d.ContentType != events.CloudEventsContentType || d.DeliveryMode != amqp.Persistent {
		t.Fatalf("delivered %+v", d)
	}

	// The broker down: the row stays, its connection's failure on it.
	broker.Ctl(t, "stop_app")
	restarted := false
	t.Cleanup(func() {
		if !restarted {
			broker.Ctl(t, "start_app")
		}
	})
	down := ids(1)[0]
	insert(t, pool, o, message(t, down))
	if taken, err := r.Pass(ctx); err != nil || taken != 1 {
		t.Fatalf("taken %d, %v", taken, err)
	}
	if s := rows(t, pool, o)[down]; s.attempts != 1 || (s.lastError != "not_connected" && s.lastError != "closed" && s.lastError != "timeout") {
		t.Fatalf("while the broker is down: %+v", s)
	}
	broker.Ctl(t, "start_app")
	restarted = true
	broker.Ctl(t, "await_startup")
	// The queue back before the relay tries (a quorum queue elects its
	// leader after the start), and the row due now.
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, err := broker.Admin(t).QueueDeclarePassive("core.erasure", true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("core.erasure never came back")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if _, err := pool.Exec(ctx, `UPDATE skynotify_event_outbox SET next_attempt_at = clock_timestamp()`); err != nil {
		t.Fatal(err)
	}

	// Back up: the running relay redials and the row goes.
	runCtx, cancel := context.WithCancel(ctx)
	done := r.Run(runCtx)
	if d := get(); d.MessageId != down {
		t.Fatalf("after the restart: %q", d.MessageId)
	}
	deadline = time.Now().Add(60 * time.Second)
	for len(rows(t, pool, o)) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("left: %v", rows(t, pool, o))
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done

	// A key nothing is bound for: returned, the row stays.
	unbound := ids(1)[0]
	e := reply(unbound)
	e.RoutingKey = "skynotify.account.unbound"
	m, err := outbox.NewMessage(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	insert(t, pool, o, m)
	if _, err := r.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	if s := rows(t, pool, o)[unbound]; s.attempts != 1 || s.lastError != "returned" {
		t.Fatalf("returned row: %+v", s)
	}
}
