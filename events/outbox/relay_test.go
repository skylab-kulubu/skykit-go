package outbox_test

import (
	"bytes"
	"context"
	"fmt"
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

// message is a reply as SkyNotify writes one (ADR-0106).
func message(id string) outbox.Message {
	return outbox.Message{
		ID: id, RoutingKey: "skynotify.account.erasure_completed",
		Type: "com.yildizskylab.skynotify.account.erasure_completed",
		Body: []byte(`{"specversion":"1.0","id":"` + id + `"}`),
	}
}

// insert writes ms in one committed transaction and says which went in.
func insert(t *testing.T, pool *pgxpool.Pool, o outbox.Outbox, ms ...outbox.Message) []bool {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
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

type state struct {
	attempts  int
	lastError string
	due       bool
}

// rows is the outbox's rows by id.
func rows(t *testing.T, pool *pgxpool.Pool, o outbox.Outbox) map[string]state {
	t.Helper()
	r, err := pool.Query(context.Background(), fmt.Sprintf(
		`SELECT id::text, attempt_count, coalesce(last_error, ''), next_attempt_at <= clock_timestamp() FROM %s`, o.Table()))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	out := map[string]state{}
	for r.Next() {
		var id string
		var s state
		if err := r.Scan(&id, &s.attempts, &s.lastError, &s.due); err != nil {
			t.Fatal(err)
		}
		out[id] = s
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// fake is a Publisher whose answer per message id is set by the test.
type fake struct {
	mu        sync.Mutex
	fail      map[string]error
	published []string
	hold      chan struct{} // when set, Publish waits on it (and says so on entered)
	entered   chan struct{}
}

func (f *fake) Publish(ctx context.Context, m events.Publishing) error {
	if f.hold != nil {
		f.entered <- struct{}{}
		<-f.hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail[m.ID]; err != nil {
		return err
	}
	f.published = append(f.published, m.ID)
	return nil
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
		if inserted, err := o.Insert(ctx, tx, message(id[0])); err != nil || !inserted {
			t.Fatalf("%v %v", inserted, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if n := len(rows(t, pool, o)); n != 0 {
			t.Fatalf("%d rows after a rollback", n)
		}
		if got := insert(t, pool, o, message(id[1]), message(id[1])); !got[0] || got[1] {
			t.Fatalf("the same id twice in one transaction: %v", got)
		}
		if got := insert(t, pool, o, message(id[1])); got[0] {
			t.Fatal("the same id in a later transaction went in again")
		}
		if n := len(rows(t, pool, o)); n != 1 {
			t.Fatalf("%d rows, want 1", n)
		}
	})

	t.Run("a pass deletes the confirmed and puts the others off", func(t *testing.T) {
		o := created(t, pool, "pass_outbox")
		id := ids(5)
		f := &fake{fail: map[string]error{
			id[1]: fmt.Errorf("publish: %w", events.ErrReturned),
			id[3]: fmt.Errorf("%w: dial: connection refused", events.ErrNotConnected),
			id[4]: fmt.Errorf("%w: dial: connection refused", events.ErrNotConnected),
		}}
		var logs bytes.Buffer
		var logMu sync.Mutex
		r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{Logf: func(format string, args ...any) {
			logMu.Lock()
			defer logMu.Unlock()
			fmt.Fprintf(&logs, format+"\n", args...)
		}})
		// A return is the one message's: the next ones still go.
		insert(t, pool, o, message(id[0]), message(id[1]), message(id[2]))
		taken, err := r.Pass(ctx)
		if err != nil || taken != 3 {
			t.Fatalf("taken %d, %v", taken, err)
		}
		got := rows(t, pool, o)
		if len(got) != 1 || got[id[1]].attempts != 1 || got[id[1]].lastError != "returned" || got[id[1]].due {
			t.Fatalf("after the pass: %+v", got)
		}
		if strings.Join(f.published, ",") != id[0]+","+id[2] {
			t.Fatalf("published %v", f.published)
		}
		// Not due again for a second: the next pass takes nothing.
		if taken, err := r.Pass(ctx); err != nil || taken != 0 {
			t.Fatalf("taken %d, %v", taken, err)
		}
		// The returned row out of the way for the rest (slow runners).
		if _, err := pool.Exec(ctx, `UPDATE pass_outbox SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE id = $1`, id[1]); err != nil {
			t.Fatal(err)
		}
		// The connection, not the message: the rest of the batch waits
		// untouched.
		insert(t, pool, o, message(id[3]), message(id[4]))
		if taken, err := r.Pass(ctx); err != nil || taken != 1 {
			t.Fatalf("taken %d, %v", taken, err)
		}
		got = rows(t, pool, o)
		if got[id[3]].attempts != 1 || got[id[3]].lastError != "not_connected" || got[id[3]].due {
			t.Fatalf("the failed row: %+v", got[id[3]])
		}
		if got[id[4]].attempts != 0 || got[id[4]].lastError != "" || !got[id[4]].due {
			t.Fatalf("the untouched row: %+v", got[id[4]])
		}
		// The wait grows with each failure (1 s, then 2 s).
		if _, err := pool.Exec(ctx, `UPDATE pass_outbox SET next_attempt_at = clock_timestamp() WHERE id = $1`, id[3]); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Pass(ctx); err != nil {
			t.Fatal(err)
		}
		var wait float64
		if err := pool.QueryRow(ctx, `SELECT extract(epoch FROM next_attempt_at - clock_timestamp()) FROM pass_outbox WHERE id = $1`, id[3]).Scan(&wait); err != nil {
			t.Fatal(err)
		}
		if got := rows(t, pool, o)[id[3]]; got.attempts != 2 || wait < 1.5 || wait > 2.1 {
			t.Fatalf("second failure: %+v, next in %.2fs", got, wait)
		}
		metrics := r.Prometheus()
		for _, want := range []string{
			`skylab_outbox_published_total{outbox="pass_outbox"} 2`,
			`skylab_outbox_publish_failures_total{outbox="pass_outbox",reason="returned"} 1`,
			`skylab_outbox_publish_failures_total{outbox="pass_outbox",reason="not_connected"} 2`,
		} {
			if !strings.Contains(metrics, want+"\n") {
				t.Errorf("lacks %q:\n%s", want, metrics)
			}
		}
		// The backlog through outboxmetrics: three rows still to go.
		sql, err := outboxmetrics.Query([]outboxmetrics.Source{o.Source()})
		if err != nil {
			t.Fatal(err)
		}
		gauges := outboxmetrics.NewGauges(outboxmetrics.PostgresReader(pool, sql), outboxmetrics.GaugeOptions{Outboxes: []outboxmetrics.Outbox{o.Metric()}})
		if err := gauges.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		if g := gauges.Prometheus(); !strings.Contains(g, `skylab_outbox_pending{outbox="pass_outbox"} 3`+"\n") ||
			!strings.Contains(g, `skylab_outbox_oldest_pending_seconds{outbox="pass_outbox"}`) {
			t.Fatalf("gauges:\n%s", g)
		}
		// The log has ids, types and reasons, never a body.
		logMu.Lock()
		defer logMu.Unlock()
		if !strings.Contains(logs.String(), `"reason":"returned"`) || !strings.Contains(logs.String(), `"event":"outbox_published"`) ||
			strings.Contains(logs.String(), "specversion") {
			t.Fatalf("log:\n%s", logs.String())
		}
	})

	t.Run("two relays never take the same row", func(t *testing.T) {
		o := created(t, pool, "skip_outbox")
		id := ids(2)
		insert(t, pool, o, message(id[0]), message(id[1]))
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
		if len(held.published) != 2 || len(other.published) != 0 || len(rows(t, pool, o)) != 0 {
			t.Fatalf("first %v, second %v, left %v", held.published, other.published, rows(t, pool, o))
		}
	})

	t.Run("run publishes on wake and stops with its context", func(t *testing.T) {
		o := created(t, pool, "run_outbox")
		f := &fake{}
		r := outbox.NewRelay(pool, o, f, outbox.RelayOptions{Poll: time.Hour, Batch: 2})
		runCtx, cancel := context.WithCancel(ctx)
		done := r.Run(runCtx)
		// Five rows: the full batches go one after another without a wake.
		insert(t, pool, o, message(ids(1)[0]), message(ids(1)[0]), message(ids(1)[0]), message(ids(1)[0]), message(ids(1)[0]))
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
		ch := broker.Admin(t)
		deadline := time.Now().Add(30 * time.Second)
		for {
			d, ok, err := ch.Get("core.erasure", true)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				return d
			}
			if time.Now().After(deadline) {
				t.Fatal("nothing arrived on core.erasure")
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	first := ids(1)[0]
	insert(t, pool, o, message(first))
	if taken, err := r.Pass(ctx); err != nil || taken != 1 || len(rows(t, pool, o)) != 0 {
		t.Fatalf("taken %d, %v, left %v", taken, err, rows(t, pool, o))
	}
	d := get()
	want := message(first)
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
	insert(t, pool, o, message(down))
	if taken, err := r.Pass(ctx); err != nil || taken != 1 {
		t.Fatalf("taken %d, %v", taken, err)
	}
	if s := rows(t, pool, o)[down]; s.attempts != 1 || (s.lastError != "not_connected" && s.lastError != "closed" && s.lastError != "timeout") {
		t.Fatalf("while the broker is down: %+v", s)
	}
	broker.Ctl(t, "start_app")
	restarted = true
	broker.Ctl(t, "await_startup")

	// Back up: the running relay redials and the row goes.
	runCtx, cancel := context.WithCancel(ctx)
	done := r.Run(runCtx)
	if d := get(); d.MessageId != down {
		t.Fatalf("after the restart: %q", d.MessageId)
	}
	deadline := time.Now().Add(30 * time.Second)
	for len(rows(t, pool, o)) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("left: %v", rows(t, pool, o))
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done

	// A key nothing is bound for: returned, the row stays.
	unbound := message(ids(1)[0])
	unbound.RoutingKey = "skynotify.account.unbound"
	insert(t, pool, o, unbound)
	if _, err := r.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	if s := rows(t, pool, o)[unbound.ID]; s.attempts != 1 || s.lastError != "returned" {
		t.Fatalf("returned row: %+v", s)
	}
}
