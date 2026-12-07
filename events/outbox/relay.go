// Bu dosya skylab-kulubu/core-backend@f195697d internal/coreevents/relay.go dosyasından uyarlanmıştır.

package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/internal/prom"
	"github.com/skylab-kulubu/skykit-go/internal/safetext"
	"go.opentelemetry.io/otel/trace"
)

// Publisher sends one message and says whether the broker confirmed it:
// *events.Publisher, which opens its connection and channel when it needs
// them, waits for the confirm and fails on a nack, a return, a blocked
// connection or no answer in time (events.PublishFailure names why).
// Publish must bound its own time: the relay calls it with a context that
// is never cancelled (a publish under way when the relay stops is finished),
// as events.Publisher does with events.ConfirmTimeout.
type Publisher interface {
	Publish(ctx context.Context, m events.Publishing) error
}

const (
	// DefaultPoll is how often a relay looks at the outbox without being
	// woken: other replicas' rows, and rows waiting for their next try.
	DefaultPoll = 2 * time.Second
	// DefaultBatch is how many rows one pass takes.
	DefaultBatch = 20
	// MinRetryWait is the wait after a first failure, before jitter.
	MinRetryWait = time.Second
	// MaxRetryWait is the longest wait, before jitter.
	MaxRetryWait = 5 * time.Minute
	// dbTimeout bounds each database write of a pass and its commit. They
	// run even when the relay is stopping: a confirmed row's delete is not
	// given up to the stop.
	dbTimeout = 5 * time.Second
)

// The relay's metric families, beside outboxmetrics' backlog families: one
// series per outbox (and failure reason), written from the start.
const (
	PublishedMetric       = "skylab_outbox_published_total"
	PublishFailuresMetric = "skylab_outbox_publish_failures_total"
)

// RetryWait is the wait, before jitter, after the attempts-th failure in a
// row: MinRetryWait doubling, at most MaxRetryWait.
func RetryWait(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	if attempts > 10 {
		return MaxRetryWait
	}
	return min(MinRetryWait<<(attempts-1), MaxRetryWait)
}

// jittered is d with equal jitter: between d/2 and d, so replicas and rows
// that failed together do not come back together.
func jittered(d time.Duration) time.Duration {
	half := d / 2
	return half + rand.N(half+1)
}

// connectionFailure is a failure of the connection or the channel, not of
// the message: the broker down or refusing, a resource alarm, no answer, the
// channel closed.
func connectionFailure(reason string) bool {
	switch reason {
	case "not_connected", "blocked", "closed", "timeout":
		return true
	}
	return false
}

// Relay publishes one outbox; one Relay per outbox in each replica. A pass
// takes the due rows with FOR UPDATE SKIP LOCKED (two replicas never take
// the same row), publishes them one at a time, oldest first, and, in the
// same transaction, deletes each one the broker confirmed and puts the
// others off.
//
// A refusal of one message (a nack, a return: nothing bound for its routing
// key) puts that row off by its own count of failures (RetryWait of
// attempt_count, jittered) and the pass goes on. A failure of the
// connection puts off the row it happened on and ends the pass, the rest of
// the batch untouched; the relay then waits as a whole (RetryWait of its
// failures in a row, jittered; reset by the next confirm) before it tries
// again, so an outage costs no row much longer a wait than the others. The
// row it happened on waits the relay's wait and its own on top: a failure
// that looks like the connection's but is the row's (a channel closed by a
// refused topic permission on its routing key) holds no other row up.
type Relay struct {
	db        *pgxpool.Pool
	outbox    Outbox
	publisher Publisher
	log       lineLogger
	poll      time.Duration
	batch     int
	wake      chan struct{}

	mu           sync.Mutex
	published    int64
	failures     map[string]int64
	connFailures int // connection failures in a row, reset by a confirm
}

// RelayOptions are a Relay's settings; zero values take the defaults.
type RelayOptions struct {
	// Poll is how often a pass runs without a Wake; 0 is DefaultPoll.
	Poll time.Duration
	// Batch is how many rows one pass takes; 0 is DefaultBatch.
	Batch int
	// Logger writes the relay's lines as slog records (the message is the
	// line's name: outbox_published; failures are warn): the outbox, the
	// row's id and type, a reason word; never the body. It takes the place
	// of Logf.
	Logger *slog.Logger
	// Logf writes the same lines as JSON text ({"event":"outbox_published",
	// ...}) when Logger is nil; nil logs nothing.
	Logf func(format string, args ...any)
}

// NewRelay publishes o, in db, through publisher.
func NewRelay(db *pgxpool.Pool, o Outbox, publisher Publisher, options RelayOptions) *Relay {
	r := &Relay{
		db: db, outbox: o, publisher: publisher, log: lineLogger{logger: options.Logger, logf: options.Logf},
		poll: options.Poll, batch: options.Batch, wake: make(chan struct{}, 1), failures: map[string]int64{},
	}
	if r.poll <= 0 {
		r.poll = DefaultPoll
	}
	if r.batch <= 0 {
		r.batch = DefaultBatch
	}
	return r
}

// Wake asks for a pass now: call it after the transaction that inserted
// rows committed. Waking before the commit is harmless but useless (the
// pass does not see the rows yet; the poll does later). While the relay
// waits out a connection failure a wake does not cut the wait short.
func (r *Relay) Wake() {
	if r == nil {
		return
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run makes passes until ctx ends: at once, when woken, every poll, at once
// again after a pass that took a full batch and published all of it, and
// after a connection failure only once the relay's wait is over. The
// channel closes when it stops; a publish under way when ctx ends is
// finished (within events.ConfirmTimeout) and its row deleted or put off.
func (r *Relay) Run(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(r.poll)
		defer ticker.Stop()
		for ctx.Err() == nil {
			result, err := r.pass(ctx)
			if err != nil && ctx.Err() == nil {
				r.log.line(ctx, slog.LevelWarn, "outbox_relay_failed", slog.String("outbox", r.outbox.name), slog.String("error", safetext.Error(err)))
			}
			if result.connWait > 0 {
				timer := time.NewTimer(result.connWait)
				select {
				case <-ctx.Done():
				case <-timer.C:
				}
				timer.Stop()
				continue
			}
			if err == nil && result.taken == r.batch && result.published == result.taken {
				continue
			}
			select {
			case <-ctx.Done():
			case <-ticker.C:
			case <-r.wake:
			}
		}
	}()
	return done
}

// Pass publishes the due rows of one batch and returns how many it took
// (published or put off). It ends early, without an error, at a connection
// failure or when ctx ends.
func (r *Relay) Pass(ctx context.Context) (int, error) {
	result, err := r.pass(ctx)
	return result.taken, err
}

type passResult struct {
	taken, published int
	connWait         time.Duration // > 0: the pass ended at a connection failure
}

type row struct {
	id       uuid.UUID
	key      string
	kind     string
	body     []byte
	created  time.Time
	attempts int
}

// exec runs one write of a pass within dbTimeout, ctx's end aside.
func exec(ctx context.Context, tx pgx.Tx, sql string, args ...any) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dbTimeout)
	defer cancel()
	_, err := tx.Exec(ctx, sql, args...)
	return err
}

func (r *Relay) pass(ctx context.Context) (passResult, error) {
	var result passResult
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return result, fmt.Errorf("outbox: %s: begin: %w", r.outbox.name, err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	table := r.outbox.ident()
	rows, err := tx.Query(ctx, fmt.Sprintf(`SELECT id, routing_key, type, body, created_at, attempt_count FROM %s
		WHERE next_attempt_at <= clock_timestamp()
		ORDER BY created_at, id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, table), r.batch)
	if err != nil {
		return result, fmt.Errorf("outbox: %s: read: %w", r.outbox.name, err)
	}
	var batch []row
	for rows.Next() {
		var x row
		if err := rows.Scan(&x.id, &x.key, &x.kind, &x.body, &x.created, &x.attempts); err != nil {
			rows.Close()
			return result, fmt.Errorf("outbox: %s: read: %w", r.outbox.name, err)
		}
		batch = append(batch, x)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return result, fmt.Errorf("outbox: %s: read: %w", r.outbox.name, err)
	}
	// A publish runs to its end even when ctx ends meanwhile (bounded by
	// events.ConfirmTimeout), so a message the broker took is not put off
	// as failed; and with no span: the row's body carries the trace of the
	// request that wrote it (Insert), not the relay's.
	publishCtx := trace.ContextWithSpanContext(context.WithoutCancel(ctx), trace.SpanContext{})
	var published []row
	var failed []string
	for _, x := range batch {
		if ctx.Err() != nil {
			break
		}
		err := r.publisher.Publish(publishCtx, events.Publishing{ID: x.id.String(), RoutingKey: x.key, Type: x.kind, Body: x.body, Time: x.created})
		result.taken++
		if err == nil {
			if err := exec(ctx, tx, fmt.Sprintf(`DELETE FROM %s WHERE id = $1`, table), x.id); err != nil {
				return passResult{}, fmt.Errorf("outbox: %s: delete: %w", r.outbox.name, err)
			}
			result.published++
			published = append(published, x)
			continue
		}
		reason := events.PublishFailure(err)
		failed = append(failed, reason)
		var wait time.Duration
		if connectionFailure(reason) {
			r.mu.Lock()
			if len(published) > 0 {
				r.connFailures = 0
			}
			r.connFailures++
			result.connWait = jittered(RetryWait(r.connFailures))
			r.mu.Unlock()
			// The row after the relay's wait, by its own count too: a
			// failure that is in fact the row's (a channel closed by a
			// refused permission on its key) does not make it the first
			// row taken after every wait, which would hold the outbox up.
			wait = result.connWait + jittered(RetryWait(x.attempts+1))
		} else {
			wait = jittered(RetryWait(x.attempts + 1))
		}
		if err := exec(ctx, tx, fmt.Sprintf(`UPDATE %s
			SET attempt_count = attempt_count + 1, next_attempt_at = clock_timestamp() + make_interval(secs => $2), last_error = $3
			WHERE id = $1`, table), x.id, wait.Seconds(), reason); err != nil {
			return passResult{}, fmt.Errorf("outbox: %s: put off: %w", r.outbox.name, err)
		}
		r.log.line(ctx, slog.LevelWarn, "outbox_publish_failed", slog.String("outbox", r.outbox.name),
			slog.String("id", x.id.String()), slog.String("type", x.kind), slog.String("reason", reason),
			slog.Int("attempts", x.attempts+1), slog.String("retry_in", wait.Round(time.Millisecond).String()))
		if result.connWait > 0 {
			// The broker or the channel, not this message: the rest
			// wait for the next pass, untouched.
			break
		}
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dbTimeout)
	defer cancel()
	if err := tx.Commit(commitCtx); err != nil {
		return passResult{}, fmt.Errorf("outbox: %s: commit: %w", r.outbox.name, err)
	}
	// Counted once committed: a pass whose transaction failed publishes
	// its rows again.
	r.mu.Lock()
	r.published += int64(len(published))
	for _, reason := range failed {
		r.failures[reason]++
	}
	if len(published) > 0 && result.connWait == 0 {
		r.connFailures = 0
	}
	r.mu.Unlock()
	for _, x := range published {
		r.log.line(ctx, slog.LevelInfo, "outbox_published", slog.String("outbox", r.outbox.name),
			slog.String("id", x.id.String()), slog.String("type", x.kind))
	}
	return result, nil
}

// Prometheus is the relay's counters (Prometheus of r alone).
func (r *Relay) Prometheus() string {
	if r == nil {
		return ""
	}
	return Prometheus(r)
}

// Prometheus is the counters of every relay of the process, each family
// written once: rows published (confirmed and deleted) and failed publishes
// by reason, every series from the start. The backlog (pending rows, the
// oldest one's age) is outboxmetrics' Gauges over Outbox.Source.
func Prometheus(relays ...*Relay) string {
	var list []*Relay
	for _, r := range relays {
		if r != nil {
			list = append(list, r)
		}
	}
	if len(list) == 0 {
		return ""
	}
	type counts struct {
		published int64
		failures  map[string]int64
	}
	snap := make([]counts, len(list))
	for i, r := range list {
		r.mu.Lock()
		snap[i] = counts{published: r.published, failures: map[string]int64{}}
		for k, v := range r.failures {
			snap[i].failures[k] = v
		}
		r.mu.Unlock()
	}
	var b strings.Builder
	prom.Family(&b, PublishedMetric, "counter", "Outbox rows the broker confirmed, deleted from the outbox.")
	for i, r := range list {
		prom.Sample(&b, PublishedMetric, snap[i].published, "outbox", r.outbox.name)
	}
	prom.Family(&b, PublishFailuresMetric, "counter", "Failed publishes of outbox rows, by reason; the row stays and is tried again.")
	for i, r := range list {
		for _, reason := range events.PublishFailures {
			prom.Sample(&b, PublishFailuresMetric, snap[i].failures[reason], "outbox", r.outbox.name, "reason", reason)
		}
	}
	return b.String()
}

// lineLogger writes the relay's lines as events' consumer does: to a
// *slog.Logger when the service gave one, else to a Printf-like func as one
// JSON object of text (level only above info), else nowhere; with the
// trace_id and span_id of ctx's span.
type lineLogger struct {
	logger *slog.Logger
	logf   func(format string, args ...any)
}

func (l lineLogger) line(ctx context.Context, level slog.Level, name string, attrs ...slog.Attr) {
	if l.logger == nil && l.logf == nil {
		return
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		attrs = append(attrs, slog.String("trace_id", sc.TraceID().String()))
		if !sc.IsRemote() {
			attrs = append(attrs, slog.String("span_id", sc.SpanID().String()))
		}
	}
	if l.logger != nil {
		l.logger.LogAttrs(ctx, level, name, attrs...)
		return
	}
	var b bytes.Buffer
	b.WriteString(`{"event":`)
	writeJSON(&b, name)
	if level > slog.LevelInfo {
		b.WriteString(`,"level":`)
		writeJSON(&b, strings.ToLower(level.String()))
	}
	for _, a := range attrs {
		b.WriteByte(',')
		writeJSON(&b, a.Key)
		b.WriteByte(':')
		writeJSON(&b, a.Value.Resolve().Any())
	}
	b.WriteByte('}')
	l.logf(strings.ReplaceAll(b.String(), "%", "%%"))
}

// writeJSON writes v as JSON without HTML escaping (a log line is not HTML).
func writeJSON(b *bytes.Buffer, v any) {
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		b.WriteString(`null`)
		return
	}
	b.Truncate(b.Len() - 1)
}
