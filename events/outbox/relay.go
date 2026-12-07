// Bu dosya skylab-kulubu/core-backend@f195697d internal/coreevents/relay.go dosyasından uyarlanmıştır.

package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/internal/prom"
)

// Publisher sends one message and says whether the broker confirmed it:
// *events.Publisher, which opens its connection and channel when it needs
// them, waits for the confirm and fails on a nack, a return, a blocked
// connection or no answer in time (events.PublishFailure names why).
type Publisher interface {
	Publish(ctx context.Context, m events.Publishing) error
}

const (
	// DefaultPoll is how often a relay looks at the outbox without being
	// woken: other replicas' rows, and rows waiting for their next try.
	DefaultPoll = 2 * time.Second
	// DefaultBatch is how many rows one pass takes.
	DefaultBatch = 20
	// MinRetryWait is the wait after a row's first failed publish.
	MinRetryWait = time.Second
	// MaxRetryWait is the longest wait before a row is tried again.
	MaxRetryWait = 5 * time.Minute
	// commitTimeout bounds the transaction's end after a pass, which runs
	// even when the relay is stopping: the deletes of what the broker
	// confirmed should not be lost to the stop.
	commitTimeout = 5 * time.Second
)

// The relay's metric families, beside outboxmetrics' backlog families:
// one series per outbox (and failure reason), written from the start.
const (
	PublishedMetric       = "skylab_outbox_published_total"
	PublishFailuresMetric = "skylab_outbox_publish_failures_total"
)

// RetryWait is the wait before a row's next try after its attempts-th
// failed publish: MinRetryWait doubling, at most MaxRetryWait.
func RetryWait(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	if attempts > 10 {
		return MaxRetryWait
	}
	return min(MinRetryWait<<(attempts-1), MaxRetryWait)
}

// Relay publishes one outbox. Every replica runs one: a pass takes the due
// rows with FOR UPDATE SKIP LOCKED (two replicas never take the same row),
// publishes them one at a time, oldest first, and, in the same transaction,
// deletes each one the broker confirmed and puts the others off. A failure
// of the connection (none could be opened, the broker blocks it, no answer
// in time, the channel closed) puts its row off and leaves the rest of the
// batch untouched for the next pass; a refusal of one message (a nack, a
// return: nothing bound for its routing key) puts only that row off.
type Relay struct {
	db        *pgxpool.Pool
	outbox    Outbox
	publisher Publisher
	logf      func(string, ...any)
	poll      time.Duration
	batch     int
	wake      chan struct{}

	mu        sync.Mutex
	published int64
	failures  map[string]int64
}

// RelayOptions are a Relay's settings; zero values take the defaults.
type RelayOptions struct {
	// Poll is how often a pass runs without a Wake; 0 is DefaultPoll.
	Poll time.Duration
	// Batch is how many rows one pass takes; 0 is DefaultBatch.
	Batch int
	// Logf writes one JSON line per publish and failure: the outbox, the
	// row's id and type, a reason word; never the body.
	Logf func(format string, args ...any)
}

// NewRelay publishes o, in db, through publisher.
func NewRelay(db *pgxpool.Pool, o Outbox, publisher Publisher, options RelayOptions) *Relay {
	r := &Relay{
		db: db, outbox: o, publisher: publisher, logf: options.Logf, poll: options.Poll, batch: options.Batch,
		wake: make(chan struct{}, 1), failures: map[string]int64{},
	}
	if r.poll <= 0 {
		r.poll = DefaultPoll
	}
	if r.batch <= 0 {
		r.batch = DefaultBatch
	}
	if r.logf == nil {
		r.logf = func(string, ...any) {}
	}
	return r
}

// Wake asks for a pass now: call it after the transaction that inserted
// rows committed. Waking before the commit is harmless but useless (the
// pass does not see the rows yet; the poll does later).
func (r *Relay) Wake() {
	if r == nil {
		return
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run makes passes until ctx ends: at once, when woken, every poll, and
// again at once after a pass that took a full batch and published all of
// it. The channel closes when it stops.
func (r *Relay) Run(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(r.poll)
		defer ticker.Stop()
		for ctx.Err() == nil {
			result, err := r.pass(ctx)
			if err != nil && ctx.Err() == nil {
				r.log("outbox_relay_failed", "warn", map[string]any{"error": err.Error()})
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
// (published or put off).
func (r *Relay) Pass(ctx context.Context) (int, error) {
	result, err := r.pass(ctx)
	return result.taken, err
}

type passResult struct{ taken, published int }

type row struct {
	id       uuid.UUID
	key      string
	kind     string
	body     []byte
	created  time.Time
	attempts int
}

func (r *Relay) pass(ctx context.Context) (passResult, error) {
	var result passResult
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return result, fmt.Errorf("outbox: %s: begin: %w", r.outbox.name, err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	rows, err := tx.Query(ctx, fmt.Sprintf(`SELECT id, routing_key, type, body, created_at, attempt_count FROM %s
		WHERE next_attempt_at <= clock_timestamp()
		ORDER BY created_at, id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, r.outbox.table), r.batch)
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
	// The database writes after a publish, and the commit, run even when
	// ctx ends meanwhile: a confirmed row's delete is not given up.
	dbctx := context.WithoutCancel(ctx)
	var published, failed []string
	for _, x := range batch {
		if ctx.Err() != nil {
			break
		}
		err := r.publisher.Publish(ctx, events.Publishing{ID: x.id.String(), RoutingKey: x.key, Type: x.kind, Body: x.body, Time: x.created})
		result.taken++
		if err == nil {
			if _, err := tx.Exec(dbctx, fmt.Sprintf(`DELETE FROM %s WHERE id = $1`, r.outbox.table), x.id); err != nil {
				return passResult{}, fmt.Errorf("outbox: %s: delete: %w", r.outbox.name, err)
			}
			result.published++
			published = append(published, x.id.String())
			continue
		}
		reason := events.PublishFailure(err)
		wait := RetryWait(x.attempts + 1)
		if _, err := tx.Exec(dbctx, fmt.Sprintf(`UPDATE %s
			SET attempt_count = attempt_count + 1, next_attempt_at = clock_timestamp() + make_interval(secs => $2), last_error = $3
			WHERE id = $1`, r.outbox.table), x.id, wait.Seconds(), reason); err != nil {
			return passResult{}, fmt.Errorf("outbox: %s: put off: %w", r.outbox.name, err)
		}
		failed = append(failed, reason)
		r.log("outbox_publish_failed", "warn", map[string]any{
			"id": x.id.String(), "type": x.kind, "reason": reason, "attempts": x.attempts + 1, "retry_in": wait.String(),
		})
		if reason == "not_connected" || reason == "blocked" || reason == "closed" || reason == "timeout" {
			// The broker or the channel, not this message: the rest
			// wait for the next pass, untouched.
			break
		}
	}
	commitCtx, cancel := context.WithTimeout(dbctx, commitTimeout)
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
	r.mu.Unlock()
	for _, id := range published {
		r.log("outbox_published", "info", map[string]any{"id": id})
	}
	return result, nil
}

// log writes one JSON line: the event, its level, the outbox and fields
// (ids, types and reason words only).
func (r *Relay) log(event, level string, fields map[string]any) {
	line := map[string]any{"event": event, "level": level, "outbox": r.outbox.name}
	for k, v := range fields {
		line[k] = v
	}
	b, err := json.Marshal(line)
	if err != nil {
		return
	}
	r.logf("%s", b)
}

// Prometheus is the relay's counters: rows published (confirmed and
// deleted) and failed publishes by reason, every reason written from the
// start. The backlog (pending rows, the oldest one's age) is
// outboxmetrics' Gauges over Outbox.Source.
func (r *Relay) Prometheus() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	prom.Family(&b, PublishedMetric, "counter", "Outbox rows the broker confirmed, deleted from the outbox.")
	prom.Sample(&b, PublishedMetric, r.published, "outbox", r.outbox.name)
	prom.Family(&b, PublishFailuresMetric, "counter", "Failed publishes of outbox rows, by reason; the row stays and is tried again.")
	for _, reason := range events.PublishFailures {
		prom.Sample(&b, PublishFailuresMetric, r.failures[reason], "outbox", r.outbox.name, "reason", reason)
	}
	return b.String()
}
