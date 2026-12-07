// Bu dosya skylab-kulubu/core-backend@8ca61f96 internal/events/retention.go dosyasından taşınmıştır.

package events

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"
)

// RecordRetention is how long a consumed event's record is kept (ADR-0071):
// longer than a publisher's outbox (7 days) and a DLQ (14 days) can hand the
// same event over again.
const RecordRetention = 30 * 24 * time.Hour

// RetentionInterval is how often the cleanup runs.
const RetentionInterval = time.Hour

// Retention deletes the records older than RecordRetention, hourly. It runs
// whether or not the consumer is on: records left from a time it was on still
// go on time.
type Retention struct {
	store    Store
	interval time.Duration
	now      func() time.Time
	log      lineLogger

	deleted  atomic.Int64
	failures atomic.Int64
}

// NewRetention builds the cleanup; logf (JSON text lines) may be nil.
// SetLogger gives it a slog logger instead.
func NewRetention(store Store, logf func(string, ...any)) *Retention {
	return &Retention{store: store, interval: RetentionInterval, now: time.Now, log: lineLogger{logf: logf}}
}

// SetLogger has the cleanup write its lines to logger as slog records (as
// Options.Logger does for the consumer) rather than to logf. Call it before
// Run.
func (r *Retention) SetLogger(logger *slog.Logger) {
	r.log.logger = logger
}

// Run cleans up at once and then every interval until ctx ends; the channel
// closes when it has stopped.
func (r *Retention) Run(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()
		for {
			r.Once(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return done
}

// Once runs one cleanup.
func (r *Retention) Once(ctx context.Context) {
	n, err := r.store.DeleteBefore(ctx, r.now().Add(-RecordRetention))
	r.deleted.Add(n)
	if err != nil && ctx.Err() == nil {
		r.failures.Add(1)
		r.log.line(ctx, slog.LevelWarn, "events_record_cleanup_failed", slog.Int64("deleted", n), slog.String("error", err.Error()))
	}
}

// Prometheus is the cleanup's counters.
func (r *Retention) Prometheus() string {
	if r == nil {
		return ""
	}
	return fmt.Sprintf("# TYPE skylab_events_records_deleted_total counter\nskylab_events_records_deleted_total %d\n"+
		"# TYPE skylab_events_record_cleanup_failures_total counter\nskylab_events_record_cleanup_failures_total %d\n",
		r.deleted.Load(), r.failures.Load())
}
