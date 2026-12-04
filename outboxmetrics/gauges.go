// Bu dosya skylab-kulubu/core-backend@1e82b093 internal/outbox/gauges.go ve
// skylab-kulubu/skymail-backend@44085e6 internal/notices/metrics.go dosyalarından uyarlanmıştır.

package outboxmetrics

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/skylab-kulubu/skykit-go/internal/prom"
)

const (
	// DefaultRefreshInterval is how often Maintain is meant to read: core's
	// 30 seconds.
	DefaultRefreshInterval = 30 * time.Second
	// DefaultReadTimeout bounds one read of every outbox.
	DefaultReadTimeout = 5 * time.Second
)

// Reading is one outbox (and kind) as read: its pending rows and the
// earliest due time among those already due (nil: none is due; a row
// scheduled for later is pending but has no age).
type Reading struct {
	Outbox    string
	Kind      string
	Pending   int64
	OldestDue *time.Time
}

// Reader reads every outbox's backlog at now. PostgresReader is one.
type Reader func(ctx context.Context, now time.Time) ([]Reading, error)

// GaugeOptions are a Gauges' settings; zero values take the defaults.
type GaugeOptions struct {
	// Outboxes are written at 0 when a read has no row for them, in this
	// order, before any other outbox read; an outbox with NoAge has no
	// oldest-pending series.
	Outboxes []Outbox
	// Timeout bounds one read; 0 is DefaultReadTimeout.
	Timeout time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Gauges are the outboxes' backlog as last read. A failed read keeps the
// last values and counts in ReadErrorsMetric; LastReadMetric then grows
// old, which is how the watchdog sees stale gauges. Before the first good
// read the two backlog families are not written. A nil *Gauges writes
// nothing.
type Gauges struct {
	read     Reader
	outboxes []Outbox
	timeout  time.Duration
	now      func() time.Time

	mu         sync.Mutex
	readings   map[series]Reading
	readAt     time.Time
	readErrors int64
}

// NewGauges reads the backlog with read.
func NewGauges(read Reader, options GaugeOptions) *Gauges {
	g := &Gauges{read: read, outboxes: slices.Clone(options.Outboxes), timeout: options.Timeout, now: options.Now}
	if g.timeout <= 0 {
		g.timeout = DefaultReadTimeout
	}
	if g.now == nil {
		g.now = time.Now
	}
	return g
}

// Refresh reads every outbox once, within the timeout.
func (g *Gauges) Refresh(ctx context.Context) error {
	if g == nil {
		return nil
	}
	if g.read == nil {
		return errors.New("outbox gauges: no reader")
	}
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	now := g.now().UTC()
	readings, err := g.read(ctx, now)
	g.mu.Lock()
	defer g.mu.Unlock()
	if err != nil {
		g.readErrors++
		return fmt.Errorf("outbox gauges: %w", err)
	}
	g.readings = make(map[series]Reading, len(readings))
	for _, r := range readings {
		s := series{r.Outbox, r.Kind}
		if have, ok := g.readings[s]; ok {
			// Two rows for one series: their sum, and the earlier due time.
			r.Pending += have.Pending
			if have.OldestDue != nil && (r.OldestDue == nil || have.OldestDue.Before(*r.OldestDue)) {
				r.OldestDue = have.OldestDue
			}
		}
		g.readings[s] = r
	}
	g.readAt = now
	return nil
}

// Maintain refreshes g at once and every interval (DefaultRefreshInterval
// when 0 or less) until ctx is cancelled; onError (nil: none) hears of a
// failed read. The channel closes once it has stopped.
func (g *Gauges) Maintain(ctx context.Context, interval time.Duration, onError func(error)) <-chan struct{} {
	if interval <= 0 {
		interval = DefaultRefreshInterval
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if err := g.Refresh(ctx); err != nil && ctx.Err() == nil && onError != nil {
				onError(err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return done
}

// Prometheus is the backlog as last read (PendingMetric and
// OldestPendingMetric, from the first good read on), ReadErrorsMetric and
// LastReadMetric.
func (g *Gauges) Prometheus() string {
	if g == nil {
		return ""
	}
	g.mu.Lock()
	readings, readAt, readErrors := g.readings, g.readAt, g.readErrors
	g.mu.Unlock()
	var b strings.Builder
	if readings != nil {
		seen := make([]series, 0, len(readings))
		for s := range readings {
			seen = append(seen, s)
		}
		all := order(g.outboxes, seen)
		prom.Family(&b, PendingMetric, "gauge", "Rows of the outbox still to be delivered, scheduled ones included.")
		for _, s := range all {
			prom.Sample(&b, PendingMetric, readings[s].Pending, s.labels()...)
		}
		noAge := map[string]bool{}
		for _, o := range g.outboxes {
			if o.NoAge {
				noAge[o.Name] = true
			}
		}
		aged := slices.DeleteFunc(slices.Clone(all), func(s series) bool { return noAge[s.outbox] })
		if len(aged) > 0 {
			prom.Family(&b, OldestPendingMetric, "gauge",
				"Seconds the oldest pending row of the outbox has been due; 0 when none is due.")
			for _, s := range aged {
				var age int64
				if due := readings[s].OldestDue; due != nil {
					age = int64(max(readAt.Sub(*due), 0) / time.Second)
				}
				prom.Sample(&b, OldestPendingMetric, age, s.labels()...)
			}
		}
	}
	prom.Family(&b, ReadErrorsMetric, "counter", "Failed reads of the outbox gauges.")
	prom.Sample(&b, ReadErrorsMetric, readErrors)
	var last int64
	if !readAt.IsZero() {
		last = readAt.Unix()
	}
	prom.Family(&b, LastReadMetric, "gauge", "Unix time of the last good read of the outbox gauges; 0 before the first.")
	prom.Sample(&b, LastReadMetric, last)
	return b.String()
}
