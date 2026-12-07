// Bu dosya skylab-kulubu/core-backend@1e82b093 ve skylab-kulubu/skynotify-backend@de5251439eeb
// internal/health/readiness.go dosyalarından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

// Package health answers whether a service's task should be given traffic
// (its readiness route, the container's health check) and lets shutdown
// take it out of rotation before it stops.
//
// Readiness is the process and its own database, nothing else: Keycloak, a
// mail relay or another service being down fails only the requests that
// need them, the same on every task, so taking tasks out (or letting Swarm
// restart them) for those would turn a partial outage into a whole one.
// Migrations are done by construction: a service starts listening only
// after they have run.
//
// The route itself is the service's: it calls Check, answers 503 with
// Cache-Control: no-store and Retry-After: 1 on an error and 204 otherwise,
// and may check more (core's account access gate) beside it.
package health

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/skylab-kulubu/skykit-go/internal/prom"
	"github.com/skylab-kulubu/skykit-go/internal/safetext"
)

// Database is what readiness pings: the service's own PostgreSQL
// (*pgxpool.Pool, *pgx.Conn and *sql.DB's PingContext through a wrapper).
type Database interface {
	Ping(context.Context) error
}

const (
	// DefaultPingTimeout bounds one ping, and so the wait of every caller
	// (a caller arriving while a ping runs takes its answer). It stays
	// under the health check's own timeout (the healthcheck commands wait
	// 3 s, Swarm 5 s).
	DefaultPingTimeout = 2 * time.Second
	// DefaultMaxAge is how long an answer is reused. The readiness route
	// is public, so however often it is asked the database is pinged at
	// most once in this time.
	DefaultMaxAge = time.Second
)

// FailuresMetric is the family Prometheus writes: the database pings that
// failed.
const FailuresMetric = "skylab_readiness_database_failures_total"

// ErrDraining is readiness from the moment shutdown began.
var ErrDraining = errors.New("health: shutting down")

// Options are a Readiness's settings; zero values take the defaults.
type Options struct {
	PingTimeout time.Duration
	MaxAge      time.Duration
	Now         func() time.Time
	// Logger says when the database stops answering (warn, with the
	// error, its PostgreSQL message, e-mail and IPv4 addresses masked) and when it is back (info), once each, as slog records with
	// the context of the Check that saw it. It takes the place of Logf.
	Logger *slog.Logger
	// Logf says the same as text when Logger is nil. Nil logs nothing.
	Logf func(format string, args ...any)
}

// Readiness answers whether the task should get traffic.
type Readiness struct {
	db       Database
	timeout  time.Duration
	maxAge   time.Duration
	now      func() time.Time
	logger   *slog.Logger
	logf     func(format string, args ...any)
	draining atomic.Bool
	failures atomic.Uint64

	mu       sync.Mutex
	checked  time.Time
	last     error
	failing  bool
	inflight *ping
}

// ping is one ping in flight; done closes when err is its answer.
type ping struct {
	done chan struct{}
	err  error
}

// NewReadiness builds readiness over db. A nil db answers from draining
// alone.
func NewReadiness(db Database, options Options) *Readiness {
	r := &Readiness{
		db: db, timeout: options.PingTimeout, maxAge: options.MaxAge, now: options.Now, logger: options.Logger, logf: options.Logf,
	}
	if r.timeout <= 0 {
		r.timeout = DefaultPingTimeout
	}
	if r.maxAge <= 0 {
		r.maxAge = DefaultMaxAge
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.logf == nil {
		r.logf = func(string, ...any) {}
	}
	return r
}

// Drain takes the task out: from now on Check answers ErrDraining. Shutdown
// calls it first, before it stops taking connections.
func (r *Readiness) Drain() {
	if r != nil {
		r.draining.Store(true)
	}
}

// Draining reports whether Drain was called.
func (r *Readiness) Draining() bool { return r != nil && r.draining.Load() }

// Check answers nil when the task should get traffic. A nil Readiness is
// always ready.
func (r *Readiness) Check(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if r.draining.Load() {
		return ErrDraining
	}
	if r.db == nil {
		return nil
	}
	r.mu.Lock()
	if !r.checked.IsZero() && r.now().Sub(r.checked) < r.maxAge {
		err := r.last
		r.mu.Unlock()
		return err
	}
	// One ping at a time, and every caller arriving while it runs takes
	// its answer: callers never queue for pings of their own (with a
	// database slower than the max age they would, each waiting for all
	// before it, past the health check's timeout).
	if p := r.inflight; p != nil {
		r.mu.Unlock()
		timer := time.NewTimer(r.timeout)
		defer timer.Stop()
		select {
		case <-p.done:
			return p.err
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			// Not reached while pings keep to their timeout; a bound all
			// the same.
			return fmt.Errorf("health: database: no answer within %s", r.timeout)
		}
	}
	p := &ping{done: make(chan struct{})}
	r.inflight = p
	r.mu.Unlock()

	// The answer is kept for the next callers, so it must not be this
	// caller's having hung up.
	pingCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.timeout)
	err := r.db.Ping(pingCtx)
	cancel()
	if err != nil {
		err = fmt.Errorf("health: database: %w", err)
		r.failures.Add(1)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case err != nil && !r.failing && r.logger != nil:
		r.logger.LogAttrs(ctx, slog.LevelWarn, "readiness: not ready, the database does not answer", slog.String("error", safetext.Error(err)))
	case err != nil && !r.failing:
		r.logf("readiness: not ready, the database does not answer: %s", safetext.Error(err))
	case err == nil && r.failing && r.logger != nil:
		r.logger.LogAttrs(ctx, slog.LevelInfo, "readiness: ready again, the database answers")
	case err == nil && r.failing:
		r.logf("readiness: ready again, the database answers")
	}
	// The answer's age counts from when the ping answered: a ping slower
	// than the max age is still an answer for the callers after it.
	r.checked, r.last, r.failing = r.now(), err, err != nil
	r.inflight = nil
	p.err = err
	close(p.done)
	return err
}

// Failures is how many database pings failed: each failed ping once,
// however many callers took its answer.
func (r *Readiness) Failures() uint64 {
	if r == nil {
		return 0
	}
	return r.failures.Load()
}

// Prometheus is the metrics route's text (FailuresMetric); a nil Readiness
// has none.
func (r *Readiness) Prometheus() string {
	if r == nil {
		return ""
	}
	var b strings.Builder
	prom.Family(&b, FailuresMetric, "counter", "Readiness pings of the service's database that failed.")
	prom.Sample(&b, FailuresMetric, int64(r.failures.Load()))
	return b.String()
}
