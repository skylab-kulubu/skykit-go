// Package outboxmetrics is the skylab_outbox_* families every service
// writes for its outboxes (a table a worker delivers from to another
// service), so the watchdog reads them all alike: how many rows wait, how
// long the oldest has been due, and every delivery a worker gave up on
// (core-backend docs/outbox-metrics.md, the RabbitMQ conformance audit of
// 2026-12-04, S8).
//
//	skylab_outbox_pending{outbox[,kind]}                 gauge    rows still to be delivered
//	skylab_outbox_oldest_pending_seconds{outbox[,kind]}  gauge    how long the oldest pending row has been due; 0 when none is
//	skylab_outbox_given_up_total{outbox[,kind],reason}   counter  deliveries the worker gave up on
//	skylab_outbox_read_errors_total                      counter  failed reads of the two gauges
//	skylab_outbox_last_read_timestamp_seconds            gauge    Unix time of the last good read; 0 before the first
//
// The relay of events/outbox writes two more skylab_outbox_* families of
// its own (published rows, failed publishes by reason); it never gives up,
// so its outboxes have no given_up series' reasons.
//
// One name for one measure across services: the service is told apart by
// the scrape target, not by a label. Labels are table names, kind words and
// reasons only: never a person, an address, an id or a Group path. The kind
// label is there only for the outboxes that have kinds (one table holding
// several sorts of notice); a series without one has no kind label.
//
// Counters counts the give-ups of this process; Gauges reads the backlog
// from the database, on a timer (Maintain) or at each scrape (Refresh
// before Prometheus). A service writes both on its metrics route.
package outboxmetrics

import (
	"slices"
	"strings"
	"sync"

	"github.com/skylab-kulubu/skykit-go/internal/prom"
)

// The families.
const (
	PendingMetric       = "skylab_outbox_pending"
	OldestPendingMetric = "skylab_outbox_oldest_pending_seconds"
	GivenUpMetric       = "skylab_outbox_given_up_total"
	ReadErrorsMetric    = "skylab_outbox_read_errors_total"
	LastReadMetric      = "skylab_outbox_last_read_timestamp_seconds"
)

// Reason is why a worker gave up on a delivery it meant to make. Designed
// endings that are no failure (a preference or a kind off, nobody to write
// to, the thing deleted, superseded by a newer row, cancelled by a person)
// are not given up and not counted.
type Reason string

const (
	// Expired: the worker's age limit (or retry window) ran out before the
	// delivery went.
	Expired Reason = "expired"
	// Refused: the receiver refused it for good; the same request would be
	// refused again.
	Refused Reason = "refused"
)

// Outbox declares an outbox: its series are written from the start, at 0,
// so increase() sees the first give-up and a dashboard the first row.
type Outbox struct {
	// Name is the outbox label: the table's name.
	Name string
	// Kinds are its kinds, when one table holds several sorts of row; none
	// means its series have no kind label.
	Kinds []string
	// Reasons are the reasons its worker can give up for.
	Reasons []Reason
	// NoAge leaves its oldest-pending series out: its rows wait by design
	// (nothing delivers them in this deployment), so their age is no alarm.
	NoAge bool
}

// series is one outbox and kind ("" for none).
type series struct{ outbox, kind string }

// kinds is o's kinds, or the one "" of an outbox without any.
func (o Outbox) kinds() []string {
	if len(o.Kinds) == 0 {
		return []string{""}
	}
	return o.Kinds
}

// labels is a series' label pairs, then extra.
func (s series) labels(extra ...string) []string {
	out := []string{"outbox", s.outbox}
	if s.kind != "" {
		out = append(out, "kind", s.kind)
	}
	return append(out, extra...)
}

// order is the series of declared and of seen, in the order they are
// written: the declared outboxes in their order, each with its declared
// kinds and then any other kind seen, sorted; then the outboxes nobody
// declared, sorted, their kinds sorted.
func order(declared []Outbox, seen []series) []series {
	var out []series
	have := map[series]bool{}
	add := func(s series) {
		if !have[s] {
			have[s] = true
			out = append(out, s)
		}
	}
	sorted := slices.Clone(seen)
	slices.SortFunc(sorted, func(a, b series) int {
		if c := strings.Compare(a.outbox, b.outbox); c != 0 {
			return c
		}
		return strings.Compare(a.kind, b.kind)
	})
	isDeclared := map[string]bool{}
	for _, o := range declared {
		isDeclared[o.Name] = true
		for _, kind := range o.kinds() {
			add(series{o.Name, kind})
		}
		for _, s := range sorted {
			if s.outbox == o.Name {
				add(s)
			}
		}
	}
	for _, s := range sorted {
		if !isDeclared[s.outbox] {
			add(s)
		}
	}
	return out
}

type givenKey struct {
	series
	reason Reason
}

// Counters are the give-ups of this process: each replica counts the rows
// its own workers gave up on, and a restart starts from 0 (read with
// increase() per instance, or sum the instances). A nil *Counters counts
// nothing and writes nothing.
type Counters struct {
	outboxes []Outbox

	mu sync.Mutex
	n  map[givenKey]int64
}

// NewCounters counts the give-ups of outboxes, each declared series written
// at 0 from the start. An outbox nobody declared is still counted when it
// gives up: a count is never lost.
func NewCounters(outboxes ...Outbox) *Counters {
	return &Counters{outboxes: slices.Clone(outboxes), n: map[givenKey]int64{}}
}

// GaveUp counts n deliveries of outbox (and kind, "" for none) that its
// worker gave up on for reason. A delivery is what one request would have
// carried: a row, one recipient of a row sent to many, or the rows gathered
// into one mail. n of 0 or less counts nothing.
func (c *Counters) GaveUp(outbox, kind string, reason Reason, n int) {
	if c == nil || n <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n[givenKey{series{outbox, kind}, reason}] += int64(n)
}

// GivenUp is the count of outbox, kind and reason so far.
func (c *Counters) GivenUp(outbox, kind string, reason Reason) int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[givenKey{series{outbox, kind}, reason}]
}

// Prometheus is GivenUpMetric: the declared series in their order (each
// outbox's kinds, each kind's reasons), then any other one counted, sorted.
func (c *Counters) Prometheus() string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var keys []givenKey
	have := map[givenKey]bool{}
	for _, o := range c.outboxes {
		for _, kind := range o.kinds() {
			for _, r := range o.Reasons {
				k := givenKey{series{o.Name, kind}, r}
				if !have[k] {
					have[k] = true
					keys = append(keys, k)
				}
			}
		}
	}
	var rest []givenKey
	for k := range c.n {
		if !have[k] {
			rest = append(rest, k)
		}
	}
	slices.SortFunc(rest, func(a, b givenKey) int {
		if c := strings.Compare(a.outbox, b.outbox); c != 0 {
			return c
		}
		if c := strings.Compare(a.kind, b.kind); c != 0 {
			return c
		}
		return strings.Compare(string(a.reason), string(b.reason))
	})
	keys = append(keys, rest...)
	var b strings.Builder
	prom.Family(&b, GivenUpMetric, "counter",
		"Deliveries a worker of this process gave up on, by outbox and reason (expired: not delivered in time; refused: refused for good).")
	for _, k := range keys {
		prom.Sample(&b, GivenUpMetric, c.n[k], k.labels("reason", string(k.reason))...)
	}
	return b.String()
}
