package outboxmetrics_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/skylab-kulubu/skykit-go/outboxmetrics"
)

var expiredOrRefused = []outboxmetrics.Reason{outboxmetrics.Expired, outboxmetrics.Refused}

// core's shape: outboxes without kinds.
var coreLike = []outboxmetrics.Outbox{
	{Name: "ticket_notifications", Reasons: expiredOrRefused},
	{Name: "news_publications", Reasons: []outboxmetrics.Reason{outboxmetrics.Refused}},
	{Name: "media_cdn_purges", Reasons: expiredOrRefused},
}

// SkyMail's shape: one table, several kinds.
var skymailLike = []outboxmetrics.Outbox{
	{Name: "address_notices", Kinds: []string{"active", "released", "digest"}, Reasons: expiredOrRefused},
}

func contains(t *testing.T, text string, lines ...string) {
	t.Helper()
	for _, line := range lines {
		if !strings.Contains(text, line+"\n") {
			t.Fatalf("missing %q in\n%s", line, text)
		}
	}
}

// Every declared outbox and reason shows at 0 before anything is given up,
// so increase() works from the first scrape.
func TestGivenUpIsDeclaredAtZero(t *testing.T) {
	t.Parallel()
	text := outboxmetrics.NewCounters(coreLike...).Prometheus()
	contains(t, text,
		"# TYPE skylab_outbox_given_up_total counter",
		`skylab_outbox_given_up_total{outbox="ticket_notifications",reason="expired"} 0`,
		`skylab_outbox_given_up_total{outbox="ticket_notifications",reason="refused"} 0`,
		`skylab_outbox_given_up_total{outbox="news_publications",reason="refused"} 0`,
		`skylab_outbox_given_up_total{outbox="media_cdn_purges",reason="refused"} 0`,
	)
	if strings.Contains(text, `outbox="news_publications",reason="expired"`) {
		t.Fatalf("a reason the outbox does not give up for:\n%s", text)
	}
	if strings.Index(text, "ticket_notifications") > strings.Index(text, "news_publications") {
		t.Fatalf("not in the declared order:\n%s", text)
	}
}

func TestGaveUpCounts(t *testing.T) {
	t.Parallel()
	c := outboxmetrics.NewCounters(coreLike...)
	c.GaveUp("ticket_notifications", "", outboxmetrics.Expired, 2)
	c.GaveUp("ticket_notifications", "", outboxmetrics.Expired, 1)
	c.GaveUp("ticket_notifications", "", outboxmetrics.Refused, 0)
	c.GaveUp("ticket_notifications", "", outboxmetrics.Refused, -4)
	c.GaveUp("media_cdn_purges", "", outboxmetrics.Refused, 3)
	contains(t, c.Prometheus(),
		`skylab_outbox_given_up_total{outbox="ticket_notifications",reason="expired"} 3`,
		`skylab_outbox_given_up_total{outbox="ticket_notifications",reason="refused"} 0`,
		`skylab_outbox_given_up_total{outbox="media_cdn_purges",reason="refused"} 3`,
	)
	if got := c.GivenUp("ticket_notifications", "", outboxmetrics.Expired); got != 3 {
		t.Fatalf("GivenUp %d", got)
	}
}

// A series nobody declared is still counted (a count is never lost), after
// the declared ones, under one HELP and TYPE.
func TestGaveUpUndeclaredSeriesIsKept(t *testing.T) {
	t.Parallel()
	c := outboxmetrics.NewCounters(coreLike...)
	c.GaveUp("some_new_outbox", "", outboxmetrics.Refused, 1)
	c.GaveUp("another_outbox", "", outboxmetrics.Expired, 2)
	text := c.Prometheus()
	contains(t, text,
		`skylab_outbox_given_up_total{outbox="some_new_outbox",reason="refused"} 1`,
		`skylab_outbox_given_up_total{outbox="another_outbox",reason="expired"} 2`,
	)
	if strings.Count(text, "# TYPE ") != 1 || strings.Count(text, "# HELP ") != 1 {
		t.Fatalf("one family, one HELP and TYPE:\n%s", text)
	}
	media := strings.Index(text, "media_cdn_purges")
	another := strings.Index(text, "another_outbox")
	some := strings.Index(text, "some_new_outbox")
	if !(media < another && another < some) {
		t.Fatalf("declared first, then the rest sorted:\n%s", text)
	}
}

// With kinds, each kind and reason is a series of its own, labelled kind.
func TestGivenUpWithKinds(t *testing.T) {
	t.Parallel()
	c := outboxmetrics.NewCounters(skymailLike...)
	c.GaveUp("address_notices", "digest", outboxmetrics.Refused, 1)
	c.GaveUp("address_notices", "mailbox_size", outboxmetrics.Expired, 1)
	text := c.Prometheus()
	contains(t, text,
		`skylab_outbox_given_up_total{outbox="address_notices",kind="active",reason="expired"} 0`,
		`skylab_outbox_given_up_total{outbox="address_notices",kind="released",reason="refused"} 0`,
		`skylab_outbox_given_up_total{outbox="address_notices",kind="digest",reason="refused"} 1`,
		`skylab_outbox_given_up_total{outbox="address_notices",kind="mailbox_size",reason="expired"} 1`,
	)
	if got := c.GivenUp("address_notices", "digest", outboxmetrics.Refused); got != 1 {
		t.Fatalf("GivenUp %d", got)
	}
}

func TestNilCountersAndGauges(t *testing.T) {
	t.Parallel()
	var c *outboxmetrics.Counters
	c.GaveUp("x", "", outboxmetrics.Expired, 1)
	if c.GivenUp("x", "", outboxmetrics.Expired) != 0 || c.Prometheus() != "" {
		t.Fatal("a nil Counters counted")
	}
	var g *outboxmetrics.Gauges
	if g.Refresh(context.Background()) != nil || g.Prometheus() != "" {
		t.Fatal("a nil Gauges read")
	}
	if err := outboxmetrics.NewGauges(nil, outboxmetrics.GaugeOptions{}).Refresh(context.Background()); err == nil {
		t.Fatal("a Gauges without a reader read")
	}
}

func fixedNow() time.Time { return time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC) }

func TestGaugesBeforeTheFirstReadShowNoBacklog(t *testing.T) {
	t.Parallel()
	g := outboxmetrics.NewGauges(func(context.Context, time.Time) ([]outboxmetrics.Reading, error) { return nil, nil },
		outboxmetrics.GaugeOptions{Outboxes: coreLike, Now: fixedNow})
	text := g.Prometheus()
	if strings.Contains(text, "skylab_outbox_pending") || strings.Contains(text, "skylab_outbox_oldest_pending_seconds") {
		t.Fatalf("backlog before any read:\n%s", text)
	}
	contains(t, text, "skylab_outbox_last_read_timestamp_seconds 0", "skylab_outbox_read_errors_total 0")
}

func TestGaugesShowEveryOutboxAfterARead(t *testing.T) {
	t.Parallel()
	now := fixedNow()
	oldest := now.Add(-90 * time.Minute)
	later := now.Add(time.Hour)
	read := func(_ context.Context, at time.Time) ([]outboxmetrics.Reading, error) {
		if !at.Equal(now) {
			t.Errorf("read at %s", at)
		}
		return []outboxmetrics.Reading{
			{Outbox: "ticket_notifications", Pending: 4, OldestDue: &oldest},
			// A clock a little ahead elsewhere: no negative age.
			{Outbox: "media_cdn_purges", Pending: 1, OldestDue: &later},
			// An outbox nobody declared is written too.
			{Outbox: "zz_new", Pending: 2},
		}, nil
	}
	g := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{Outboxes: coreLike, Now: func() time.Time { return now }})
	if err := g.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	text := g.Prometheus()
	contains(t, text,
		"# TYPE skylab_outbox_pending gauge",
		`skylab_outbox_pending{outbox="ticket_notifications"} 4`,
		`skylab_outbox_pending{outbox="news_publications"} 0`,
		`skylab_outbox_pending{outbox="zz_new"} 2`,
		"# TYPE skylab_outbox_oldest_pending_seconds gauge",
		`skylab_outbox_oldest_pending_seconds{outbox="ticket_notifications"} 5400`,
		`skylab_outbox_oldest_pending_seconds{outbox="media_cdn_purges"} 0`,
		`skylab_outbox_oldest_pending_seconds{outbox="news_publications"} 0`,
		"skylab_outbox_last_read_timestamp_seconds 1796385600",
		"skylab_outbox_read_errors_total 0",
	)
	if n := strings.Count(text, "# TYPE "); n != 4 {
		t.Fatalf("%d families, want 4:\n%s", n, text)
	}
	if strings.Index(text, `{outbox="media_cdn_purges"}`) > strings.Index(text, `{outbox="zz_new"}`) {
		t.Fatalf("an undeclared outbox before a declared one:\n%s", text)
	}
}

// A failed read keeps the last values and counts; the last good read's time
// stays, so the watchdog sees the gauges grow stale.
func TestGaugesKeepTheLastValuesOnAFailedRead(t *testing.T) {
	t.Parallel()
	now := fixedNow()
	fail := false
	read := func(context.Context, time.Time) ([]outboxmetrics.Reading, error) {
		if fail {
			return nil, errors.New("connection refused")
		}
		return []outboxmetrics.Reading{{Outbox: "ticket_notifications", Pending: 7}}, nil
	}
	g := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{Outboxes: coreLike, Now: func() time.Time { return now }})
	if err := g.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	fail = true
	now = now.Add(time.Minute)
	if err := g.Refresh(context.Background()); err == nil || !strings.Contains(err.Error(), "outbox gauges") {
		t.Fatalf("err %v", err)
	}
	contains(t, g.Prometheus(),
		`skylab_outbox_pending{outbox="ticket_notifications"} 7`,
		"skylab_outbox_read_errors_total 1",
		"skylab_outbox_last_read_timestamp_seconds 1796385600",
	)
}

// SkyMail's shape: kinds as a label, every declared kind at 0, a kind read
// that nobody declared after them; and without a worker that sends, no age.
func TestGaugesWithKindsAndNoAge(t *testing.T) {
	t.Parallel()
	now := fixedNow()
	queued := now.Add(-2 * time.Hour)
	read := func(context.Context, time.Time) ([]outboxmetrics.Reading, error) {
		return []outboxmetrics.Reading{
			{Outbox: "address_notices", Kind: "digest", Pending: 3, OldestDue: &queued},
			{Outbox: "address_notices", Kind: "new", Pending: 1, OldestDue: &queued},
		}, nil
	}
	sending := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{Outboxes: skymailLike, Now: func() time.Time { return now }})
	if err := sending.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	text := sending.Prometheus()
	contains(t, text,
		`skylab_outbox_pending{outbox="address_notices",kind="active"} 0`,
		`skylab_outbox_pending{outbox="address_notices",kind="digest"} 3`,
		`skylab_outbox_pending{outbox="address_notices",kind="new"} 1`,
		`skylab_outbox_oldest_pending_seconds{outbox="address_notices",kind="digest"} 7200`,
		`skylab_outbox_oldest_pending_seconds{outbox="address_notices",kind="released"} 0`,
	)
	if strings.Index(text, `kind="digest"`) > strings.Index(text, `kind="new"`) {
		t.Fatalf("a declared kind after one read only:\n%s", text)
	}

	waiting := []outboxmetrics.Outbox{{Name: "address_notices", Kinds: []string{"active"}, Reasons: expiredOrRefused, NoAge: true}}
	idle := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{Outboxes: waiting, Now: func() time.Time { return now }})
	if err := idle.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	text = idle.Prometheus()
	if strings.Contains(text, "oldest_pending") {
		t.Fatalf("an age for rows that wait by design:\n%s", text)
	}
	contains(t, text, `skylab_outbox_pending{outbox="address_notices",kind="digest"} 3`)
}

// Two rows for one series add up, the earlier due time kept.
func TestGaugesAddUpRepeatedSeries(t *testing.T) {
	t.Parallel()
	now := fixedNow()
	early, late := now.Add(-time.Hour), now.Add(-time.Minute)
	read := func(context.Context, time.Time) ([]outboxmetrics.Reading, error) {
		return []outboxmetrics.Reading{
			{Outbox: "a", Pending: 1, OldestDue: &late},
			{Outbox: "a", Pending: 2, OldestDue: &early},
			{Outbox: "a", Pending: 3},
		}, nil
	}
	g := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{Now: func() time.Time { return now }})
	if err := g.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	contains(t, g.Prometheus(), `skylab_outbox_pending{outbox="a"} 6`, `skylab_outbox_oldest_pending_seconds{outbox="a"} 3600`)
}

// A read that does not answer in time is a failed read, not a hung scrape.
func TestGaugesBoundTheRead(t *testing.T) {
	t.Parallel()
	read := func(ctx context.Context, _ time.Time) ([]outboxmetrics.Reading, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	g := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{Timeout: 20 * time.Millisecond})
	started := time.Now()
	if err := g.Refresh(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v", err)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatal("the read was not bounded")
	}
}

func TestMaintainReadsAtOnceAndUntilCancelled(t *testing.T) {
	t.Parallel()
	var reads atomic.Int32
	var failures atomic.Int32
	read := func(context.Context, time.Time) ([]outboxmetrics.Reading, error) {
		if reads.Add(1)%2 == 0 {
			return nil, errors.New("down")
		}
		return nil, nil
	}
	g := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{})
	ctx, cancel := context.WithCancel(context.Background())
	done := g.Maintain(ctx, 5*time.Millisecond, func(error) { failures.Add(1) })
	deadline := time.Now().Add(5 * time.Second)
	for reads.Load() < 4 {
		if time.Now().After(deadline) {
			t.Fatalf("%d reads in 5 s", reads.Load())
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Maintain did not stop")
	}
	if failures.Load() == 0 {
		t.Fatal("onError never heard of a failed read")
	}
}
