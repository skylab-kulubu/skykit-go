package outboxmetrics_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/skylab-kulubu/skykit-go/outboxmetrics"
	"github.com/skylab-kulubu/skykit-go/testkit/postgres"
)

func TestQueryRefusesNamesThatAreNotTableNames(t *testing.T) {
	t.Parallel()
	for _, s := range []outboxmetrics.Source{
		{Outbox: "", Due: "created_at"},
		{Outbox: "Mails", Due: "created_at"},
		{Outbox: "mails'; DROP TABLE x; --", Due: "created_at"},
		{Outbox: "public.mails", Due: "created_at"},
		{Outbox: "mails", Table: "mails x", Due: "created_at"},
		{Outbox: "mails", Due: " "},
	} {
		if q, err := outboxmetrics.Query([]outboxmetrics.Source{s}); err == nil {
			t.Errorf("%+v: %s", s, q)
		}
	}
	if _, err := outboxmetrics.Query(nil); err == nil {
		t.Error("no sources, no error")
	}
	q, err := outboxmetrics.Query([]outboxmetrics.Source{{Outbox: "mails", Table: "mail.queue", Due: "created_at"}})
	if err != nil || !strings.Contains(q, "FROM mail.queue") || !strings.Contains(q, "'mails'::text") {
		t.Fatalf("%v %s", err, q)
	}
}

// The one statement reads every source on a real database: the rows still
// to be delivered, and how long the oldest has been due, from when it first
// became due (a scheduled row has no age before its time; a row done with
// is not pending), by kind where a source has kinds; parameters from $2 on
// are the caller's.
func TestPostgresReaderReadsEverySource(t *testing.T) {
	pool := postgres.Fixture{Name: "skykit", ImageEnv: "SKYKIT_TEST_POSTGRES_IMAGE"}.Start(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
		CREATE TABLE team_mails (id int PRIMARY KEY, occurred_at timestamptz NOT NULL);
		CREATE TABLE status_mails (id int PRIMARY KEY, created_at timestamptz NOT NULL, done_at timestamptz);
		CREATE TABLE update_notices (id int PRIMARY KEY, created_at timestamptz NOT NULL);
		CREATE TABLE notices (id int PRIMARY KEY, kind text NOT NULL, created_at timestamptz NOT NULL,
			sent_at timestamptz, given_up_at timestamptz);
	`); err != nil {
		t.Fatal(err)
	}
	sql, err := outboxmetrics.Query([]outboxmetrics.Source{
		{Outbox: "team_mails", Due: "occurred_at"},
		{Outbox: "status_mails", Where: "done_at IS NULL", Due: "created_at"},
		// Gathered for a window: due $2 seconds after it was written.
		{Outbox: "update_notices", Due: "created_at + make_interval(secs => $2::float8)"},
		{Outbox: "address_notices", Table: "notices", Where: "sent_at IS NULL AND given_up_at IS NULL", Due: "created_at", Kind: "kind"},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	read := outboxmetrics.PostgresReader(pool, sql, (15 * time.Minute).Seconds())

	empty, err := read(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	// One row for each source without kinds; none for a source with kinds
	// and no rows.
	if len(empty) != 3 {
		t.Fatalf("empty readings %+v", empty)
	}
	for _, r := range empty {
		if r.Pending != 0 || r.OldestDue != nil || r.Kind != "" {
			t.Fatalf("empty reading %+v", r)
		}
	}

	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	for _, s := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO team_mails VALUES (1, $1), (2, $2)`, []any{ago(2 * time.Hour), now.Add(time.Hour)}},
		{`INSERT INTO status_mails VALUES (1, $1, NULL), (2, $2, $3)`, []any{ago(time.Hour), ago(5 * time.Hour), ago(4 * time.Hour)}},
		// Written 20 and 5 minutes ago: only the first is due (15 min).
		{`INSERT INTO update_notices VALUES (1, $1), (2, $2)`, []any{ago(20 * time.Minute), ago(5 * time.Minute)}},
		{`INSERT INTO notices VALUES (1, 'digest', $1, NULL, NULL), (2, 'digest', $2, NULL, NULL), (3, 'new', $1, $2, NULL), (4, 'active', $2, NULL, NULL)`,
			[]any{ago(3 * time.Hour), ago(30 * time.Minute)}},
	} {
		if _, err := pool.Exec(ctx, s.sql, s.args...); err != nil {
			t.Fatalf("%s: %v", s.sql, err)
		}
	}

	readings, err := read(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]outboxmetrics.Reading{}
	for _, r := range readings {
		got[r.Outbox+"/"+r.Kind] = r
	}
	age := func(key string) time.Duration {
		r := got[key]
		if r.OldestDue == nil {
			return -1
		}
		return now.Sub(*r.OldestDue)
	}
	for key, want := range map[string]struct {
		pending int64
		age     time.Duration
	}{
		"team_mails/":            {2, 2 * time.Hour},
		"status_mails/":          {1, time.Hour},
		"update_notices/":        {2, 5 * time.Minute},
		"address_notices/digest": {2, 3 * time.Hour},
		"address_notices/active": {1, 30 * time.Minute},
	} {
		if got[key].Pending != want.pending || age(key) != want.age {
			t.Errorf("%s: pending %d age %s, want %d %s", key, got[key].Pending, age(key), want.pending, want.age)
		}
	}
	if _, ok := got["address_notices/new"]; ok || len(readings) != 5 {
		t.Fatalf("readings %+v", readings)
	}

	g := outboxmetrics.NewGauges(read, outboxmetrics.GaugeOptions{Now: func() time.Time { return now }})
	if err := g.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	contains(t, g.Prometheus(),
		`skylab_outbox_pending{outbox="address_notices",kind="digest"} 2`,
		`skylab_outbox_oldest_pending_seconds{outbox="team_mails"} 7200`,
		`skylab_outbox_oldest_pending_seconds{outbox="update_notices"} 300`,
	)
}
