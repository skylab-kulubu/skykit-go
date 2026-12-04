package outboxmetrics

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Source is one outbox table and how its backlog is read. Where, Due and
// Kind are SQL the service writes in its code, never anything a request
// carries.
type Source struct {
	// Outbox is the outbox label, and the table unless Table is set.
	Outbox string
	// Table is the table, schema-qualified or not; "" is Outbox.
	Table string
	// Where picks the rows still to be delivered; "" is every row (a
	// worker that deletes the rows it is done with).
	Where string
	// Due is when a row first became due, an expression over the table's
	// columns (created_at; created_at + make_interval(secs => $2::float8)).
	// Rows due later (a scheduled mail) are pending but have no age.
	Due string
	// Kind is the kind label, an expression over the table's columns
	// (kind); "" is none.
	Kind string
}

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$`)

// Query is one statement that reads every source: an aggregate each, on
// the indexes the workers claim by, joined by UNION ALL. $1 is the read's
// time (timestamptz); $2 and on are the caller's (PostgresReader's args).
// Each row is outbox, kind, pending and the earliest due time among the
// rows due by $1 (NULL: none). It fails for a name that is not a plain
// lower-case identifier or a source without Due.
func Query(sources []Source) (string, error) {
	if len(sources) == 0 {
		return "", errors.New("outboxmetrics: no source")
	}
	parts := make([]string, 0, len(sources))
	for _, s := range sources {
		table := s.Table
		if table == "" {
			table = s.Outbox
		}
		if !identifier.MatchString(s.Outbox) || strings.Contains(s.Outbox, ".") {
			return "", fmt.Errorf("outboxmetrics: outbox %q: a lower-case table name", s.Outbox)
		}
		if !identifier.MatchString(table) {
			return "", fmt.Errorf("outboxmetrics: %s: table %q: a lower-case table name", s.Outbox, table)
		}
		if strings.TrimSpace(s.Due) == "" {
			return "", fmt.Errorf("outboxmetrics: %s: no due expression", s.Outbox)
		}
		where := ""
		if s.Where != "" {
			where = " WHERE " + s.Where
		}
		if s.Kind == "" {
			parts = append(parts, fmt.Sprintf(
				"SELECT '%s'::text, ''::text, count(*), min(due) FILTER (WHERE due <= $1::timestamptz) FROM (SELECT %s AS due FROM %s%s) AS o",
				s.Outbox, s.Due, table, where))
			continue
		}
		parts = append(parts, fmt.Sprintf(
			"SELECT '%s'::text, kind, count(*), min(due) FILTER (WHERE due <= $1::timestamptz) FROM (SELECT %s AS due, (%s)::text AS kind FROM %s%s) AS o GROUP BY kind",
			s.Outbox, s.Due, s.Kind, table, where))
	}
	return strings.Join(parts, "\nUNION ALL\n"), nil
}

// Querier is what PostgresReader reads with: a *pgxpool.Pool, a *pgx.Conn
// or a pgx.Tx.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// PostgresReader reads with sql (Query's, or any statement whose rows are
// outbox text, kind text, pending bigint and the earliest due timestamptz
// or NULL), with $1 the read's time and args from $2 on. Every parameter
// must appear in sql: PostgreSQL cannot type one that does not.
func PostgresReader(db Querier, sql string, args ...any) Reader {
	return func(ctx context.Context, now time.Time) ([]Reading, error) {
		rows, err := db.Query(ctx, sql, append([]any{now}, args...)...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []Reading
		for rows.Next() {
			var r Reading
			var kind *string
			if err := rows.Scan(&r.Outbox, &kind, &r.Pending, &r.OldestDue); err != nil {
				return nil, err
			}
			if kind != nil {
				r.Kind = *kind
			}
			out = append(out, r)
		}
		return out, rows.Err()
	}
}
