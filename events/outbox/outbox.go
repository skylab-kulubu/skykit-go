// Package outbox is the transactional outbox of a service's own messages on
// RabbitMQ (ADR-0071's 2026-12-04 addenda, ADR-0106): the service writes a
// message to its outbox table in the transaction of the change the message
// reports (Insert), and a relay in every replica (Relay) publishes the rows
// once that transaction has committed, with publisher confirms, and deletes
// a row only after the broker confirmed it. A row the broker did not take
// (no connection, a resource alarm, a nack, a return, no confirm in time)
// stays and is tried again after a growing wait, from 1 s to 5 min; the
// relay never gives up on a row (ADR-0071's core.events addendum, item 7).
// Delivery is at least once: a row whose delete is lost after the confirm
// goes again, and consumers drop the repeat by its id (consumed_events).
//
// One table per outbox, created by the service's own migration from Schema;
// its backlog is read with outboxmetrics (Source, Metric). core's
// core_event_outbox relay predates this package and stays in core-backend.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/outboxmetrics"
)

// tableName is a table the outbox may live in: a plain lower-case
// identifier, optionally schema-qualified. Never anything a request carries.
var tableName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}(\.[a-z_][a-z0-9_]{0,62})?$`)

// keyFormat is a routing key or a type an outbox row may carry: dotted
// lower-case words (skynotify.account.erasure_completed), as ops' topic
// permissions name them.
var keyFormat = regexp.MustCompile(`^[a-z0-9]+([._-][a-z0-9]+)*$`)

// Outbox is one outbox table.
type Outbox struct {
	table string
	name  string
}

// New is the outbox in table (skynotify_event_outbox, or schema.table). It
// fails for a name that is not a plain lower-case identifier.
func New(table string) (Outbox, error) {
	if !tableName.MatchString(table) {
		return Outbox{}, fmt.Errorf("outbox: table %q: a lower-case table name", table)
	}
	name := table[strings.LastIndex(table, ".")+1:]
	return Outbox{table: table, name: name}, nil
}

// Table is the outbox's table, as given to New.
func (o Outbox) Table() string { return o.table }

// Name is the outbox label of its metrics: the table's name without its
// schema.
func (o Outbox) Name() string { return o.name }

// Schema is the outbox table, as the service's migration creates it (the
// service copies the statement into its own migration, under its own
// schema history; tests run it as it is): the row's id (the CloudEvents id
// and the AMQP message-id), the routing key, the type (the AMQP type), the
// body as published, when it was written, when it is next due, how many
// publishes failed and why the last one did (a reason word, never a
// message). Ids and the body only: the body is what consumers receive, so it
// carries no more than the event's contract allows.
func (o Outbox) Schema() string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
    id UUID PRIMARY KEY,
    routing_key TEXT NOT NULL CHECK (length(routing_key) BETWEEN 1 AND 255),
    type TEXT NOT NULL CHECK (length(type) BETWEEN 1 AND 255),
    body BYTEA NOT NULL CHECK (octet_length(body) BETWEEN 1 AND %[3]d),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error TEXT CHECK (last_error IS NULL OR length(last_error) <= 100)
);

CREATE INDEX IF NOT EXISTS %[2]s_due_idx ON %[1]s (next_attempt_at, created_at);
`, o.table, o.name, events.MaxBody)
}

// Message is one message to write to the outbox.
type Message struct {
	// ID is the message's id: a UUID, the CloudEvents id in Body and the
	// AMQP message-id. A new one (UUIDv7) for a new message; a
	// deterministic one (UUIDv5) when a repeat of the same work must be the
	// same message (ADR-0106's replies), so a second Insert of it writes
	// nothing.
	ID string
	// RoutingKey is the key it is published with
	// (skynotify.account.erasure_completed).
	RoutingKey string
	// Type is the AMQP type: the CloudEvents type
	// (com.yildizskylab.skynotify.account.erasure_completed).
	Type string
	// Body is the message as published: a CloudEvents structured JSON body,
	// at most events.MaxBody bytes.
	Body []byte
}

// Execer is what Insert writes with: the caller's pgx.Tx (or a
// *pgxpool.Pool or *pgx.Conn inside a transaction it began).
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// ErrInvalid is a Message Insert refuses: no valid id, routing key or type,
// or an empty or oversized body.
var ErrInvalid = errors.New("outbox: invalid message")

// Insert writes m to the outbox with tx, in the caller's transaction: the
// relay sees it only once that transaction commits (call Relay.Wake then
// for no wait). inserted is false, and nothing is written, when a row with
// m.ID is already there (ON CONFLICT DO NOTHING): the same deterministic
// message written twice goes once. A row already published and deleted is
// no longer there, so the same id written later goes again (consumers drop
// the repeat by its id).
func (o Outbox) Insert(ctx context.Context, tx Execer, m Message) (inserted bool, err error) {
	id, err := uuid.Parse(m.ID)
	if err != nil || id.String() != m.ID {
		return false, fmt.Errorf("%w: id is not a lower-case UUID", ErrInvalid)
	}
	if len(m.RoutingKey) > 255 || !keyFormat.MatchString(m.RoutingKey) {
		return false, fmt.Errorf("%w: routing key", ErrInvalid)
	}
	if len(m.Type) > 255 || !keyFormat.MatchString(m.Type) {
		return false, fmt.Errorf("%w: type", ErrInvalid)
	}
	if len(m.Body) == 0 || len(m.Body) > events.MaxBody {
		return false, fmt.Errorf("%w: body of %d bytes (1 to %d)", ErrInvalid, len(m.Body), events.MaxBody)
	}
	tag, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (id, routing_key, type, body) VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO NOTHING`, o.table), id, m.RoutingKey, m.Type, m.Body)
	if err != nil {
		return false, fmt.Errorf("outbox: %s: insert: %w", o.name, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Source is the outbox for outboxmetrics.Query: every row is pending (the
// relay deletes what the broker confirmed) and due since it was written.
func (o Outbox) Source() outboxmetrics.Source {
	return outboxmetrics.Source{Outbox: o.name, Table: o.table, Due: "created_at"}
}

// Metric is the outbox for outboxmetrics' Gauges and Counters: written
// from the start at 0. The relay never gives up, so it has no reason.
func (o Outbox) Metric() outboxmetrics.Outbox {
	return outboxmetrics.Outbox{Name: o.name}
}
