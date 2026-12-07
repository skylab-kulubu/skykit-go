// Package outbox is the transactional outbox of a service's own messages on
// RabbitMQ (ADR-0071's 2026-12-04 addenda, ADR-0106): the service writes a
// message to its outbox table in the transaction of the change the message
// reports (Insert), and a relay in every replica (Relay) publishes the rows
// once that transaction has committed, with publisher confirms, and deletes
// a row only after the broker confirmed it. A row the broker did not take
// (no connection, a resource alarm, a nack, a return, no confirm in time)
// stays and is tried again after a growing, jittered wait, from about 1 s to
// 5 min; the relay never gives up on a row (ADR-0071's core.events addendum,
// item 7): a row that cannot go shows as the outbox's oldest pending age,
// which the watchdog alarms on.
//
// Delivery is at least once and in no guaranteed order: a row whose delete
// is lost after the confirm goes again, a row put off goes after newer ones,
// and replicas publish side by side. Consumers drop repeats by the message's
// id (events' consumed_events) and do not rely on order.
//
// One table per outbox, created by the service's own migration from Schema;
// its backlog is read with outboxmetrics (Source, Metric). core's
// core_event_outbox relay predates this package and stays in core-backend.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/outboxmetrics"
)

// tableName is a table the outbox may live in: a plain lower-case
// identifier, optionally schema-qualified, short enough that its index's
// name (<table>_due_idx) stays within PostgreSQL's 63 bytes. Never anything
// a request carries.
var tableName = regexp.MustCompile(`^([a-z_][a-z0-9_]{0,54}\.)?[a-z_][a-z0-9_]{0,54}$`)

// keyFormat is a routing key or a type an outbox row may carry: dotted
// lower-case words (skynotify.account.erasure_completed), as ops' topic
// permissions name them. Schema checks the same.
const keyPattern = `^[a-z0-9]+([._-][a-z0-9]+)*$`

var keyFormat = regexp.MustCompile(keyPattern)

// Outbox is one outbox table.
type Outbox struct {
	table string
	name  string
}

// New is the outbox in table (skynotify_event_outbox, or schema.table). It
// fails for a name that is not a plain lower-case identifier of at most 55
// characters (the schema's too). The name must not be an SQL reserved word
// (order, user): the statements quote it, outboxmetrics' Query does not.
func New(table string) (Outbox, error) {
	if !tableName.MatchString(table) {
		return Outbox{}, fmt.Errorf("outbox: table %q: a lower-case table name of at most 55 characters", table)
	}
	return Outbox{table: table, name: table[strings.LastIndex(table, ".")+1:]}, nil
}

// Table is the outbox's table, as given to New.
func (o Outbox) Table() string { return o.table }

// Name is the outbox label of its metrics: the table's name without its
// schema.
func (o Outbox) Name() string { return o.name }

// ident is the table as a quoted SQL identifier.
func (o Outbox) ident() string { return pgx.Identifier(strings.Split(o.table, ".")).Sanitize() }

// Schema is the outbox table, as the service's migration creates it (the
// service copies the statement into its own migration, under its own
// schema history; tests run it as it is): the row's id (the CloudEvents id
// and the AMQP message-id), the routing key, the type (the AMQP type), the
// body as published, when it was written, when it is next due, how many
// publishes failed and why the last one did (a reason word, never a
// message). The body is what consumers receive: it carries no more than the
// message's contract allows.
func (o Outbox) Schema() string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
    id UUID PRIMARY KEY,
    routing_key TEXT NOT NULL CHECK (length(routing_key) <= 255 AND routing_key ~ '%[4]s'),
    type TEXT NOT NULL CHECK (length(type) <= 255 AND type ~ '%[4]s'),
    body BYTEA NOT NULL CHECK (octet_length(body) BETWEEN 1 AND %[3]d),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error TEXT CHECK (last_error IS NULL OR length(last_error) <= 100)
);

CREATE INDEX IF NOT EXISTS %[2]s ON %[1]s (next_attempt_at, created_at);
`, o.ident(), pgx.Identifier{o.name + "_due_idx"}.Sanitize(), events.MaxBody, keyPattern)
}

// Message is one message to write to the outbox: NewMessage builds one.
type Message struct {
	// ID is the message's id: a lower-case UUID, the CloudEvents id in
	// Body and the AMQP message-id. A new one (UUIDv7) for a new message;
	// a deterministic one (UUIDv5) when a repeat of the same work must be
	// the same message (ADR-0106's replies), so a second Insert of it
	// writes nothing.
	ID string
	// RoutingKey is the key it is published with
	// (skynotify.account.erasure_completed).
	RoutingKey string
	// Type is the CloudEvents type, also the AMQP type
	// (com.yildizskylab.skynotify.account.erasure_completed).
	Type string
	// Body is the message as published: a structured-mode CloudEvents
	// JSON object whose id and type are ID and Type, at most
	// events.MaxBody bytes.
	Body []byte
}

// Event is a CloudEvent to send (CloudEvents 1.0, structured JSON mode,
// ADR-0071 karar 5).
type Event struct {
	// ID is the CloudEvents id (Message.ID).
	ID string
	// Source is the sender's fixed absolute URI
	// (https://notify.yildizskylab.com).
	Source string
	// Type is the CloudEvents type (reverse DNS).
	Type string
	// RoutingKey is the AMQP routing key.
	RoutingKey string
	// Time is when the change happened.
	Time time.Time
	// DataSchema is the data's schema (an RFC 4151 tag URI ending in its
	// version).
	DataSchema string
	// Data is the data, marshalled as JSON: ids and the fields a consumer
	// decides with, never a name, an address or free text.
	Data any
}

type envelope struct {
	SpecVersion     string          `json:"specversion"`
	ID              string          `json:"id"`
	Source          string          `json:"source"`
	Type            string          `json:"type"`
	Time            string          `json:"time"`
	DataContentType string          `json:"datacontenttype"`
	DataSchema      string          `json:"dataschema,omitempty"`
	Data            json.RawMessage `json:"data"`
}

// NewMessage is e as an outbox message: its structured CloudEvents body,
// with ctx's span as its traceparent (the request's trace goes on from the
// relay that publishes it later).
func NewMessage(ctx context.Context, e Event) (Message, error) {
	if e.Source == "" || e.Time.IsZero() {
		return Message{}, fmt.Errorf("%w: an event needs a source and a time", ErrInvalid)
	}
	data, err := json.Marshal(e.Data)
	if err != nil {
		return Message{}, fmt.Errorf("outbox: %s data: %w", e.Type, err)
	}
	body, err := json.Marshal(envelope{
		SpecVersion: "1.0", ID: e.ID, Source: e.Source, Type: e.Type,
		Time: e.Time.UTC().Format(time.RFC3339Nano), DataContentType: "application/json",
		DataSchema: e.DataSchema, Data: data,
	})
	if err != nil {
		return Message{}, err
	}
	m := Message{ID: e.ID, RoutingKey: e.RoutingKey, Type: e.Type, Body: events.WithTraceParent(ctx, body)}
	return m, m.validate()
}

// ErrInvalid is a message Insert or NewMessage refuses: no valid id,
// routing key or type, a body that is not a CloudEvents object with that id
// and type, or an empty or oversized body.
var ErrInvalid = errors.New("outbox: invalid message")

func (m Message) validate() error {
	if id, err := uuid.Parse(m.ID); err != nil || id.String() != m.ID {
		return fmt.Errorf("%w: id is not a lower-case UUID", ErrInvalid)
	}
	if len(m.RoutingKey) > 255 || !keyFormat.MatchString(m.RoutingKey) {
		return fmt.Errorf("%w: routing key", ErrInvalid)
	}
	if len(m.Type) > 255 || !keyFormat.MatchString(m.Type) {
		return fmt.Errorf("%w: type", ErrInvalid)
	}
	if len(m.Body) == 0 || len(m.Body) > events.MaxBody {
		return fmt.Errorf("%w: body of %d bytes (1 to %d)", ErrInvalid, len(m.Body), events.MaxBody)
	}
	// What a consumer would refuse (events' decoder) is refused here; and
	// the consumer drops repeats by the body's id: it must be the row's.
	e, err := events.DecodeCloudEvent(events.Message{Body: m.Body, ContentType: events.CloudEventsContentType})
	if err != nil {
		return fmt.Errorf("%w: the body is not a CloudEvent a consumer takes", ErrInvalid)
	}
	if e.ID != m.ID || e.Type != m.Type {
		return fmt.Errorf("%w: the body's id and type are not the message's", ErrInvalid)
	}
	return nil
}

// Insert writes m to the outbox with tx, in the caller's transaction (only
// a transaction: a write on the pool would leave the change's transaction
// and the outbox's guarantee with it). The relay sees the row only once tx
// commits: call Relay.Wake then for no wait. When ctx has a span and the
// body no traceparent, the span is written into the body. inserted is
// false, and nothing is written, when a row with m.ID is already there (ON
// CONFLICT DO NOTHING): the same deterministic message written twice goes
// once. A row already published and deleted is no longer there, so the
// same id written later goes again (consumers drop the repeat by its id).
func (o Outbox) Insert(ctx context.Context, tx pgx.Tx, m Message) (inserted bool, err error) {
	m.Body = events.WithTraceParent(ctx, m.Body)
	if err := m.validate(); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (id, routing_key, type, body) VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO NOTHING`, o.ident()), m.ID, m.RoutingKey, m.Type, m.Body)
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
// from the start at 0. The relay never gives up, so it has no reason. A
// deployment whose relay does not run (publishing off) sets NoAge.
func (o Outbox) Metric() outboxmetrics.Outbox {
	return outboxmetrics.Outbox{Name: o.name}
}
