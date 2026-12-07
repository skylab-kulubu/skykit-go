// Bu dosya skylab-kulubu/core-backend@8ca61f96 internal/events/publisher.go dosyasından taşınmıştır.

package events

import (
	"context"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// The publisher of a service's own events (ADR-0071's 2026-12-04 addenda;
// core-backend docs/core-events.md): they go out on the service's exchange
// (core.events) from its outbox, one at a time, each confirmed by the broker
// before its outbox row goes, on a confirm channel of the service's
// publishing connection (PublishConnection), with the delayed retries'
// protections:
// nothing waits on the broker for longer than ConfirmTimeout, and while the
// broker blocks the connection (a resource alarm) a publish fails at once.

// Publishing is one message to publish: the outbox row's id (the
// CloudEvents id and the AMQP message-id), its routing key, its CloudEvents
// type (the AMQP type), its CloudEvents body and its time.
type Publishing struct {
	ID         string
	RoutingKey string
	Type       string
	Body       []byte
	Time       time.Time
}

// ConfirmTimeout bounds one message's publish and its confirm, the
// channel's opening included.
const ConfirmTimeout = 10 * time.Second

// Publisher publishes on exchange through its own confirm channel on the
// publishing connection. Publish is safe to call from several goroutines;
// the messages go one at a time.
type Publisher struct {
	exchange string
	appID    string
	confirm  confirmChannel
}

// NewPublisher publishes on exchange through conn; appID is the AMQP app-id
// the messages carry (core).
func NewPublisher(conn *PublishConnection, exchange, appID string) *Publisher {
	return &Publisher{exchange: exchange, appID: appID, confirm: confirmChannel{conn: conn}}
}

// Publish sends m persistent and mandatory with m.RoutingKey and waits for
// the broker's confirm: nil only when the broker acked it and did not return
// it (a message routed through the exchange's alternate exchange counts as
// routed). Any error leaves the message unsent as far as the caller knows
// (PublishFailure names why); sending it again is safe (consumers drop
// repeats by its id). Opening the connection or the channel, and a broker
// that blocks the connection, are among the failures: they wait no longer
// than ConfirmTimeout, and a blocked connection fails at once.
//
// A body without a traceparent member gets the span of ctx as one, when ctx
// has a span (the CloudEvents Distributed Tracing extension); a body that
// has one keeps it (an outbox row's, stored when the row was written).
func (p *Publisher) Publish(ctx context.Context, m Publishing) error {
	ctx, cancel := context.WithTimeout(ctx, ConfirmTimeout)
	defer cancel()
	return p.confirm.publish(ctx, p.exchange, m.RoutingKey, p.message(ctx, m))
}

// message is m as it goes to the broker.
func (p *Publisher) message(ctx context.Context, m Publishing) amqp.Publishing {
	return amqp.Publishing{
		ContentType:  CloudEventsContentType,
		DeliveryMode: amqp.Persistent,
		MessageId:    m.ID,
		Type:         m.Type,
		AppId:        p.appID,
		Timestamp:    m.Time,
		Body:         withTraceParent(m.Body, traceParentOf(ctx)),
	}
}

// Close lets the channel go; the connection is its owner's.
func (p *Publisher) Close() {
	if p != nil {
		p.confirm.close()
	}
}

// MessagePublisher publishes any AMQP message on exchange through its own
// confirm channel on the publishing connection, as Publisher does a
// service's CloudEvents: one at a time, mandatory, each waited for until
// the broker confirms it, within ConfirmTimeout, at once refused while the
// broker blocks the connection. The message goes as the caller made it
// (properties and headers): for messages that are not a service's outbox
// rows, such as commands to another process and their results. Publish is
// safe to call from several goroutines.
type MessagePublisher struct {
	exchange string
	confirm  confirmChannel
}

// NewMessagePublisher publishes on exchange through conn.
func NewMessagePublisher(conn *PublishConnection, exchange string) *MessagePublisher {
	return &MessagePublisher{exchange: exchange, confirm: confirmChannel{conn: conn}}
}

// Publish sends msg mandatory with routing key key and waits for the
// broker's confirm: nil only when the broker acked it and did not return it
// (a message an alternate exchange took counts as routed). Any error leaves
// the message unsent as far as the caller knows (PublishFailure names why);
// sending it again is safe when its consumers drop repeats by its id.
//
// When ctx has a span and msg's headers carry no traceparent, the span goes
// as one: cloudEvents_traceparent for a binary-mode CloudEvent, the
// traceparent header otherwise; msg's own table is not changed.
func (p *MessagePublisher) Publish(ctx context.Context, key string, msg amqp.Publishing) error {
	ctx, cancel := context.WithTimeout(ctx, ConfirmTimeout)
	defer cancel()
	msg.Headers = withTraceHeader(ctx, msg.Headers)
	return p.confirm.publish(ctx, p.exchange, key, msg)
}

// Close lets the channel go; the connection is its owner's.
func (p *MessagePublisher) Close() {
	if p != nil {
		p.confirm.close()
	}
}
