// Bu dosya skylab-kulubu/core-backend@8ca61f96 internal/events/deliver.go dosyasından taşınmıştır.

package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"runtime"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Outcomes of a delivery, the label of skylab_events_consumed_total.
const (
	OutcomeProcessed    = "processed"
	OutcomeDuplicate    = "duplicate"
	OutcomeUnrelated    = "unrelated"
	OutcomeDeadLettered = "dead_lettered"
	// OutcomeDelayed: handed to a wait queue for a delayed retry; it comes
	// back as a new delivery.
	OutcomeDelayed = "delayed"
)

// Reasons a delivery went to the DLQ, the label of skylab_events_dlq_total.
const (
	ReasonInvalidEnvelope  = "invalid_envelope"
	ReasonPermanent        = "permanent"
	ReasonRetriesExhausted = "retries_exhausted"
	ReasonHandlerPanic     = "handler_panic"
	// ReasonRetryUnavailable: a transient failure whose copy no wait queue
	// took (missing, full, the permission not granted, the broker not
	// answering): to the DLQ rather than lost.
	ReasonRetryUnavailable = "retry_unavailable"
)

var (
	outcomes = []string{OutcomeProcessed, OutcomeDuplicate, OutcomeUnrelated, OutcomeDelayed, OutcomeDeadLettered}
	reasons  = []string{ReasonInvalidEnvelope, ReasonPermanent, ReasonRetriesExhausted, ReasonRetryUnavailable, ReasonHandlerPanic}
)

// panicError is a handler's panic, recovered.
type panicError struct{ value any }

func (e panicError) Error() string { return fmt.Sprintf("handler panicked: %v", e.value) }

// logText is the panic as a log line carries it: a runtime error's text
// (an index out of range, a nil pointer), any other value's type only, as
// it may hold the event's data.
func (e panicError) logText() string {
	if r, ok := e.value.(runtime.Error); ok {
		return "handler panicked: " + r.Error()
	}
	return fmt.Sprintf("handler panicked with a %T", e.value)
}

// deliver decodes and handles one delivery and settles it: ack, nack
// without requeue to the queue's dead-letter exchange, or, for a transient
// failure the in-process retries did not get past, ack once its copy is in
// the next wait queue (a delayed retry, retry.go). Nothing requeues at once
// (a quorum queue does not count an explicit requeue against its delivery
// limit, so it would loop). When ctx ends first the delivery is left
// unsettled: the closing channel returns it to the queue.
func (c *Consumer) deliver(ctx context.Context, s *subscription, d amqp.Delivery) {
	if d.Redelivered {
		c.metrics.redelivered(s.Queue)
	}
	routingKey := routingKeyOf(d, c.retryExchange)
	event, err := s.Decode(Message{
		Body: d.Body, ContentType: d.ContentType, MessageID: d.MessageId,
		Type: d.Type, AppID: d.AppId, Headers: d.Headers, RoutingKey: routingKey,
	})
	if err != nil {
		c.log.line(ctx, slog.LevelWarn, "events_dead_lettered", slog.String("queue", s.Queue), slog.String("reason", ReasonInvalidEnvelope), slog.String("error", c.errorText(err)))
		if err := d.Reject(false); err != nil {
			c.ackFailed(ctx, s, err)
			return
		}
		c.metrics.deadLettered(s.Queue, ReasonInvalidEnvelope)
		return
	}
	event.Queue, event.Redelivered = s.Queue, d.Redelivered
	// The handler runs in the consumer span, a child of the publisher's
	// traceparent: what it calls and publishes continues the trace.
	ctx, span := StartProcess(ctx, event, routingKey)
	defer span.End()
	if event.Legacy {
		c.metrics.legacy(s.Queue)
		c.log.line(ctx, slog.LevelInfo, "events_legacy_envelope", eventAttrs(s, event)...)
	}

	for attempt := 0; ; attempt++ {
		duplicate, err := c.attempt(ctx, s, event)
		if err == nil || errors.Is(err, ErrUnrelated) {
			outcome := OutcomeProcessed
			switch {
			case err != nil:
				outcome = OutcomeUnrelated
			case duplicate:
				outcome = OutcomeDuplicate
			}
			if err := d.Ack(false); err != nil {
				// The work is committed; the broker delivers it again
				// and the record makes that a duplicate.
				c.ackFailed(ctx, s, err)
				return
			}
			c.metrics.consumed(s.Queue, outcome)
			span.SetAttributes(attribute.String("skylab.events.outcome", outcome))
			c.log.line(ctx, slog.LevelInfo, "events_handled", append(eventAttrs(s, event), slog.String("outcome", outcome))...)
			return
		}
		if ctx.Err() != nil {
			return
		}
		reason := ""
		var p panicError
		switch {
		case errors.As(err, &p):
			reason = ReasonHandlerPanic
		case IsPermanent(err):
			reason = ReasonPermanent
		case attempt >= len(c.retryDelays):
			var settled bool
			if reason, settled = c.retryLater(ctx, s, d, event, err); settled {
				if ctx.Err() == nil {
					span.SetAttributes(attribute.String("skylab.events.outcome", OutcomeDelayed))
					span.SetStatus(codes.Error, OutcomeDelayed)
				}
				return
			}
		}
		if reason != "" {
			c.log.line(ctx, slog.LevelWarn, "events_dead_lettered", append(eventAttrs(s, event),
				slog.String("reason", reason), slog.Int("attempts", attempt+1), slog.Int("delayed_retries", retriesOf(d, c.retryExchange)),
				slog.String("error", c.errorText(err)))...)
			if err := d.Nack(false, false); err != nil {
				c.ackFailed(ctx, s, err)
				return
			}
			c.metrics.deadLettered(s.Queue, reason)
			span.SetAttributes(attribute.String("skylab.events.outcome", OutcomeDeadLettered), attribute.String("skylab.events.dlq_reason", reason))
			span.SetStatus(codes.Error, reason)
			return
		}
		c.metrics.retried(s.Queue)
		span.AddEvent("retry", trace.WithAttributes(attribute.Int("skylab.events.attempt", attempt+1)))
		c.log.line(ctx, slog.LevelWarn, "events_retry", append(eventAttrs(s, event),
			slog.Int("attempt", attempt+1), slog.String("error", c.errorText(err)))...)
		if !sleep(ctx, c.retryDelays[attempt]) {
			return
		}
	}
}

// retryLater takes a transient failure whose in-process retries are spent:
// its copy goes to the next wait queue and, once the broker confirms it, d is
// acked (settled true). Otherwise the reason it goes to the DLQ instead: the
// delayed retries spent, or no wait queue took the copy. settled is true
// with no reason when ctx ended during the publish: d is left unsettled, the
// closing channel returns it, and a copy that went is a duplicate later.
func (c *Consumer) retryLater(ctx context.Context, s *subscription, d amqp.Delivery, event Event, cause error) (reason string, settled bool) {
	retries := retriesOf(d, c.retryExchange)
	if retries >= len(c.retryWaits) {
		return ReasonRetriesExhausted, false
	}
	wait := c.retryWaits[retries]
	waitQueue := WaitQueue(s.Queue, wait)
	if err := c.retry.publish(ctx, waitQueue, retryCopy(d, retries+1, c.retryExchange)); err != nil {
		if ctx.Err() != nil {
			return "", true
		}
		c.log.line(ctx, slog.LevelWarn, "events_retry_unavailable", append(eventAttrs(s, event),
			slog.String("wait_queue", waitQueue), slog.String("error", c.redact(err)))...)
		return ReasonRetryUnavailable, false
	}
	if err := d.Ack(false); err != nil {
		// The copy waits; the broker delivers d again and whichever
		// comes second is a duplicate.
		c.ackFailed(ctx, s, err)
		return "", true
	}
	c.metrics.delayed(s.Queue, WaitName(wait))
	c.log.line(ctx, slog.LevelWarn, "events_retry_delayed", append(eventAttrs(s, event),
		slog.Int("delayed_retry", retries+1), slog.Int("of", len(c.retryWaits)), slog.String("wait", WaitName(wait)),
		slog.String("error", c.errorText(cause)))...)
	return "", true
}

// eventAttrs are the members every line about an event has: its queue, type
// and id. The trace's ids come from the consumer span (lineLogger.line).
func eventAttrs(s *subscription, event Event) []slog.Attr {
	return []slog.Attr{slog.String("queue", s.Queue), slog.String("type", event.Type), slog.String("id", event.ID)}
}

// attempt runs the handler once in the record's transaction; a panic rolls
// the transaction back and comes back as an error.
func (c *Consumer) attempt(ctx context.Context, s *subscription, event Event) (duplicate bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			duplicate, err = false, panicError{r}
		}
	}()
	hooks := &afterCommit{}
	ctx = context.WithValue(ctx, afterCommitKey{}, hooks)
	duplicate, err = c.store.Consume(ctx, s.Consumer, event.Source, event.ID, func(tx pgx.Tx) error {
		return s.Handle(ctx, tx, event)
	})
	if err == nil && !duplicate {
		for _, fn := range hooks.fns {
			fn()
		}
	}
	return duplicate, err
}

type afterCommitKey struct{}

// afterCommit is what a handler asked to run once its transaction commits.
type afterCommit struct{ fns []func() }

// AfterCommit has fn run once the handler's transaction has committed (not
// on a rollback, a duplicate or an unrelated event): a wake of work that
// reads what the transaction wrote. Outside a delivery, fn runs at once.
func AfterCommit(ctx context.Context, fn func()) {
	if hooks, ok := ctx.Value(afterCommitKey{}).(*afterCommit); ok {
		hooks.fns = append(hooks.fns, fn)
		return
	}
	fn()
}

func (c *Consumer) ackFailed(ctx context.Context, s *subscription, err error) {
	c.log.line(ctx, slog.LevelWarn, "events_settle_failed", slog.String("queue", s.Queue), slog.String("error", c.redact(err)))
}

var (
	emailLike = regexp.MustCompile(`[^\s@"'<>(),;:]+@[^\s@"'<>(),;:]+\.[A-Za-z]{2,}`)
	ipv4Like  = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}\b`)
)

// errorText is a handler's error as its log line carries it. Handlers wrap
// their errors with ids, but what they wrap can quote personal data: a
// PostgreSQL error's message (invalid input syntax for type uuid: "…") gives
// way to its SQLSTATE and constraint, a panic's value to its type (a runtime
// error keeps its text), e-mail and IPv4 addresses to a placeholder, and the
// password to [redacted].
func (c *Consumer) errorText(err error) string {
	return maskErrorText(err, c.redact(err))
}

// SafeErrorText is err as a log line may carry it, masked as a handler's
// error is (Consumer.errorText): a PostgreSQL error as its SQLSTATE and
// constraint, a panic as its type, e-mail and IPv4 addresses as
// placeholders. For the work around a consumer (formsfeed's pulls) that
// logs errors of the same kinds.
func SafeErrorText(err error) string {
	if err == nil {
		return ""
	}
	return maskErrorText(err, err.Error())
}

func maskErrorText(err error, text string) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		safe := "PostgreSQL error (SQLSTATE " + pgErr.Code + ")"
		if pgErr.ConstraintName != "" {
			safe = "PostgreSQL error (SQLSTATE " + pgErr.Code + ", constraint " + pgErr.ConstraintName + ")"
		}
		if inner := pgErr.Error(); strings.Contains(text, inner) {
			text = strings.ReplaceAll(text, inner, safe)
		} else {
			text = safe
		}
	}
	var p panicError
	if errors.As(err, &p) {
		text = p.logText()
	}
	text = emailLike.ReplaceAllString(text, "[e-mail]")
	return ipv4Like.ReplaceAllString(text, "[ip]")
}
