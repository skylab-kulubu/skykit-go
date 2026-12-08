// Bu dosya skylab-kulubu/core-backend@8ca61f96 internal/events/consumer.go dosyasından taşınmıştır.

package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// DefaultPrefetch is how many unacked deliveries the broker hands one
	// queue's channel: 20 (ADR-0071 asks for a bounded prefetch; low volume,
	// a database write each).
	DefaultPrefetch = 20
	// DefaultConcurrency is how many of them are handled at once. Each
	// holds a database connection for its transaction, and a service's
	// pool is small: the rest wait in the prefetch.
	DefaultConcurrency = 2
	// minBackoff and maxBackoff bound the wait between two connection (or
	// channel) attempts, which doubles from the first to the second.
	minBackoff = time.Second
	maxBackoff = time.Minute
	// dialTimeout bounds the TCP connect and the AMQP handshake.
	dialTimeout = 10 * time.Second
	// heartbeat is AMQP's keep-alive: a broker gone silent is noticed in
	// about two of them.
	heartbeat = 10 * time.Second
)

// DefaultRetryDelays are the waits before the in-process retries of a
// transient failure: two quick ones for a blip. After the last the delivery
// goes to its wait queue for a delayed retry (DefaultRetryWaits, retry.go),
// and to the DLQ once those are spent too.
var DefaultRetryDelays = []time.Duration{time.Second, 5 * time.Second}

// Subscription is one queue the service reads and what it does with each
// event.
type Subscription struct {
	// Queue is the queue's name (core.forms); ops declares it.
	Queue string
	// Consumer names the events' records; empty is Queue.
	Consumer string
	// Decode reads a delivery; nil is DecodeCloudEvent.
	Decode Decoder
	// Handle does the work.
	Handle Handler
}

// Options are a Consumer's settings; zero values take the defaults.
type Options struct {
	Prefetch    int
	Concurrency int
	// RetryDelays replaces DefaultRetryDelays; tests shorten them.
	RetryDelays []time.Duration
	// RetryExchange is the direct exchange the service publishes a
	// delivery's copy to, by its wait queue's name, and the one its wait
	// queues dead-letter it back through, by the queue's name
	// (core.retry, skymail.retry). Required: the service's user may write
	// to its own retry exchange only, and ops sets one up per service.
	RetryExchange string
	// RetryWaits replaces DefaultRetryWaits: the wait queues it hands a
	// delivery to, in order. Each must be set up by ops
	// (WaitQueue(queue, wait)). An empty, non-nil list turns the delayed
	// retries off: the in-process ones spent, a delivery goes to the DLQ.
	RetryWaits []time.Duration
	// Publishing is the publishing connection the delayed retries' copies
	// go on, shared with the service's own events; nil: the consumer makes one of
	// its own and closes it when it stops.
	Publishing *PublishConnection
	// MinBackoff and MaxBackoff replace the reconnection bounds.
	MinBackoff, MaxBackoff time.Duration
	// Logger writes the log lines as slog records, with the context of
	// the work (the consumer span's, for a delivery's lines): the event's
	// name (events_handled) is the message, warn lines are warn, and the
	// trace_id and span_id of the span are members. It takes the place of
	// Logf.
	Logger *slog.Logger
	// Logf writes the log lines as JSON text ({"event":"events_handled",
	// ...}) when Logger is nil; nil logs nothing. For a service that has
	// no slog logger.
	Logf func(format string, args ...any)
}

// Consumer keeps a connection to the broker and a channel per subscription,
// and handles their deliveries. Subscribe before Run.
type Consumer struct {
	broker        Broker
	store         Store
	retryExchange string
	prefetch      int
	concurrency   int
	retryDelays   []time.Duration
	retryWaits    []time.Duration
	// retry publishes a delivery's copy to its wait queue; tests replace
	// it.
	retry      retryPublisher
	minBackoff time.Duration
	maxBackoff time.Duration
	log        lineLogger
	// dial opens the connection; tests point it elsewhere.
	dial func(Broker) (*amqp.Connection, error)

	mu      sync.Mutex
	started bool
	subs    []*subscription
	metrics *metrics
}

// subscription is a Subscription with its own counters' key.
type subscription struct {
	Subscription
}

// NewConsumer builds a consumer of broker that records events in store. It
// fails without options.RetryExchange.
func NewConsumer(broker Broker, store Store, options Options) (*Consumer, error) {
	if strings.TrimSpace(options.RetryExchange) == "" {
		return nil, errors.New("events: Options.RetryExchange is required (the service's retry exchange, such as core.retry)")
	}
	c := &Consumer{
		broker: broker, store: store, retryExchange: options.RetryExchange,
		prefetch: options.Prefetch, concurrency: options.Concurrency,
		retryDelays: options.RetryDelays, retryWaits: options.RetryWaits,
		minBackoff: options.MinBackoff, maxBackoff: options.MaxBackoff,
		log:  lineLogger{logger: options.Logger, logf: options.Logf},
		dial: dial,
	}
	if c.prefetch <= 0 {
		c.prefetch = DefaultPrefetch
	}
	if c.concurrency <= 0 {
		c.concurrency = DefaultConcurrency
	}
	if c.retryDelays == nil {
		c.retryDelays = DefaultRetryDelays
	}
	if c.retryWaits == nil {
		c.retryWaits = DefaultRetryWaits
	}
	waits := make([]string, len(c.retryWaits))
	for i, w := range c.retryWaits {
		waits[i] = WaitName(w)
	}
	c.metrics = newMetrics(waits)
	if options.Publishing != nil {
		c.retry = &brokerRetry{exchange: c.retryExchange, confirm: confirmChannel{conn: options.Publishing}}
	} else {
		c.retry = &brokerRetry{exchange: c.retryExchange, confirm: confirmChannel{conn: NewPublishConnection(broker)}, owned: true}
	}
	if c.minBackoff <= 0 {
		c.minBackoff = minBackoff
	}
	if c.maxBackoff < c.minBackoff {
		c.maxBackoff = max(maxBackoff, c.minBackoff)
	}
	return c, nil
}

// Subscribe adds a queue. It fails after Run, for a queue already added, and
// without a queue name or a handler.
func (c *Consumer) Subscribe(s Subscription) error {
	if strings.TrimSpace(s.Queue) == "" || s.Handle == nil {
		return errors.New("events: a subscription needs a queue and a handler")
	}
	if s.Consumer == "" {
		s.Consumer = s.Queue
	}
	if len(s.Consumer) > 100 {
		return errors.New("events: a consumer name is at most 100 bytes")
	}
	if s.Decode == nil {
		s.Decode = DecodeCloudEvent
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started {
		return errors.New("events: subscribe before Run")
	}
	for _, have := range c.subs {
		if have.Queue == s.Queue {
			return fmt.Errorf("events: queue %q subscribed twice", s.Queue)
		}
	}
	c.subs = append(c.subs, &subscription{s})
	c.metrics.addQueue(s.Queue)
	return nil
}

// dial is the consumer's connection, Broker.ConnectionName in the
// management UI.
func dial(broker Broker) (*amqp.Connection, error) { return Dial(broker, broker.ConnectionName) }

// Dial connects to broker as the consumer and the publishing connection do:
// the user's credentials passed as SASL PLAIN, never in a URL, so no error
// or log line can carry the password; AMQP's heartbeat; and with TLS on
// (Broker) AMQP over TLS that verifies the broker's chain against
// CACertFile (read again at every dial) and its name against Host, the TLS
// handshake sharing the dial's deadline. name is the connection's in the
// management UI; empty sets none.
//
// It is for a service that reads a queue with a loop of its own: the
// connection is the caller's, who closes it, learns of its loss from
// NotifyClose and dials again after a wait. A broker that is down, refuses
// the user or cannot show a trusted certificate for Host is an error, never
// a connection.
func Dial(broker Broker, name string) (*amqp.Connection, error) {
	tlsConfig, err := broker.tlsConfig()
	if err != nil {
		return nil, err
	}
	properties := amqp.NewConnectionProperties()
	if name != "" {
		properties.SetClientConnectionName(name)
	}
	return amqp.DialConfig(broker.url(), amqp.Config{
		SASL:            []amqp.Authentication{&amqp.PlainAuth{Username: broker.Username, Password: broker.Password}},
		Vhost:           broker.Vhost,
		Heartbeat:       heartbeat,
		Properties:      properties,
		Dial:            amqp.DefaultDial(dialTimeout),
		TLSClientConfig: tlsConfig,
	})
}

// Run connects, consumes every subscription, and reconnects with a growing
// wait whenever the connection is lost or cannot be made, until ctx ends. It
// never blocks the caller: a broker that is down leaves the service running, the
// log and /v1/metrics saying so. The channel closes once the connection is
// closed and every handler has returned; a delivery not acked by then goes
// back to its queue.
func (c *Consumer) Run(ctx context.Context) <-chan struct{} {
	c.mu.Lock()
	c.started = true
	subs := append([]*subscription(nil), c.subs...)
	c.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Every handler has returned by then: nothing publishes a copy.
		defer c.retry.close()
		wait := backoff{min: c.minBackoff, max: c.maxBackoff}
		for ctx.Err() == nil {
			conn, err := c.connect(ctx)
			if ctx.Err() != nil {
				if conn != nil {
					_ = conn.Close()
				}
				return
			}
			if err != nil {
				c.metrics.connectFailed()
				c.log.line(ctx, slog.LevelWarn, "events_connect_failed", slog.String("broker", c.broker.addr()), slog.String("error", c.errorText(err)))
				sleep(ctx, wait.next())
				continue
			}
			wait.reset()
			c.metrics.setConnected(true)
			c.log.line(ctx, slog.LevelInfo, "events_connected", slog.String("broker", c.broker.addr()), slog.String("vhost", c.broker.Vhost), slog.Int("queues", len(subs)))
			lost := c.serve(ctx, conn, subs)
			c.metrics.setConnected(false)
			_ = conn.Close()
			if ctx.Err() != nil {
				return
			}
			c.log.line(ctx, slog.LevelWarn, "events_connection_lost", slog.String("error", c.errorText(lost)))
			sleep(ctx, wait.next())
		}
	}()
	return done
}

// connect dials without holding up a shutdown: when ctx ends first, the
// connection that may still come is closed.
func (c *Consumer) connect(ctx context.Context) (*amqp.Connection, error) {
	type result struct {
		conn *amqp.Connection
		err  error
	}
	got := make(chan result, 1)
	go func() {
		conn, err := c.dial(c.broker)
		got <- result{conn, err}
	}()
	select {
	case r := <-got:
		return r.conn, r.err
	case <-ctx.Done():
		go func() {
			if r := <-got; r.conn != nil {
				_ = r.conn.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

// serve consumes every subscription on conn until the connection closes or
// ctx ends, and returns once every subscription has stopped.
func (c *Consumer) serve(ctx context.Context, conn *amqp.Connection, subs []*subscription) error {
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	connCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, s := range subs {
		wg.Go(func() { c.consume(connCtx, conn, s) })
	}
	var lost error
	select {
	case <-ctx.Done():
	case amqpErr, ok := <-closed:
		lost = errors.New("connection closed")
		if ok && amqpErr != nil {
			lost = amqpErr
		}
	}
	// A lost connection takes its channels with it: the handlers still
	// running are stopped (their transactions roll back) and their
	// deliveries return to the queue, to be delivered again.
	cancel()
	wg.Wait()
	return lost
}

// consume reads one subscription's queue on its own channel, opening the
// channel again with a growing wait when the broker closes it (a queue that
// is missing, a consumer the broker cancelled), until ctx ends.
func (c *Consumer) consume(ctx context.Context, conn *amqp.Connection, s *subscription) {
	wait := backoff{min: c.minBackoff, max: c.maxBackoff}
	for ctx.Err() == nil && !conn.IsClosed() {
		started, err := c.consumeChannel(ctx, conn, s)
		c.metrics.setConsuming(s.Queue, false)
		if ctx.Err() != nil || conn.IsClosed() {
			return
		}
		if started {
			wait.reset()
		}
		c.log.line(ctx, slog.LevelWarn, "events_channel_closed", slog.String("queue", s.Queue), slog.String("error", c.errorText(err)))
		sleep(ctx, wait.next())
	}
}

// consumeChannel opens a channel, consumes the queue and handles its
// deliveries, at most concurrency at once, until the channel closes or ctx
// ends. started says the consumer was registered.
func (c *Consumer) consumeChannel(ctx context.Context, conn *amqp.Connection, s *subscription) (started bool, err error) {
	ch, err := conn.Channel()
	if err != nil {
		return false, err
	}
	defer func() { _ = ch.Close() }()
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	cancelled := ch.NotifyCancel(make(chan string, 1))
	if err := ch.Qos(c.prefetch, 0, false); err != nil {
		return false, err
	}
	// No declare: the queue is ops' (ADR-0071), and the service's user may not
	// configure. A queue that is missing closes the channel (404).
	deliveries, err := ch.Consume(s.Queue, "", false, false, false, false, nil)
	if err != nil {
		return false, err
	}
	c.metrics.setConsuming(s.Queue, true)
	c.log.line(ctx, slog.LevelInfo, "events_consuming", slog.String("queue", s.Queue), slog.Int("prefetch", c.prefetch))

	// The handlers stop with the channel: a delivery of a closed channel
	// can no longer be acked, and the broker delivers it again.
	chCtx, stopHandlers := context.WithCancel(ctx)
	slots := make(chan struct{}, c.concurrency)
	var handlers sync.WaitGroup
	defer handlers.Wait()
	defer stopHandlers()
	for {
		select {
		case <-ctx.Done():
			return true, nil
		case amqpErr, ok := <-closed:
			return true, channelClosed(amqpErr, ok)
		case <-cancelled:
			return true, errConsumerCancelled
		case d, ok := <-deliveries:
			if !ok {
				return true, errors.New("deliveries ended")
			}
			// Both slots may be busy for a while (a handler in its
			// in-process retries, six seconds, then the publish of
			// its copy to a wait queue): a channel that closes in
			// between stops them now, and d, unsettled, goes back with
			// the rest.
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return true, nil
			case amqpErr, ok := <-closed:
				return true, channelClosed(amqpErr, ok)
			case <-cancelled:
				return true, errConsumerCancelled
			}
			handlers.Go(func() {
				defer func() { <-slots }()
				c.deliver(chCtx, s, d)
			})
		}
	}
}

var errConsumerCancelled = errors.New("the broker cancelled the consumer")

// channelClosed is the error of a channel's close notification.
func channelClosed(amqpErr *amqp.Error, ok bool) error {
	if ok && amqpErr != nil {
		return amqpErr
	}
	return errors.New("channel closed")
}

// redact keeps the password out of an error's text, whatever produced it.
func (c *Consumer) redact(err error) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	if c.broker.Password != "" {
		text = strings.ReplaceAll(text, c.broker.Password, "[redacted]")
	}
	return text
}

// backoff doubles from min to max, with up to a fifth more at random so
// replicas do not reconnect in step.
type backoff struct {
	min, max, current time.Duration
}

func (b *backoff) next() time.Duration {
	if b.current < b.min {
		b.current = b.min
	} else {
		b.current = min(b.current*2, b.max)
	}
	return b.current + time.Duration(rand.Int64N(int64(b.current)/5+1))
}

func (b *backoff) reset() { b.current = 0 }

// sleep waits d or until ctx ends, and reports whether it waited all of d.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
