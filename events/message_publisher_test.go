package events_test

import (
	"context"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/skylab-kulubu/skykit-go/events"
	"github.com/skylab-kulubu/skykit-go/testkit/rabbitmq"
)

// testMessagePublisher publishes messages the caller made on a named
// publishing connection, as a process with commands to send does: each
// confirmed and delivered as it was made, an unroutable one returned, one on
// an exchange the user may not write to refused without costing the
// connection, and after the broker drops the connection the next publish
// dials again.
func testMessagePublisher(t *testing.T, broker *rabbitmq.Broker, config events.Broker) {
	admin := broker.Admin(t)
	if err := admin.ExchangeDeclare("core.events", "topic", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.QueueDeclare("core.commands", true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	if err := admin.QueueBind("core.commands", "core.command.add", "core.events", false, nil); err != nil {
		t.Fatal(err)
	}
	const name = "core-backend-relay"
	conn := events.NewNamedPublishConnection(config, name)
	defer conn.Close()
	pub := events.NewMessagePublisher(conn, "core.events")
	defer pub.Close()
	if open, _ := conn.State(); open {
		t.Fatal("open before the first publish")
	}
	msg := func(id string) amqp.Publishing {
		return amqp.Publishing{
			ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: id,
			Type: "com.example.command", AppId: "relay", Headers: amqp.Table{"version": int32(3)}, Body: []byte(`{"id":"` + id + `"}`),
		}
	}
	ctx := context.Background()

	if err := pub.Publish(ctx, "core.command.add", msg("c1")); err != nil {
		t.Fatal(err)
	}
	d := get(t, broker, "core.commands")
	if d.MessageId != "c1" || d.ContentType != "application/json" || d.Type != "com.example.command" || d.AppId != "relay" ||
		d.DeliveryMode != amqp.Persistent || d.Headers["version"] != int32(3) || string(d.Body) != `{"id":"c1"}` {
		t.Fatalf("not delivered as made: %+v", d)
	}
	if open, blocked := conn.State(); !open || blocked {
		t.Fatalf("state open %v blocked %v", open, blocked)
	}
	if n := connections(t, broker, name); n != 1 {
		t.Fatalf("%d connections named %s, want 1", n, name)
	}

	if err := pub.Publish(ctx, "core.command.nowhere", msg("c2")); events.PublishFailure(err) != "returned" {
		t.Fatalf("unroutable: %v", err)
	}
	refused := events.NewMessagePublisher(conn, "test.events")
	defer refused.Close()
	if err := refused.Publish(ctx, "core.command.add", msg("c3")); events.PublishFailure(err) != "closed" {
		t.Fatalf("without the permission: %v", err)
	}
	if err := pub.Publish(ctx, "core.command.add", msg("c4")); err != nil {
		t.Fatalf("after a refusal on another channel: %v", err)
	}
	if d := get(t, broker, "core.commands"); d.MessageId != "c4" {
		t.Fatalf("after a refusal: %q", d.MessageId)
	}
	if n := connections(t, broker, name); n != 1 {
		t.Fatalf("%d connections named %s after a refusal, want 1", n, name)
	}

	broker.Ctl(t, "close_all_user_connections", coreUser, "test: dropped")
	deadline := time.Now().Add(10 * time.Second)
	for open, _ := conn.State(); open; open, _ = conn.State() {
		if time.Now().After(deadline) {
			t.Fatal("still open after the broker dropped it")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := pub.Publish(ctx, "core.command.add", msg("c5")); err != nil {
		t.Fatalf("after the broker dropped the connection: %v", err)
	}
	if d := get(t, broker, "core.commands"); d.MessageId != "c5" {
		t.Fatalf("after a reconnect: %q", d.MessageId)
	}
	if open, _ := conn.State(); !open {
		t.Fatal("not open after a reconnect")
	}
	if n := connections(t, broker, name); n != 1 {
		t.Fatalf("%d connections named %s after a reconnect, want 1", n, name)
	}
}

// testDialTLS dials as a process with a queue loop of its own does, and
// publishes on a named connection, both over TLS against the root CA alone
// (the broker presents the intermediate), the broker seeing both so.
func testDialTLS(t *testing.T, broker *rabbitmq.Broker, config events.Broker) {
	secure := config
	secure.Host, secure.Port, secure.TLS, secure.CACertFile = rabbitmq.ServerName, broker.TLSPort, true, broker.CAFile
	admin := broker.Admin(t)
	if _, err := admin.QueueDeclare("core.dial", true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Publish("", "core.dial", false, false, amqp.Publishing{MessageId: "d1", Body: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	if err := admin.ExchangeDeclare("core.events", "topic", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.QueueDeclare("core.secure", true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	if err := admin.QueueBind("core.secure", "core.command.secure", "core.events", false, nil); err != nil {
		t.Fatal(err)
	}

	conn, err := events.Dial(secure, "core-backend-worker")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		d, ok, err := ch.Get("core.dial", true)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			if d.MessageId != "d1" {
				t.Fatalf("got %q", d.MessageId)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("nothing read over TLS")
		}
		time.Sleep(50 * time.Millisecond)
	}

	publishing := events.NewNamedPublishConnection(secure, "core-backend-relay-secure")
	defer publishing.Close()
	pub := events.NewMessagePublisher(publishing, "core.events")
	defer pub.Close()
	if err := pub.Publish(context.Background(), "core.command.secure", amqp.Publishing{MessageId: "t1", Body: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	if d := get(t, broker, "core.secure"); d.MessageId != "t1" {
		t.Fatalf("over TLS: %q", d.MessageId)
	}
	for _, name := range []string{"core-backend-worker", "core-backend-relay-secure"} {
		if n := tlsConnections(t, broker, name); n != 1 {
			t.Fatalf("the broker sees %d connections named %s over TLS, want 1", n, name)
		}
	}
}

// testDialTLSRefused: a broker that cannot show the trusted chain and the
// name is refused by Dial and by a publish, which says why without the
// password; so is plain AMQP to the TLS listener.
func testDialTLSRefused(t *testing.T, broker *rabbitmq.Broker, config events.Broker) {
	for name, change := range map[string]func(*events.Broker){
		"another CA": func(c *events.Broker) { c.CACertFile = rabbitmq.UntrustedCAFile(t) },
		// The address the listener is on: the certificate names no IP
		// address.
		"another name":     func(c *events.Broker) { c.Host = broker.Host },
		"the system roots": func(c *events.Broker) { c.CACertFile = "" },
	} {
		t.Run(name, func(t *testing.T) {
			secure := config
			secure.Host, secure.Port, secure.TLS, secure.CACertFile = rabbitmq.ServerName, broker.TLSPort, true, broker.CAFile
			change(&secure)
			conn, err := events.Dial(secure, "core-backend-worker")
			if err == nil {
				_ = conn.Close()
				t.Fatal("connected to a broker it could not verify")
			}
			if !strings.Contains(err.Error(), "certificate") || strings.Contains(err.Error(), corePassword) {
				t.Fatalf("the error does not say why, or says too much: %v", err)
			}
			publishing := events.NewNamedPublishConnection(secure, "core-backend-relay-refused")
			defer publishing.Close()
			pub := events.NewMessagePublisher(publishing, "core.events")
			defer pub.Close()
			err = pub.Publish(context.Background(), "core.command.add", amqp.Publishing{MessageId: "r1", Body: []byte("{}")})
			if events.PublishFailure(err) != "not_connected" || strings.Contains(err.Error(), corePassword) {
				t.Fatalf("published to a broker it could not verify: %v", err)
			}
			if open, _ := publishing.State(); open {
				t.Fatal("open to a broker it could not verify")
			}
		})
	}
	t.Run("plain AMQP to the TLS listener", func(t *testing.T) {
		plain := config
		plain.Port = broker.TLSPort
		conn, err := events.Dial(plain, "core-backend-worker")
		if err == nil {
			_ = conn.Close()
			t.Fatal("plain AMQP connected to the TLS listener")
		}
	})
}

// connections counts the vhost's connections named name.
func connections(t *testing.T, broker *rabbitmq.Broker, name string) int {
	t.Helper()
	n := 0
	for _, line := range strings.Split(broker.Ctl(t, "list_connections", "-p", rabbitmq.Vhost, "client_properties"), "\n") {
		if strings.Contains(line, `"`+name+`"`) {
			n++
		}
	}
	return n
}

// tlsConnections counts the vhost's connections named name that came over
// TLS.
func tlsConnections(t *testing.T, broker *rabbitmq.Broker, name string) int {
	t.Helper()
	n := 0
	for _, line := range strings.Split(broker.Ctl(t, "list_connections", "-p", rabbitmq.Vhost, "client_properties", "ssl"), "\n") {
		if strings.Contains(line, `"`+name+`"`) && strings.HasSuffix(strings.TrimSpace(line), "true") {
			n++
		}
	}
	return n
}
