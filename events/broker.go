// Bu dosya skylab-kulubu/core-backend@8ca61f96 internal/events/config.go ve
// internal/events/tls.go dosyalarından uyarlanmıştır.

// Package events is a service's side of the broker (ADR-0071): the consumer
// of Integration events, which reads the queues ops sets up on RabbitMQ,
// hands each event to the handler registered for its queue, and records the
// event's source and id in the same database transaction as the handler's
// writes, so a repeat delivery has no second effect; and the publishing
// side, one connection of its own (PublishConnection) with a channel per
// job: a delivery's copy for a delayed retry to the service's retry exchange
// (Options.RetryExchange, retry.go) and the service's own events
// (Publisher), both with publisher confirms. A process with a queue loop of
// its own dials as the consumer does (Dial) and publishes other messages,
// such as commands and their results, with the same confirms
// (MessagePublisher). It never declares an exchange or a queue: a service's
// RabbitMQ user may only read its own queues and write to its retry
// exchange and its own events' exchange.
//
// The service keeps what is its own: the switch that turns the consumer on,
// the queues and their handlers, a decoder for a publisher that does not
// send CloudEvents, and the name of its retry exchange. The metrics are one
// family for every service, skylab_events_*; the scrape target tells the
// services apart.
package events

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

const (
	// HostEnv, PortEnv, VhostEnv, UsernameEnv and PasswordEnv are the
	// broker and the service's user on it; in a deployment they are
	// OpenBao references (ADR-0049). The user name is a secret's too: it
	// alternates between <service>_a and <service>_b when the password
	// rotates.
	HostEnv     = "RABBITMQ_HOST"
	PortEnv     = "RABBITMQ_PORT"
	VhostEnv    = "RABBITMQ_VHOST"
	UsernameEnv = "RABBITMQ_USERNAME"
	PasswordEnv = "RABBITMQ_PASSWORD"
	// TLSEnv turns TLS on with true. Off (the default), plain AMQP.
	TLSEnv = "RABBITMQ_TLS"
	// CACertFileEnv is the PEM file of the CA certificates trusted for the
	// broker. Unset, the system's roots.
	CACertFileEnv = "RABBITMQ_CA_CERT_FILE"
)

const (
	// DefaultPort is AMQP's without TLS; with TLS the default is
	// DefaultTLSPort.
	DefaultPort = 5672
	// DefaultTLSPort is AMQP's over TLS, the port when TLS is on and
	// RABBITMQ_PORT is not set. With TLS on, RABBITMQ_PORT may not be
	// DefaultPort, plain AMQP's.
	DefaultTLSPort = 5671
	// DefaultVhost is the one vhost ops sets up.
	DefaultVhost = "skylab"
)

// Broker is how a service reaches RabbitMQ. Password is never printed.
//
// TLS to the broker (ADR-0071's 2026-12-04 addendum): the broker's
// certificate comes from the platform's internal CA and names the broker by
// Host. With TLS on, every connection (the consumer's and the publishing
// one) is AMQP over TLS and verifies the broker's chain against CACertFile
// and its name against Host; a broker that cannot show both is refused like
// one that is down.
type Broker struct {
	Host     string
	Port     int
	Vhost    string
	Username string
	Password string
	// TLS turns on AMQP over TLS (TLSEnv); CACertFile is the PEM file of
	// the CAs trusted for the broker, empty for the system's roots.
	TLS        bool
	CACertFile string
	// ConnectionName names the connections in the management UI: the
	// consumer's is ConnectionName ("core-backend"), the publishing one
	// ConnectionName-publisher. Empty names none.
	ConnectionName string
}

// BrokerFromEnv reads the RABBITMQ_* variables; the service calls it once
// its own switch has turned the broker on. The host, the user name and the
// password are required. A value it cannot read is an error, which names the
// variable and never the value. With TLS on the CA file is read now, so a
// file that cannot be used stops startup with the variable's name; it is
// read again at every dial, so a CA file replaced in place is taken without
// a restart. With TLS on, a port left at plain AMQP's stops startup too: a
// TLS handshake there could never succeed, and the service would only keep
// retrying. ConnectionName is left for the service to set.
func BrokerFromEnv(getenv func(string) string) (Broker, error) {
	broker := Broker{Port: DefaultPort, Vhost: DefaultVhost}
	broker.Host = strings.TrimSpace(getenv(HostEnv))
	if broker.Host == "" || strings.ContainsAny(broker.Host, "/@: \t") {
		return Broker{}, fmt.Errorf("%s must be a host name", HostEnv)
	}
	if raw := strings.TrimSpace(getenv(PortEnv)); raw != "" {
		port, err := strconv.Atoi(raw)
		if err != nil || port < 1 || port > 65535 {
			return Broker{}, fmt.Errorf("%s must be a port number from 1 to 65535", PortEnv)
		}
		broker.Port = port
	}
	if raw := strings.TrimSpace(getenv(VhostEnv)); raw != "" {
		broker.Vhost = raw
	}
	broker.Username = strings.TrimSpace(getenv(UsernameEnv))
	if broker.Username == "" {
		return Broker{}, fmt.Errorf("%s is required", UsernameEnv)
	}
	// The password is taken as it is: OpenBao hands it over without
	// surrounding space, and trimming could change a valid one.
	broker.Password = getenv(PasswordEnv)
	if broker.Password == "" {
		return Broker{}, fmt.Errorf("%s is required", PasswordEnv)
	}
	if err := tlsFromEnv(getenv, &broker); err != nil {
		return Broker{}, err
	}
	return broker, nil
}

// tlsFromEnv reads TLSEnv and CACertFileEnv into broker.
func tlsFromEnv(getenv func(string) string, broker *Broker) error {
	switch raw := strings.TrimSpace(getenv(TLSEnv)); raw {
	case "", "false":
		return nil
	case "true":
		broker.TLS = true
	default:
		return fmt.Errorf("%s must be true or false", TLSEnv)
	}
	if strings.TrimSpace(getenv(PortEnv)) == "" {
		broker.Port = DefaultTLSPort
	} else if broker.Port == DefaultPort {
		return fmt.Errorf("%s=%d is plain AMQP's port; with %s=true leave it unset (%d) or set the broker's TLS port", PortEnv, DefaultPort, TLSEnv, DefaultTLSPort)
	}
	broker.CACertFile = strings.TrimSpace(getenv(CACertFileEnv))
	if broker.CACertFile == "" {
		return nil
	}
	_, err := readRoots(broker.CACertFile)
	return err
}

// readRoots is the pool of the certificates in the PEM file.
func readRoots(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file)
	if err != nil {
		var path *os.PathError
		if errors.As(err, &path) {
			err = path.Err
		}
		return nil, fmt.Errorf("%s: cannot read %s: %w", CACertFileEnv, file, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s: %s holds no PEM certificate", CACertFileEnv, file)
	}
	return roots, nil
}

// addr is the broker's host and port.
func (b Broker) addr() string {
	return net.JoinHostPort(b.Host, strconv.Itoa(b.Port))
}

// url is the broker's AMQP URI. It never carries the user or the password:
// they go as SASL PLAIN.
func (b Broker) url() string {
	if b.TLS {
		return "amqps://" + b.addr() + "/"
	}
	return "amqp://" + b.addr() + "/"
}

// tlsConfig is a new client TLS configuration for one dial (amqp091-go
// writes into the one it is given), nil without TLS: TLS 1.2 at least, the
// broker's chain against the CA file (else the system's roots), its name
// against Host.
func (b Broker) tlsConfig() (*tls.Config, error) {
	if !b.TLS {
		return nil, nil
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: b.Host}
	if b.CACertFile != "" {
		roots, err := readRoots(b.CACertFile)
		if err != nil {
			return nil, err
		}
		config.RootCAs = roots
	}
	return config, nil
}

// String is the startup line's summary: the broker, the transport, the vhost
// and the user, never the password.
func (b Broker) String() string {
	transport := ""
	if b.TLS {
		transport = " over TLS"
	}
	return fmt.Sprintf("%s%s vhost %q as %q", b.addr(), transport, b.Vhost, b.Username)
}

// GoString keeps %#v from printing the password.
func (b Broker) GoString() string { return "events.Broker{" + b.String() + "}" }
