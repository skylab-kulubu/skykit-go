// Bu dosya skylab-kulubu/core-backend@8ca61f96 internal/testrabbitmq/rabbitmq.go
// dosyasından uyarlanmıştır.

// Package rabbitmq is a disposable real RabbitMQ for integration tests: a
// container of the test's own (docker run, no testcontainers), removed with
// its volumes when the test ends. It listens for plain AMQP and for AMQP over
// TLS, with a certificate from a two-tier CA like the platform's (tls.go).
//
// A service describes its fixture once (Fixture) and calls Start in its
// tests. Without Docker the test is skipped; a CI that must run the broker
// tests fails on a skip.
package rabbitmq

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// DefaultImage is RabbitMQ 4.2, the image (and digest) e-skylab-keycloak's
// integration tests run, so both sides test against the same broker.
const DefaultImage = "rabbitmq:4.2-management-alpine@sha256:643139a7e9b4d7e2c1d6a06295d0296c3c58e5de7666a09630b4564a15c951cd"

// DefaultName is a Fixture's Name when it has none.
const DefaultName = "skykit"

// Fixture is a service's RabbitMQ for its tests. The zero Fixture starts
// DefaultImage in a container named skykit-rabbitmq-test-<n>.
type Fixture struct {
	// Name prefixes the container (<Name>-rabbitmq-test-<n>): lower-case
	// letters, digits and -, starting with a letter. "" is DefaultName.
	Name string
	// Image is the RabbitMQ image; "" is DefaultImage.
	Image string
	// ImageEnv names a variable that, when set, replaces Image
	// (CORE_TEST_RABBITMQ_IMAGE).
	ImageEnv string
}

var validName = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

func (f Fixture) image() string {
	if f.ImageEnv != "" {
		if image := os.Getenv(f.ImageEnv); image != "" {
			return image
		}
	}
	if f.Image != "" {
		return f.Image
	}
	return DefaultImage
}

// Vhost is the vhost the broker starts with, the one ops sets up.
const Vhost = "skylab"

// Broker is a running broker. Its administrator may do anything on Vhost;
// tests set up the topology with it, as ops does.
type Broker struct {
	Container string
	Host      string
	// Port is the plain AMQP listener, TLSPort the one over TLS: its
	// certificate names ServerName alone and chains, through an
	// intermediate CA the broker presents with it, to the root CA in
	// CAFile.
	Port     int
	TLSPort  int
	CAFile   string
	admin    string
	password string
}

// Start launches the broker and registers its removal with t. Tests are
// skipped when Docker is unavailable.
func (f Fixture) Start(t testing.TB) *Broker {
	t.Helper()
	name := f.Name
	if name == "" {
		name = DefaultName
	}
	if !validName.MatchString(name) {
		t.Fatalf("rabbitmq fixture: name %q: lower-case letters, digits and -, starting with a letter", name)
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not available")
	}
	image := f.image()
	b := &Broker{
		Container: fmt.Sprintf("%s-rabbitmq-test-%d", name, time.Now().UnixNano()),
		admin:     "test-admin",
		password:  "test-admin-password",
	}
	// The image declares /var/lib/rabbitmq a VOLUME; a tmpfs there keeps
	// the test from leaving an anonymous volume behind and the queues'
	// logs in memory. The TLS listener's files are copied in before the
	// broker starts (no bind mount: the test's temporary directory need
	// not be shared with Docker).
	files := t.TempDir()
	writeTLS(t, files)
	b.CAFile = filepath.Join(files, "tls", "ca.crt")
	create := exec.Command("docker", "create", "--rm", "--name", b.Container,
		"--memory", "512m",
		"--tmpfs", "/var/lib/rabbitmq",
		"-e", "RABBITMQ_DEFAULT_USER="+b.admin,
		"-e", "RABBITMQ_DEFAULT_PASS="+b.password,
		"-e", "RABBITMQ_DEFAULT_VHOST="+Vhost,
		"-p", "127.0.0.1::5672",
		"-p", "127.0.0.1::5671",
		image)
	if out, err := create.CombinedOutput(); err != nil {
		t.Skipf("docker create rabbitmq: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", b.Container).Run() })
	for _, cp := range [][2]string{
		{filepath.Join(files, "tls"), b.Container + ":/etc/rabbitmq/tls"},
		{filepath.Join(files, "90-tls.conf"), b.Container + ":/etc/rabbitmq/conf.d/90-tls.conf"},
	} {
		if out, err := exec.Command("docker", "cp", cp[0], cp[1]).CombinedOutput(); err != nil {
			t.Fatalf("docker cp %s: %v %s", cp[1], err, out)
		}
	}
	if out, err := exec.Command("docker", "start", b.Container).CombinedOutput(); err != nil {
		t.Fatalf("docker start rabbitmq: %v %s", err, out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for b.Port == 0 || b.TLSPort == 0 {
		if ctx.Err() != nil {
			t.Fatal("rabbitmq ports were not published before timeout")
		}
		out, err := exec.Command("docker", "port", b.Container, "5672/tcp").CombinedOutput()
		if err == nil {
			b.Host, b.Port = published(out)
		}
		out, err = exec.Command("docker", "port", b.Container, "5671/tcp").CombinedOutput()
		if err == nil {
			_, b.TLSPort = published(out)
		}
		if b.Port == 0 || b.TLSPort == 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	var lastErr error
	for ctx.Err() == nil {
		conn, err := b.dial(b.admin, b.password)
		if err == nil {
			_ = conn.Close()
			// The administrator answers once the node has booted; the
			// CLI below waits for the same.
			b.Ctl(t, "await_startup")
			return b
		}
		lastErr = err
		time.Sleep(250 * time.Millisecond)
	}
	logs, _ := exec.Command("docker", "logs", "--tail", "50", b.Container).CombinedOutput()
	t.Fatalf("rabbitmq never became ready: %v\n%s", lastErr, logs)
	return nil
}

func published(out []byte) (string, int) {
	for _, line := range strings.Split(string(out), "\n") {
		address := strings.TrimSpace(line)
		if address == "" {
			continue
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			continue
		}
		n, err := strconv.Atoi(port)
		if err != nil {
			continue
		}
		return host, n
	}
	return "", 0
}

func (b *Broker) dial(user, password string) (*amqp.Connection, error) {
	return amqp.DialConfig("amqp://"+net.JoinHostPort(b.Host, strconv.Itoa(b.Port))+"/", amqp.Config{
		SASL:  []amqp.Authentication{&amqp.PlainAuth{Username: user, Password: password}},
		Vhost: Vhost,
		Dial:  amqp.DefaultDial(5 * time.Second),
	})
}

// Admin opens a channel as the administrator; Cleanup closes it.
func (b *Broker) Admin(t testing.TB) *amqp.Channel {
	t.Helper()
	conn, err := b.dial(b.admin, b.password)
	if err != nil {
		t.Fatalf("rabbitmq admin connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("rabbitmq admin channel: %v", err)
	}
	return ch
}

// Ctl runs rabbitmqctl in the container and returns its output.
func (b *Broker) Ctl(t testing.TB, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", append([]string{"exec", b.Container, "rabbitmqctl", "--quiet"}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("rabbitmqctl %s: %v %s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// AddUser creates a user with the given permissions on Vhost (regular
// expressions, as rabbitmqctl set_permissions takes them).
func (b *Broker) AddUser(t testing.TB, user, password, configure, write, read string) {
	t.Helper()
	b.Ctl(t, "add_user", user, password)
	b.Ctl(t, "set_permissions", "-p", Vhost, user, configure, write, read)
}
