package events

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func env(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func TestBrokerFromEnv(t *testing.T) {
	broker, err := BrokerFromEnv(env(map[string]string{
		HostEnv: "rabbitmq", UsernameEnv: "core_a", PasswordEnv: " s3cret pass ",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if broker.Host != "rabbitmq" || broker.Port != DefaultPort || broker.Vhost != DefaultVhost ||
		broker.Username != "core_a" || broker.Password != " s3cret pass " || broker.ConnectionName != "" {
		t.Fatalf("broker = %#v (password kept as given: %v)", broker, broker.Password == " s3cret pass ")
	}
	broker, err = BrokerFromEnv(env(map[string]string{
		HostEnv: "events.internal", PortEnv: "5673", VhostEnv: "other",
		UsernameEnv: "core_b", PasswordEnv: "p",
	}))
	if err != nil || broker.Port != 5673 || broker.Vhost != "other" || broker.addr() != "events.internal:5673" {
		t.Fatalf("broker = %#v, %v", broker, err)
	}
}

func TestBrokerFromEnvRefusesWhatItCannotRead(t *testing.T) {
	base := map[string]string{HostEnv: "rabbitmq", UsernameEnv: "core_a", PasswordEnv: "the-password"}
	for name, change := range map[string]map[string]string{
		"no host":       {HostEnv: ""},
		"host with url": {HostEnv: "amqp://core_a:x@rabbitmq"},
		"host:port":     {HostEnv: "rabbitmq:5672"},
		"port":          {PortEnv: "0"},
		"port text":     {PortEnv: "amqp"},
		"no user":       {UsernameEnv: " "},
		"no password":   {PasswordEnv: ""},
	} {
		values := map[string]string{}
		for k, v := range base {
			values[k] = v
		}
		for k, v := range change {
			values[k] = v
		}
		_, err := BrokerFromEnv(env(values))
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
		if !strings.Contains(err.Error(), "RABBITMQ_") || strings.Contains(err.Error(), "the-password") || strings.Contains(err.Error(), "amqp://") {
			t.Fatalf("%s: the error names no variable or carries a value: %v", name, err)
		}
	}
}

// The password appears in no summary, whatever verb prints the broker.
func TestBrokerNeverPrintsThePassword(t *testing.T) {
	broker := Broker{Host: "rabbitmq", Port: 5672, Vhost: "skylab", Username: "core_a", Password: "hunter2-secret", ConnectionName: "core-backend"}
	for _, text := range []string{broker.String(), fmt.Sprintf("%v", broker), fmt.Sprintf("%+v", broker), fmt.Sprintf("%#v", broker), fmt.Sprint(broker)} {
		if strings.Contains(text, "hunter2-secret") {
			t.Fatalf("printed the password: %s", text)
		}
	}
	if got := broker.String(); got != `rabbitmq:5672 vhost "skylab" as "core_a"` {
		t.Fatalf("String = %s", got)
	}
}

// TLS: off by default; on, amqps with the TLS port unless one is
// set, the broker's name from RABBITMQ_HOST, and the CA file read at startup
// and again at every dial.
func TestBrokerTLS(t *testing.T) {
	base := map[string]string{HostEnv: "sky-lab-sandbox-rabbitmq-abc123", UsernameEnv: "core_a", PasswordEnv: "p"}
	broker, err := BrokerFromEnv(env(base))
	if err != nil || broker.TLS || broker.Port != DefaultPort || broker.url() != "amqp://sky-lab-sandbox-rabbitmq-abc123:5672/" {
		t.Fatalf("default: %#v %v %s", broker, err, broker.url())
	}
	if tlsConfig, err := broker.tlsConfig(); tlsConfig != nil || err != nil {
		t.Fatalf("plain has a TLS configuration: %v %v", tlsConfig, err)
	}

	base[TLSEnv] = "true"
	broker, err = BrokerFromEnv(env(base))
	if err != nil || !broker.TLS || broker.Port != DefaultTLSPort || broker.CACertFile != "" {
		t.Fatalf("on: %#v %v", broker, err)
	}
	if got := broker.url(); got != "amqps://sky-lab-sandbox-rabbitmq-abc123:5671/" {
		t.Fatalf("url = %s", got)
	}
	if got := broker.String(); !strings.HasPrefix(got, "sky-lab-sandbox-rabbitmq-abc123:5671 over TLS vhost") {
		t.Fatalf("String = %s", got)
	}
	first, err := broker.tlsConfig()
	if err != nil || first.ServerName != "sky-lab-sandbox-rabbitmq-abc123" || first.MinVersion != tls.VersionTLS12 ||
		first.RootCAs != nil || first.InsecureSkipVerify {
		t.Fatalf("TLS configuration without a CA file: %+v %v", first, err)
	}
	if second, _ := broker.tlsConfig(); second == first {
		t.Fatal("a dial shares another's TLS configuration")
	}

	base[CACertFileEnv] = writeCA(t, "SKY LAB Test Root CA")
	base[PortEnv] = "5673"
	broker, err = BrokerFromEnv(env(base))
	if err != nil || broker.Port != 5673 || broker.CACertFile != base[CACertFileEnv] {
		t.Fatalf("CA file and port: %#v %v", broker, err)
	}
	withCA, err := broker.tlsConfig()
	if err != nil || withCA.RootCAs == nil || withCA.RootCAs.Equal(x509.NewCertPool()) {
		t.Fatalf("the CA file's pool: %v", err)
	}
}

// A TLS setting the service cannot use stops startup with the variable's name; a CA
// file that goes bad after startup fails the dial, not the process.
func TestBrokerRefusesTLSItCannotUse(t *testing.T) {
	dir := t.TempDir()
	notPEM := filepath.Join(dir, "not.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := map[string]string{HostEnv: "rabbitmq", UsernameEnv: "core_a", PasswordEnv: "the-password", TLSEnv: "true"}
	for name, change := range map[string]map[string]string{
		"flag":       {TLSEnv: "on"},
		"plain port": {PortEnv: "5672"},
		"no CA file": {CACertFileEnv: filepath.Join(dir, "missing.pem")},
		"not PEM":    {CACertFileEnv: notPEM},
		"directory":  {CACertFileEnv: dir},
	} {
		values := map[string]string{}
		for k, v := range base {
			values[k] = v
		}
		for k, v := range change {
			values[k] = v
		}
		_, err := BrokerFromEnv(env(values))
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
		if !strings.Contains(err.Error(), "RABBITMQ_") || strings.Contains(err.Error(), "the-password") {
			t.Fatalf("%s: %v", name, err)
		}
	}

	good := writeCA(t, "SKY LAB Test Root CA")
	broker, err := BrokerFromEnv(env(map[string]string{
		HostEnv: "rabbitmq", UsernameEnv: "core_a", PasswordEnv: "p", TLSEnv: "true", CACertFileEnv: good,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(good, []byte("replaced badly"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.tlsConfig(); err == nil || !strings.Contains(err.Error(), CACertFileEnv) {
		t.Fatalf("a CA file gone bad: %v", err)
	}
	if _, err := dial(broker); err == nil || !strings.Contains(err.Error(), CACertFileEnv) {
		t.Fatalf("dial with a CA file gone bad: %v", err)
	}
}

// writeCA writes a new self-signed CA certificate as PEM and returns its
// file.
func writeCA(t *testing.T, name string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}
