package events

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skylab-kulubu/skykit-go/testkit/rabbitmq"
)

// The client's TLS configuration accepts a broker that presents a certificate
// for its host name with the intermediate CA, against a CA file holding the
// root alone, as the platform's PKI issues them; it refuses another host name
// and a broker that leaves the intermediate out. No broker is needed: a TLS
// listener in the test presents the chain.
func TestTLSConfigVerifiesTheBroker(t *testing.T) {
	const host = "sky-lab-sandbox-rabbitmq-abc123"
	chain := rabbitmq.NewChain(t, host)
	root := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(root, chain.RootPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		host      string
		presented []byte
		refusal   string
	}{
		"the chain and the name": {host: host, presented: chain.CertPEM},
		"another host name":      {host: "sky-lab-production-rabbitmq-def456", presented: chain.CertPEM, refusal: "certificate is valid for " + host},
		"no intermediate":        {host: host, presented: chain.LeafPEM, refusal: "certificate signed by unknown authority"},
	} {
		t.Run(name, func(t *testing.T) {
			cert, err := tls.X509KeyPair(tc.presented, chain.KeyPEM)
			if err != nil {
				t.Fatal(err)
			}
			listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				_ = conn.(*tls.Conn).Handshake()
				_ = conn.Close()
			}()

			client, err := Broker{Host: tc.host, TLS: true, CACertFile: root}.tlsConfig()
			if err != nil {
				t.Fatal(err)
			}
			conn, err := tls.Dial("tcp", listener.Addr().String(), client)
			if err == nil {
				_ = conn.Close()
			}
			switch {
			case tc.refusal == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.refusal != "" && (err == nil || !strings.Contains(err.Error(), tc.refusal)):
				t.Fatalf("want a refusal with %q, got %v", tc.refusal, err)
			}
		})
	}
}
