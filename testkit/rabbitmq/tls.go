// Bu dosya skylab-kulubu/core-backend@8ca61f96 internal/testrabbitmq/tls.go
// dosyasından taşınmıştır.

package rabbitmq

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// ServerName is the one name in the broker's TLS certificate, a DNS name and
// no IP address, as the platform's certificate names the broker by its host
// name alone (OpenBao role: allow_ip_sans=false). localhost resolves to
// 127.0.0.1, where the listeners are published.
const ServerName = "localhost"

// tlsConf is the broker's TLS listener as ops sets it up (hub
// ops/wizards/rabbitmq/tls.conf): AMQP over TLS on 5671, the certificate
// (with the intermediate CA after it) and the key in files of their own, the
// root CA in cacertfile, no client certificate asked for, TLS 1.3 and 1.2.
// The plain listener stays, as it does while Forms moves over.
const tlsConf = `listeners.ssl.default = 5671
ssl_options.cacertfile = /etc/rabbitmq/tls/ca.crt
ssl_options.certfile = /etc/rabbitmq/tls/cert.pem
ssl_options.keyfile = /etc/rabbitmq/tls/key.pem
ssl_options.verify = verify_none
ssl_options.fail_if_no_peer_cert = false
ssl_options.versions.1 = tlsv1.3
ssl_options.versions.2 = tlsv1.2
`

// Chain is a server certificate from a two-tier CA like the platform's
// (OpenBao: a root that signs only the intermediate, the intermediate that
// signs the servers'), as PEM.
type Chain struct {
	// RootPEM is the root CA alone: what a client trusts.
	RootPEM []byte
	// CertPEM is the server's certificate and then the intermediate CA's:
	// what the server presents.
	CertPEM []byte
	// LeafPEM is the server's certificate alone.
	LeafPEM []byte
	// KeyPEM is the server certificate's key (PKCS #8).
	KeyPEM []byte
}

// NewChain issues a server certificate for the DNS name dnsName (and no other
// name) under a new root and intermediate CA, valid for a day.
func NewChain(t testing.TB, dnsName string) Chain {
	t.Helper()
	rootKey, root := newCA(t, "skykit test root CA", nil, nil)
	intermediateKey, intermediate := newCA(t, "skykit test intermediate CA", root, rootKey)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial(t),
		Subject:      pkix.Name{CommonName: dnsName},
		DNSNames:     []string{dnsName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, intermediate, &key.PublicKey, intermediateKey)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	leaf := pemCert(der)
	return Chain{
		RootPEM: pemCert(root.Raw),
		CertPEM: append(append([]byte{}, leaf...), pemCert(intermediate.Raw)...),
		LeafPEM: leaf,
		KeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}),
	}
}

// writeTLS writes the broker's files under dir: tls/ca.crt (the root CA),
// tls/cert.pem (a certificate for ServerName, then the intermediate CA that
// signed it), tls/key.pem (its key) and 90-tls.conf. The files are readable
// by the image's rabbitmq user once copied in.
func writeTLS(t testing.TB, dir string) {
	t.Helper()
	chain := NewChain(t, ServerName)
	tlsDir := filepath.Join(dir, "tls")
	if err := os.Mkdir(tlsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string][]byte{
		filepath.Join(tlsDir, "ca.crt"):   chain.RootPEM,
		filepath.Join(tlsDir, "cert.pem"): chain.CertPEM,
		filepath.Join(tlsDir, "key.pem"):  chain.KeyPEM,
		filepath.Join(dir, "90-tls.conf"): []byte(tlsConf),
	} {
		// Test keys only; the broker runs as another user than the one
		// docker cp gives the files to.
		if err := os.WriteFile(name, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// UntrustedCAFile writes a CA certificate, as PEM, that signed nothing the
// broker shows, and returns its file.
func UntrustedCAFile(t testing.TB) string {
	t.Helper()
	_, cert := newCA(t, "skykit untrusted CA", nil, nil)
	file := filepath.Join(t.TempDir(), "untrusted-ca.crt")
	if err := os.WriteFile(file, pemCert(cert.Raw), 0o644); err != nil {
		t.Fatal(err)
	}
	return file
}

// newCA is a new CA valid for a day: self-signed without a parent, else
// signed by the parent and allowed to sign end certificates only.
func newCA(t testing.TB, name string, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          serial(t),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	signer, signerKey := template, key
	if parent != nil {
		template.MaxPathLenZero = true
		signer, signerKey = parent, parentKey
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signerKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

// serial is a random certificate serial number.
func serial(t testing.TB) *big.Int {
	t.Helper()
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 63))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func pemCert(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
