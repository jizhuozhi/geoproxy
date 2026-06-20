// Package testcerts mints a CA + per-replica leaf cert/key triples in
// memory, for the e2e TLS tests. We do this in code rather than
// shipping fixed PEM files because:
//
//   - validity windows on shipped fixtures rot;
//   - operators reading the test source can see exactly what identity
//     binding mode the tests rely on (SPIFFE URI SANs).
//
// One CA per call to NewPKI, so different tests can isolate trust
// roots (e.g. an "outsider" test that mints a leaf under a foreign CA
// and expects the server to reject it).
package testcerts

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// PKI is a freshly-minted CA with helpers to issue replica leaf certs.
type PKI struct {
	t      testing.TB
	dir    string
	caKey  *ecdsa.PrivateKey
	caCert *x509.Certificate
	CAFile string
}

// New creates a new ephemeral CA rooted at t.TempDir(). All on-disk
// material is removed automatically when the test ends.
func New(t testing.TB) *PKI {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ca key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "geoproxy-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("ca self-sign: %v", err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse ca: %v", err)
	}
	caFile := filepath.Join(dir, "ca.pem")
	writePEM(t, caFile, "CERTIFICATE", der)
	return &PKI{t: t, dir: dir, caKey: caKey, caCert: caCert, CAFile: caFile}
}

// IssueReplica returns (certFile, keyFile) for a leaf cert whose
// identity (SPIFFE URI SAN spiffe://geoproxy/replica/<id>) the server
// will check against the peer's Hello.ReplicaId.
//
// We embed the SPIFFE URI as a URI SAN, plus 127.0.0.1 / ::1 as IP
// SANs so the client's TLS server-name verification passes when
// dialing 127.0.0.1:N (the test setup uses ServerName="127.0.0.1").
func (p *PKI) IssueReplica(id string) (certFile, keyFile string) {
	p.t.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		p.t.Fatalf("leaf key: %v", err)
	}
	uri, _ := url.Parse(fmt.Sprintf("spiffe://geoproxy/replica/%s", id))
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: id},
		URIs:         []*url.URL{uri},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &leafKey.PublicKey, p.caKey)
	if err != nil {
		p.t.Fatalf("issue %s: %v", id, err)
	}
	certFile = filepath.Join(p.dir, id+".pem")
	keyFile = filepath.Join(p.dir, id+".key")
	writePEM(p.t, certFile, "CERTIFICATE", der)
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		p.t.Fatalf("marshal key: %v", err)
	}
	writePEM(p.t, keyFile, "EC PRIVATE KEY", keyDER)
	return certFile, keyFile
}

func writePEM(t testing.TB, path, kind string, der []byte) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := pem.Encode(f, &pem.Block{Type: kind, Bytes: der}); err != nil {
		t.Fatal(err)
	}
}
