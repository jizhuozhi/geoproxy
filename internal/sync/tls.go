// TLS / mTLS for cross-region replication.
//
// Why: GeoProxy's sync RPC carries WAL entries — including the values
// users SET into Redis, plus the (timestamp, vclock, origin) tuple that
// drives LWW. On a public/peered-VPC link, plaintext means a passive
// observer reads everything and an active attacker can flip the LWW
// winner by changing TimestampMs. So the production path is mTLS, and
// the replica_id a peer claims in Hello must be backed by its X.509
// identity (NOT just whatever string it sent).
//
// Identity binding: we accept replica_id from any of these (in order),
// so operators can choose what fits their PKI:
//
//   1. SPIFFE URI SAN  spiffe://geoproxy/replica/<id>
//   2. URI SAN         geoproxy://replica/<id>
//   3. DNS SAN         <id> or <id>.<anything>
//   4. CN              <id>
//
// VerifyReplicaID toggles strict mode. With it on, a Hello whose
// ReplicaId doesn't match the connecting cert's identity is rejected.

package sync

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
)

// TLSFiles is the file-based form of a TLS config, mirroring what we
// load from yaml. Use Build() to turn it into a *tls.Config.
type TLSFiles struct {
	// CertFile is this node's certificate (PEM). Required.
	CertFile string
	// KeyFile is the matching private key (PEM). Required.
	KeyFile string
	// CAFile is the CA bundle that signed peers' certificates. For
	// mTLS this is used as both the server's ClientCA pool and the
	// client's RootCA pool.
	CAFile string
	// RequireClientCert, if true, makes the server demand AND verify
	// a client certificate (true mTLS). Set this in production.
	RequireClientCert bool
	// ServerName overrides the SNI / cert verification host the
	// client uses when dialing. Default: derived from the dial addr.
	ServerName string
	// VerifyReplicaID makes Hello.ReplicaId be cross-checked against
	// the peer certificate's identity. Strongly recommended.
	VerifyReplicaID bool
}

// BuildServerTLS returns a *tls.Config for the gRPC server side. If
// f.CertFile is empty the function returns (nil, nil) — caller should
// fall back to plaintext (dev/test only).
func (f TLSFiles) BuildServerTLS() (*tls.Config, error) {
	if f.CertFile == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load server keypair: %w", err)
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	if f.RequireClientCert {
		pool, err := loadCAPool(f.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// BuildClientTLS returns a *tls.Config for the gRPC client side. If
// f.CertFile is empty the function returns (nil, nil); caller should
// fall back to plaintext.
func (f TLSFiles) BuildClientTLS() (*tls.Config, error) {
	if f.CertFile == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load client keypair: %w", err)
	}
	pool, err := loadCAPool(f.CAFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ServerName:   f.ServerName,
		MinVersion:   tls.VersionTLS12,
	}, nil
}

func loadCAPool(caFile string) (*x509.CertPool, error) {
	if caFile == "" {
		return nil, errors.New("ca_file required for mTLS verification")
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read ca: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("ca file %s contains no usable certs", caFile)
	}
	return pool, nil
}

// extractReplicaID returns the replica identity carried by cert, trying
// SPIFFE URI SAN → custom URI SAN → DNS SAN → CN, in that order.
// Returns "" if no recognisable identity is present.
//
// Examples accepted:
//
//	URI:  spiffe://geoproxy/replica/rep0       → "rep0"
//	URI:  geoproxy://replica/rep0              → "rep0"
//	DNS:  rep0                                 → "rep0"
//	DNS:  rep0.geoproxy.svc.cluster.local      → "rep0"
//	CN:   rep0                                 → "rep0"
func extractReplicaID(cert *x509.Certificate) string {
	for _, u := range cert.URIs {
		switch {
		case u.Scheme == "spiffe" && strings.HasPrefix(u.Path, "/replica/"):
			return strings.TrimPrefix(u.Path, "/replica/")
		case u.Scheme == "geoproxy" && strings.HasPrefix(u.Path, "/replica/"):
			return strings.TrimPrefix(u.Path, "/replica/")
		}
	}
	for _, dns := range cert.DNSNames {
		// Use the leftmost label so "rep0.geoproxy.svc.cluster.local"
		// works as well as a bare "rep0".
		if i := strings.IndexByte(dns, '.'); i > 0 {
			return dns[:i]
		}
		if dns != "" {
			return dns
		}
	}
	if cn := cert.Subject.CommonName; cn != "" {
		return cn
	}
	return ""
}
