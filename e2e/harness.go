// Package e2e contains the end-to-end test harness and tests for
// GeoProxy.
//
// A "cluster" here = N (proxy + backend) pairs that mesh-peer with one
// another through real gRPC links. Each backend is a miniredis instance
// (in-process Redis emulator, fast enough that we can run dozens of
// these in CI).
//
// Tests interact with the proxies through go-redis as a real client,
// just like an application would.
package e2e

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/geoproxy/geoproxy/e2e/testcerts"
	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/proxy"
	"github.com/geoproxy/geoproxy/internal/server"
	syncpkg "github.com/geoproxy/geoproxy/internal/sync"
	"github.com/geoproxy/geoproxy/internal/wal"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Node bundles one proxy + its backend, exposing the client-facing
// address to the test.
type Node struct {
	Name        string
	Backend     *miniredis.Miniredis
	BackendAddr string
	Proxy       *server.Server
	SyncSrv     *syncpkg.Server
	PeerLinks   []*syncpkg.PeerLink
	Dispatcher  *proxy.Dispatcher
	WAL         *wal.WAL
	VStore      *crdt.VClockStore
	clientAddr  string

	tb testing.TB
}

// Cluster is a set of mesh-peered Nodes.
type Cluster struct {
	Nodes []*Node
	tb    testing.TB
}

// ClusterOptions tweaks NewCluster. Zero value gives the historical
// plaintext mesh; set TLS to exercise the production-shaped path.
type ClusterOptions struct {
	// TLS, when non-nil, builds an mTLS-protected mesh. Each Node
	// gets its own (cert, key) issued by TLS.PKI for replica id
	// "repN", and the server side is set to VerifyReplicaID — so a
	// peer that lies about its ReplicaId (vs cert) will be rejected.
	TLS *TLSOptions
}

// TLSOptions carries the PKI material the harness uses to wire up an
// mTLS mesh. NewClusterTLS is the convenience constructor that fills
// this in; tests can also build it manually to e.g. inject a foreign
// CA for negative tests.
type TLSOptions struct {
	PKI *testcerts.PKI
	// VerifyReplicaID toggles strict identity binding on the server
	// side. Defaults to true via NewClusterTLS.
	VerifyReplicaID bool
}

// NewCluster spins up size proxies, each with its own miniredis backend,
// fully mesh-connected over plaintext gRPC. All resources are cleaned
// up via t.Cleanup. This is the legacy constructor preserved for the
// majority of tests that don't need TLS coverage.
func NewCluster(tb testing.TB, size int) *Cluster {
	return NewClusterWith(tb, size, ClusterOptions{})
}

// NewClusterTLS spins up size proxies meshed with mTLS using a fresh
// in-process CA (see e2e/testcerts). Identity binding is on.
func NewClusterTLS(tb testing.TB, size int) *Cluster {
	tb.Helper()
	pki := testcerts.New(tb)
	return NewClusterWith(tb, size, ClusterOptions{
		TLS: &TLSOptions{PKI: pki, VerifyReplicaID: true},
	})
}

// NewClusterWith is the full-fat constructor.
func NewClusterWith(tb testing.TB, size int, opts ClusterOptions) *Cluster {
	tb.Helper()
	c := &Cluster{tb: tb}
	tmp := tb.TempDir()
	logger := zap.NewNop()
	if testing.Verbose() {
		logger, _ = zap.NewDevelopment()
	}

	// 1) bring up backends + dispatchers + sync servers
	for i := 0; i < size; i++ {
		name := fmt.Sprintf("rep%d", i)
		mr := miniredis.RunT(tb)
		be := backend.New(backend.Config{Addr: mr.Addr()})

		walDir := filepath.Join(tmp, name, "wal")
		metaPath := filepath.Join(tmp, name, "meta", "vclock.json")
		w, err := wal.Open(wal.Options{Dir: walDir})
		if err != nil {
			tb.Fatal(err)
		}
		vs, err := crdt.OpenVClockStore(metaPath)
		if err != nil {
			tb.Fatal(err)
		}
		router := proxy.NewRouter()
		disp := proxy.NewDispatcher(name, be, router, vs, w)
		if err := disp.Restore(); err != nil {
			tb.Fatal(err)
		}

		syncSrv := &syncpkg.Server{
			Local: name, Region: name,
			Dispatcher: disp, WAL: w, Logger: logger,
		}
		if opts.TLS != nil {
			certFile, keyFile := opts.TLS.PKI.IssueReplica(name)
			files := syncpkg.TLSFiles{
				CertFile:          certFile,
				KeyFile:           keyFile,
				CAFile:            opts.TLS.PKI.CAFile,
				RequireClientCert: true,
			}
			srvTLS, err := files.BuildServerTLS()
			if err != nil {
				tb.Fatalf("build server TLS for %s: %v", name, err)
			}
			syncSrv.TLS = srvTLS
			syncSrv.VerifyReplicaID = opts.TLS.VerifyReplicaID
		}
		if err := syncSrv.Listen(freePort(tb)); err != nil {
			tb.Fatal(err)
		}
		front := &server.Server{Addr: freePort(tb), Dispatcher: disp, Logger: logger}
		if err := front.Listen(); err != nil {
			tb.Fatal(err)
		}
		c.Nodes = append(c.Nodes, &Node{
			Name: name, Backend: mr, BackendAddr: mr.Addr(),
			Proxy: front, SyncSrv: syncSrv, Dispatcher: disp, WAL: w, VStore: vs,
			clientAddr: front.BoundAddr(),
			tb:         tb,
		})

		tb.Cleanup(func() {
			front.Shutdown()
			syncSrv.Shutdown()
			_ = w.Close()
			_ = vs.Close()
			_ = be.Close()
		})
	}
	// 2) mesh peer links
	for i, n := range c.Nodes {
		for j, peer := range c.Nodes {
			if i == j {
				continue
			}
			cfg := syncpkg.PeerLinkConfig{
				LocalReplica: n.Name, LocalRegion: n.Name,
				RemoteAddr: peer.SyncSrv.Addr(),
				Logger:     logger, Dispatcher: n.Dispatcher, WAL: n.WAL,
			}
			if opts.TLS != nil {
				cfg.TLS = mustClientTLS(tb, opts.TLS.PKI, n.Name)
			}
			link := syncpkg.NewPeerLink(cfg)
			link.Start()
			n.PeerLinks = append(n.PeerLinks, link)
			tb.Cleanup(link.Stop)
		}
	}
	// Wait briefly so peer-Hello handshakes settle before tests issue
	// commands. 200ms is more than enough on local TCP.
	time.Sleep(200 * time.Millisecond)
	return c
}

// mustClientTLS builds the client-side *tls.Config for replica `name`
// using cert material from pki. ServerName is "127.0.0.1" because the
// harness dials 127.0.0.1:port and our test certs include 127.0.0.1
// as an IP SAN. The (cert, key) pair carries the SPIFFE identity
// spiffe://geoproxy/replica/<name>; the receiving server cross-checks
// that against the Hello.ReplicaId we send.
func mustClientTLS(tb testing.TB, pki *testcerts.PKI, name string) *tls.Config {
	tb.Helper()
	certFile, keyFile := pki.IssueReplica(name)
	files := syncpkg.TLSFiles{
		CertFile:   certFile,
		KeyFile:    keyFile,
		CAFile:     pki.CAFile,
		ServerName: "127.0.0.1",
	}
	cfg, err := files.BuildClientTLS()
	if err != nil {
		tb.Fatalf("build client TLS for %s: %v", name, err)
	}
	return cfg
}

// Client returns a fresh go-redis client connected to node[i]'s
// proxy. The client is closed when the test ends.
func (c *Cluster) Client(i int) *redis.Client {
	c.tb.Helper()
	cli := redis.NewClient(&redis.Options{Addr: c.Nodes[i].clientAddr})
	c.tb.Cleanup(func() { _ = cli.Close() })
	return cli
}

// WaitConverged polls every node until the closure returns true on each
// node, or timeout. Used by tests to express "eventual consistency".
func (c *Cluster) WaitConverged(t testing.TB, timeout time.Duration, check func(n *Node) bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok := true
		for _, n := range c.Nodes {
			if !check(n) {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Diagnostic dump on timeout: every node's view of the relevant
	// state. Tests can interpret it; we just print enough to
	// distinguish "not propagated" from "merged wrong".
	for i, n := range c.Nodes {
		t.Logf("node[%d]=%s WAL nextSeq=%d targets=%v",
			i, n.Name, n.WAL.NextSeq(), n.WAL.Targets())
	}
	t.Fatalf("convergence timeout after %v", timeout)
}

// freePort grabs an OS-assigned free TCP port and returns "127.0.0.1:N".
func freePort(tb testing.TB) string {
	tb.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// Convenience: run a closure with a context that is cancelled at end.
func withCtx(tb testing.TB, fn func(ctx context.Context)) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fn(ctx)
}

// run all clients concurrently
func parallel(funcs ...func()) {
	var wg sync.WaitGroup
	for _, f := range funcs {
		wg.Add(1)
		fn := f
		go func() { defer wg.Done(); fn() }()
	}
	wg.Wait()
}
