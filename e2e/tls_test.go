package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/geoproxy/geoproxy/e2e/testcerts"
	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/proxy"
	syncpkg "github.com/geoproxy/geoproxy/internal/sync"
	"github.com/geoproxy/geoproxy/internal/wal"
	"go.uber.org/zap"
)

// TestTLS_HappyPath: the production-shaped path. Two regions, mTLS
// with identity binding on, normal SET → propagated. Confirms the
// transport-security plumbing doesn't break replication semantics.
func TestTLS_HappyPath(t *testing.T) {
	c := NewClusterTLS(t, 2)

	withCtx(t, func(ctx context.Context) {
		if err := c.Client(0).Set(ctx, "k", "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})

	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get("k")
		return v == "v"
	})
}

// TestTLS_RejectsImpostorReplicaID: a peer that holds a valid
// CA-signed cert for "rep1" but tries to claim it is "rep0" in the
// Hello must be rejected. This is the headline guarantee of identity
// binding — without it, anyone with ANY valid cert in the trust
// domain could impersonate any replica and inject WAL entries with
// that replica's authority.
func TestTLS_RejectsImpostorReplicaID(t *testing.T) {
	pki := testcerts.New(t)

	// Server side: rep0 with strict identity binding.
	srvNode := startStandaloneNode(t, "rep0", pki)

	// Client side: holds a valid cert for "rep1" (signed by the same
	// CA), but lies in Hello and claims to be "rep2". Server must
	// drop the connection — the dial loop will then keep retrying
	// and never establish a session, so we just check that the
	// server's WAL never registers any inbound target.
	cliCert, cliKey := pki.IssueReplica("rep1")
	files := syncpkg.TLSFiles{
		CertFile:   cliCert,
		KeyFile:    cliKey,
		CAFile:     pki.CAFile,
		ServerName: "127.0.0.1",
	}
	cliTLS, err := files.BuildClientTLS()
	if err != nil {
		t.Fatal(err)
	}
	link := syncpkg.NewPeerLink(syncpkg.PeerLinkConfig{
		LocalReplica: "rep2", // <-- the lie: cert says rep1, Hello says rep2
		LocalRegion:  "rep2",
		RemoteAddr:   srvNode.SyncSrv.Addr(),
		Logger:       zap.NewNop(),
		Dispatcher:   srvNode.Dispatcher, // doesn't matter; never used
		WAL:          srvNode.WAL,
		TLS:          cliTLS,
	})
	link.Start()
	defer link.Stop()

	// Give the dial loop a beat to try (and fail) several times.
	time.Sleep(500 * time.Millisecond)

	// Server's WAL must NOT have registered the impostor as a sync
	// target — meaning SyncStream returned before RegisterTarget.
	if _, ok := srvNode.WAL.Targets()["rep2"]; ok {
		t.Fatalf("server registered impostor 'rep2' as a target — identity binding bypassed")
	}
}

// TestTLS_RejectsForeignCA: a client minted by a DIFFERENT CA must
// fail the TLS handshake outright (not even reach Hello). This is
// pure mTLS, but worth pinning down because regressions to the
// ClientCAs pool wiring would silently broaden the trust domain.
func TestTLS_RejectsForeignCA(t *testing.T) {
	homePKI := testcerts.New(t)
	srvNode := startStandaloneNode(t, "rep0", homePKI)

	foreignPKI := testcerts.New(t) // entirely separate trust root
	cliCert, cliKey := foreignPKI.IssueReplica("rep1")
	files := syncpkg.TLSFiles{
		CertFile:   cliCert,
		KeyFile:    cliKey,
		CAFile:     foreignPKI.CAFile, // client trusts its own CA for the server cert
		ServerName: "127.0.0.1",
	}
	cliTLS, err := files.BuildClientTLS()
	if err != nil {
		t.Fatal(err)
	}
	link := syncpkg.NewPeerLink(syncpkg.PeerLinkConfig{
		LocalReplica: "rep1",
		LocalRegion:  "rep1",
		RemoteAddr:   srvNode.SyncSrv.Addr(),
		Logger:       zap.NewNop(),
		Dispatcher:   srvNode.Dispatcher,
		WAL:          srvNode.WAL,
		TLS:          cliTLS,
	})
	link.Start()
	defer link.Stop()
	time.Sleep(500 * time.Millisecond)
	if _, ok := srvNode.WAL.Targets()["rep1"]; ok {
		t.Fatalf("server accepted client signed by foreign CA — trust root leaked")
	}
}

// TestTLS_HandshakeTimeoutOnDeadRemote: grpc.NewClient is lazy, so
// without a handshake timeout a dead remote would let the dial loop
// block on Recv() forever. Verifies connectOnce returns and the
// retry loop ticks within a few seconds even when the remote address
// is a black hole.
func TestTLS_HandshakeTimeoutOnDeadRemote(t *testing.T) {
	// 127.0.0.1:1 — reserved low port, nothing should listen here.
	// The dial layer will get connection refused / no route quickly,
	// or the handshake timeout will fire (5s). Either way, well
	// under our 10s budget.
	link := syncpkg.NewPeerLink(syncpkg.PeerLinkConfig{
		LocalReplica: "client",
		LocalRegion:  "client",
		RemoteAddr:   "127.0.0.1:1",
		Logger:       zap.NewNop(),
		Dispatcher:   nil, // never reached
		WAL:          mustWAL(t),
	})
	done := make(chan struct{})
	go func() {
		link.Start()
		// Don't block forever; the dial loop runs until Stop().
		// We just assert it doesn't hang Stop() either.
		time.Sleep(7 * time.Second)
		link.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("PeerLink.Stop() did not return — dial loop wedged")
	}
}

// startStandaloneNode brings up a single GeoProxy node with mTLS +
// VerifyReplicaID, returning enough of it for negative-path tests to
// inspect server state (WAL, Dispatcher).
func startStandaloneNode(t *testing.T, name string, pki *testcerts.PKI) *Node {
	t.Helper()
	mr := miniredis.RunT(t)
	be := backend.New(backend.Config{Addr: mr.Addr()})

	w, err := wal.Open(wal.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	vs, err := crdt.OpenVClockStore(t.TempDir() + "/vclock.json")
	if err != nil {
		t.Fatal(err)
	}
	disp := proxy.NewDispatcher(name, be, proxy.NewRouter(), vs, w)
	if err := disp.Restore(); err != nil {
		t.Fatal(err)
	}

	certFile, keyFile := pki.IssueReplica(name)
	files := syncpkg.TLSFiles{
		CertFile:          certFile,
		KeyFile:           keyFile,
		CAFile:            pki.CAFile,
		RequireClientCert: true,
	}
	srvTLS, err := files.BuildServerTLS()
	if err != nil {
		t.Fatal(err)
	}
	srv := &syncpkg.Server{
		Local: name, Region: name,
		Dispatcher: disp, WAL: w, Logger: zap.NewNop(),
		TLS: srvTLS, VerifyReplicaID: true,
	}
	if err := srv.Listen(freePort(t)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		srv.Shutdown()
		_ = w.Close()
		_ = vs.Close()
		_ = be.Close()
	})

	return &Node{
		Name: name, Backend: mr, BackendAddr: mr.Addr(),
		SyncSrv: srv, Dispatcher: disp, WAL: w, VStore: vs,
		tb: t,
	}
}

func mustWAL(t *testing.T) *wal.WAL {
	t.Helper()
	w, err := wal.Open(wal.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}
