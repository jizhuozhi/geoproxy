// Package sync runs the cross-region replication: bidirectional gRPC
// streams between proxies, draining each peer's WAL outbox and applying
// inbound WalEntries via the dispatcher's ApplyRemote.
//
// One PeerLink per (local proxy, remote proxy) pair. PeerLink:
//   - registers a target with the WAL named after the remote replica id
//   - drains pending WAL entries to the remote
//   - receives inbound entries from the remote and applies them
//   - bumps watermarks via SyncAck
//
// Connections are direction-agnostic: whichever side dialed first owns
// the underlying gRPC client; the other side is the server. The same
// SyncStream RPC carries traffic both ways via Envelope.
package sync

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/geoproxy/geoproxy/internal/proxy"
	"github.com/geoproxy/geoproxy/internal/wal"
	pb "github.com/geoproxy/geoproxy/proto"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
)

// handshakeTimeout caps how long we wait for the gRPC handshake +
// Hello/HelloAck round-trip on a single dial attempt. Without it,
// grpc.NewClient (which is lazy) can leave Send/Recv blocked
// effectively forever when the remote end is silent, defeating the
// PeerLink dial loop's exponential backoff.
const handshakeTimeout = 5 * time.Second

// Server hosts the SyncStream RPC for incoming peer connections.
type Server struct {
	pb.UnimplementedGeoSyncServer
	Local      string
	Region     string
	Dispatcher *proxy.Dispatcher
	WAL        *wal.WAL
	Logger     *zap.Logger
	Snapshotter Snapshotter

	// TLS, if non-nil, is applied to the inbound gRPC server. With
	// ClientAuth = RequireAndVerifyClientCert it gives us mTLS. If
	// nil, the listener is plaintext (development only).
	TLS *tls.Config
	// VerifyReplicaID, when true, makes SyncStream cross-check the
	// peer's claimed Hello.ReplicaId against the identity carried in
	// its X.509 cert (SPIFFE/URI/DNS/CN, see tls.go). Anybody can
	// SEND a Hello with arbitrary ReplicaId; only the cert-bound
	// identity is trustworthy. Should always be true in production
	// alongside TLS != nil.
	VerifyReplicaID bool

	mu         sync.Mutex
	gs         *grpc.Server
	listening  net.Listener
}

// Snapshotter is implemented by the snapshot module; the sync layer
// only needs the catch-up streaming API.
type Snapshotter interface {
	StreamLatest(ctx context.Context, send func(env *pb.Envelope) error) (lastSeq uint64, err error)
}

// Listen starts the gRPC server on addr.
func (s *Server) Listen(addr string) error {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.listening = l
	var opts []grpc.ServerOption
	if s.TLS != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(s.TLS)))
	}
	s.gs = grpc.NewServer(opts...)
	pb.RegisterGeoSyncServer(s.gs, s)
	s.mu.Unlock()
	go func() {
		_ = s.gs.Serve(l)
	}()
	return nil
}

// Addr returns the bound TCP address (useful in tests with port :0).
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listening == nil {
		return ""
	}
	return s.listening.Addr().String()
}

// Shutdown stops accepting new connections and drains existing ones.
func (s *Server) Shutdown() {
	s.mu.Lock()
	gs := s.gs
	s.mu.Unlock()
	if gs != nil {
		gs.GracefulStop()
	}
}

// SyncStream is the bidirectional stream RPC. The connecting client is
// expected to send Hello first.
func (s *Server) SyncStream(stream pb.GeoSync_SyncStreamServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil {
		return errors.New("expected Hello as first message")
	}
	if s.VerifyReplicaID {
		if err := verifyHelloIdentity(stream.Context(), hello.ReplicaId); err != nil {
			s.Logger.Warn("rejecting peer: identity mismatch",
				zap.String("local", s.Local),
				zap.String("claimed_replica", hello.ReplicaId),
				zap.Error(err))
			return err
		}
	}
	s.Logger.Info("peer connected (server side)",
		zap.String("local", s.Local), zap.String("remote_region", hello.Region),
		zap.String("remote_replica", hello.ReplicaId))

	// Reply HelloAck.
	if err := stream.Send(&pb.Envelope{
		Msg: &pb.Envelope_HelloAck{HelloAck: &pb.HelloAck{
			Region: s.Region, ReplicaId: s.Local,
		}},
	}); err != nil {
		return err
	}

	target := hello.ReplicaId
	s.WAL.RegisterTarget(target)

	link := &linkSession{
		local: s.Local, remote: target,
		stream:     duplex{recvServer: stream, sendServer: stream},
		dispatcher: s.Dispatcher, wal: s.WAL, logger: s.Logger,
	}
	return link.run(stream.Context())
}

// FullSync streams the latest snapshot to a far-behind peer. The peer
// then resumes incremental sync via SyncStream from seq_up_to+1.
func (s *Server) FullSync(req *pb.FullSyncRequest, stream pb.GeoSync_FullSyncServer) error {
	if s.Snapshotter == nil {
		return errors.New("FullSync: snapshot disabled")
	}
	s.Logger.Info("FullSync requested",
		zap.String("local", s.Local), zap.String("remote_replica", req.ReplicaId))
	_, err := s.Snapshotter.StreamLatest(stream.Context(), func(env *pb.Envelope) error {
		return stream.Send(env)
	})
	return err
}

// =====================================================================
// Client side (PeerLink)
// =====================================================================

// PeerLinkConfig configures a single outbound peer connection.
type PeerLinkConfig struct {
	LocalReplica string
	LocalRegion  string
	RemoteAddr   string
	Logger       *zap.Logger
	Dispatcher   *proxy.Dispatcher
	WAL          *wal.WAL
	// TLS, if non-nil, makes the dial use TLS (mTLS when the
	// underlying tls.Config carries client Certificates and a CA
	// pool). If nil, the dial uses plaintext (development only).
	TLS *tls.Config
}

// PeerLink owns the dial loop + bidirectional pump for one remote peer.
type PeerLink struct {
	cfg     PeerLinkConfig
	stopCh  chan struct{}
	wg      sync.WaitGroup
	mu      sync.Mutex
	conn    *grpc.ClientConn
	closed  bool
}

func NewPeerLink(cfg PeerLinkConfig) *PeerLink {
	return &PeerLink{cfg: cfg, stopCh: make(chan struct{})}
}

// Start spawns the dial-and-pump loop in the background.
func (p *PeerLink) Start() {
	p.wg.Add(1)
	go p.loop()
}

// RemoteAddr returns the configured remote peer address. Useful for
// tests that need to identify a specific link in a mesh.
func (p *PeerLink) RemoteAddr() string {
	return p.cfg.RemoteAddr
}

// Stop closes the channel; the loop exits at its next backoff.
func (p *PeerLink) Stop() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.stopCh)
	conn := p.conn
	p.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	p.wg.Wait()
}

func (p *PeerLink) loop() {
	defer p.wg.Done()
	backoff := time.Second
	for {
		select {
		case <-p.stopCh:
			return
		default:
		}
		if err := p.connectOnce(); err != nil {
			p.cfg.Logger.Warn("peer link error",
				zap.String("remote", p.cfg.RemoteAddr), zap.Error(err))
			select {
			case <-p.stopCh:
				return
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
	}
}

func (p *PeerLink) connectOnce() error {
	// Pick transport credentials. nil TLS means plaintext, which is
	// only acceptable in dev/test; production wires p.cfg.TLS up to
	// a CA-issued cert pair (see tls.go).
	var creds credentials.TransportCredentials
	if p.cfg.TLS != nil {
		creds = credentials.NewTLS(p.cfg.TLS)
	} else {
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(p.cfg.RemoteAddr,
		grpc.WithTransportCredentials(creds),
	)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.conn = conn
	p.mu.Unlock()
	defer func() {
		_ = conn.Close()
		p.mu.Lock()
		p.conn = nil
		p.mu.Unlock()
	}()

	cli := pb.NewGeoSyncClient(conn)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// grpc.NewClient is lazy: it does NOT establish the TCP/TLS
	// connection up-front, so a dead remote surfaces only when we
	// drive a send/recv. Without an upper bound, the Hello round-
	// trip below can block forever, defeating the dial loop's
	// exponential backoff. The stream's ctx must outlive the
	// handshake (it carries the steady-state pump too), so we arm a
	// timer that cancels the stream ctx if Hello/HelloAck doesn't
	// finish in time, and stop the timer on success.
	hsTimer := time.AfterFunc(handshakeTimeout, cancel)
	stream, err := cli.SyncStream(ctx)
	if err != nil {
		hsTimer.Stop()
		return err
	}

	if err := stream.Send(&pb.Envelope{
		Msg: &pb.Envelope_Hello{Hello: &pb.Hello{
			Region: p.cfg.LocalRegion, ReplicaId: p.cfg.LocalReplica,
		}},
	}); err != nil {
		hsTimer.Stop()
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		hsTimer.Stop()
		return err
	}
	// Handshake done — disarm the timeout; the long-lived pump from
	// link.run uses this same ctx and must NOT be cancelled at 5s.
	hsTimer.Stop()
	ack := first.GetHelloAck()
	if ack == nil {
		return errors.New("expected HelloAck")
	}
	target := ack.ReplicaId
	p.cfg.WAL.RegisterTarget(target)
	p.cfg.Logger.Info("peer connected (client side)",
		zap.String("local", p.cfg.LocalReplica), zap.String("remote_replica", target))

	link := &linkSession{
		local: p.cfg.LocalReplica, remote: target,
		stream:     duplex{recvClient: stream, sendClient: stream},
		dispatcher: p.cfg.Dispatcher, wal: p.cfg.WAL, logger: p.cfg.Logger,
	}
	return link.run(ctx)
}

// =====================================================================
// Common bidirectional pump
// =====================================================================

// duplex hides the difference between server-side and client-side
// streams behind a uniform Send/Recv pair. We can't share the
// gRPC-generated interface because they live under separate type names.
type duplex struct {
	recvServer pb.GeoSync_SyncStreamServer
	sendServer pb.GeoSync_SyncStreamServer
	recvClient pb.GeoSync_SyncStreamClient
	sendClient pb.GeoSync_SyncStreamClient
}

func (d duplex) Send(env *pb.Envelope) error {
	if d.sendServer != nil {
		return d.sendServer.Send(env)
	}
	return d.sendClient.Send(env)
}
func (d duplex) Recv() (*pb.Envelope, error) {
	if d.recvServer != nil {
		return d.recvServer.Recv()
	}
	return d.recvClient.Recv()
}

type linkSession struct {
	local      string
	remote     string
	stream     duplex
	dispatcher *proxy.Dispatcher
	wal        *wal.WAL
	logger     *zap.Logger

	// sendCh serialises ALL writes to the underlying gRPC stream.
	// gRPC client/server stream Send is NOT safe for concurrent use:
	// outbound (batches) and inbound (Ack replies) BOTH need to send,
	// and historically we saw silent message corruption / loss when
	// the batch goroutine and the ack goroutine called Send at the
	// same time. A single writer drains this channel.
	sendCh chan *pb.Envelope
}

func (l *linkSession) run(ctx context.Context) error {
	l.sendCh = make(chan *pb.Envelope, 64)
	errCh := make(chan error, 3)

	sendCtx, sendCancel := context.WithCancel(ctx)
	defer sendCancel()

	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); errCh <- l.sender(sendCtx) }()
	go func() { defer wg.Done(); errCh <- l.outbound(sendCtx) }()
	go func() { defer wg.Done(); errCh <- l.inbound(sendCtx) }()

	err := <-errCh
	// Tear the rest down and wait so the caller's Cleanup doesn't
	// race with stragglers still touching WAL files.
	sendCancel()
	wg.Wait()
	return err
}

// sender is the SOLE goroutine writing to the stream.
func (l *linkSession) sender(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case env := <-l.sendCh:
			if err := l.stream.Send(env); err != nil {
				return err
			}
		}
	}
}

// enqueueSend hands an envelope to the sender goroutine. Returns
// ctx.Err() if the link is being torn down.
func (l *linkSession) enqueueSend(ctx context.Context, env *pb.Envelope) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case l.sendCh <- env:
		return nil
	}
}

func (l *linkSession) outbound(ctx context.Context) error {
	notify := l.wal.Notify()
	const maxBatch = 256
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		entries, err := l.wal.GetUnackedFor(l.remote, maxBatch)
		if err != nil {
			return err
		}
		// Loop-prevention filter: do not ship an entry back to its
		// own origin. With gossip-style replay (remote-wins entries
		// re-WAL on the receiver), the WAL may contain entries
		// originating from `l.remote` itself. Sending them back is
		// pure waste — peer would dedup them via origin watermark
		// anyway, but we save bandwidth and one round-trip's worth
		// of LWW work by filtering here. We still bump the per-target
		// watermark for filtered entries so the WAL can GC.
		filtered := entries[:0]
		var maxFilteredSeq uint64
		for _, e := range entries {
			if e.OriginReplica == l.remote {
				if e.SeqId > maxFilteredSeq {
					maxFilteredSeq = e.SeqId
				}
				continue
			}
			filtered = append(filtered, e)
		}
		if maxFilteredSeq > 0 {
			if err := l.wal.AckTarget(l.remote, maxFilteredSeq); err != nil {
				return err
			}
		}
		if len(filtered) == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-notify:
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		batch := &pb.SyncBatch{
			SourceRegion:  l.local,
			SourceReplica: l.local,
			Entries:       filtered,
		}
		if err := l.enqueueSend(ctx, &pb.Envelope{Msg: &pb.Envelope_Batch{Batch: batch}}); err != nil {
			return err
		}
	}
}

func (l *linkSession) inbound(ctx context.Context) error {
	for {
		env, err := l.stream.Recv()
		if errors.Is(err, io.EOF) {
			return io.EOF
		}
		if err != nil {
			return err
		}
		switch m := env.Msg.(type) {
		case *pb.Envelope_Batch:
			if err := l.applyBatch(ctx, m.Batch); err != nil {
				return err
			}
		case *pb.Envelope_Ack:
			if err := l.wal.AckTarget(l.remote, m.Ack.LastAppliedSeq); err != nil {
				return err
			}
		case *pb.Envelope_Hello, *pb.Envelope_HelloAck:
			// no-op (already handled at handshake)
		default:
			// ignore unknown
		}
	}
}

func (l *linkSession) applyBatch(ctx context.Context, b *pb.SyncBatch) error {
	if b == nil {
		return nil
	}
	var lastSeq uint64
	for _, e := range b.Entries {
		if err := l.dispatcher.ApplyRemote(ctx, e); err != nil {
			return fmt.Errorf("apply seq=%d: %w", e.SeqId, err)
		}
		lastSeq = e.SeqId
	}
	// Ack back so the sender's per-target watermark advances.
	return l.enqueueSend(ctx, &pb.Envelope{Msg: &pb.Envelope_Ack{Ack: &pb.SyncAck{
		LastAppliedSeq: lastSeq,
		ServerTimeMs:   time.Now().UnixMilli(),
	}}})
}

// verifyHelloIdentity confirms that the replica id the peer asserted in
// Hello.ReplicaId matches the identity carried by its TLS client cert.
// This is the linchpin of cross-region trust: without it, anyone able
// to reach the peer port can declare itself any replica and get its
// WAL entries applied with full LWW authority. With it, the set of
// replicas a node will trust as a given id is exactly the set the CA
// has minted certificates for.
//
// Returns an error suitable for returning straight out of the RPC
// (becomes the gRPC error the client sees and triggers the dialer's
// backoff loop).
func verifyHelloIdentity(ctx context.Context, claimed string) error {
	pr, ok := peer.FromContext(ctx)
	if !ok {
		return errors.New("no peer info on stream context (TLS required)")
	}
	tlsInfo, ok := pr.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return errors.New("peer not using TLS (mTLS required for VerifyReplicaID)")
	}
	chains := tlsInfo.State.VerifiedChains
	if len(chains) == 0 || len(chains[0]) == 0 {
		return errors.New("peer presented no verified chain (client cert required)")
	}
	got := extractReplicaID(chains[0][0])
	if got == "" {
		return errors.New("peer cert has no recognisable replica identity (need SPIFFE/URI/DNS SAN or CN)")
	}
	if got != claimed {
		return fmt.Errorf("Hello.ReplicaId=%q does not match cert identity %q", claimed, got)
	}
	return nil
}
