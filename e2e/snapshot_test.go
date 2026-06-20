package e2e

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/proxy"
	"github.com/geoproxy/geoproxy/internal/snapshot"
	syncpkg "github.com/geoproxy/geoproxy/internal/sync"
	"github.com/geoproxy/geoproxy/internal/wal"
	pb "github.com/geoproxy/geoproxy/proto"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestFullSyncCatchUp: A late-joining replica calls FullSync on an
// established peer, receives a snapshot stream, and applies it. Final
// state on the late joiner must match the snapshot source's data.
func TestFullSyncCatchUp(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.Set(ctx, "k1", "v1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := a.Set(ctx, "k2", "v2", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := a.HSet(ctx, "h1", "f1", "fv1").Err(); err != nil {
		t.Fatal(err)
	}
	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get("k1")
		return v == "v1"
	})

	// Attach a snapshot manager to A and build a snapshot.
	srcNode := c.Nodes[0]
	tmp := t.TempDir()
	mgr, err := snapshot.Open(snapshot.Options{
		Dir: filepath.Join(tmp, "snap"), Region: srcNode.Name, LocalReplica: srcNode.Name,
		Backend: backendFromMr(t, srcNode.Backend),
		VStore:  srcNode.VStore, WAL: srcNode.WAL,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := mgr.Build(ctx); err != nil {
		t.Fatal(err)
	}
	srcNode.SyncSrv.Snapshotter = mgr

	// Build a fresh "late-joining" tier (own backend + dispatcher),
	// then call FullSync directly through gRPC.
	lateMr := miniredis.RunT(t)
	lateBE := backend.New(backend.Config{Addr: lateMr.Addr()})
	lateW, err := wal.Open(wal.Options{Dir: filepath.Join(tmp, "lateW")})
	if err != nil {
		t.Fatal(err)
	}
	lateVS, err := crdt.OpenVClockStore(filepath.Join(tmp, "lateVS"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = lateW.Close()
		_ = lateVS.Close()
		_ = lateBE.Close()
	})
	lateDisp := proxy.NewDispatcher("late", lateBE, proxy.NewRouter(), lateVS, lateW)

	conn, err := grpc.NewClient(srcNode.SyncSrv.Addr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	cli := pb.NewGeoSyncClient(conn)
	stream, err := cli.FullSync(ctx, &pb.FullSyncRequest{
		Region: "late", ReplicaId: "late",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Drain and apply.
	for {
		env, err := stream.Recv()
		if err != nil {
			break
		}
		if env.GetSnapshotEnd() != nil {
			break
		}
		e := env.GetSnapshotEntry()
		if e == nil {
			continue // header
		}
		if err := lateDisp.ApplyFromSnapshot(ctx, &pb.WalEntry{
			Op: e.Op, Key: e.Key, Field: e.Field, Value: e.Value,
			TimestampMs: e.TimestampMs, Vclock: e.Vclock,
			OriginReplica: e.OriginReplica, ExpireAtMs: e.ExpireAtMs,
		}); err != nil {
			t.Fatal(err)
		}
	}

	if v, _ := lateMr.DB(0).Get("k1"); v != "v1" {
		t.Errorf("k1: got %q want v1", v)
	}
	if v, _ := lateMr.DB(0).Get("k2"); v != "v2" {
		t.Errorf("k2: got %q want v2", v)
	}
	if v := lateMr.DB(0).HGet("h1", "f1"); v != "fv1" {
		t.Errorf("h1.f1: got %q want fv1", v)
	}
}

// Tiny helper to construct a backend.Backend pointing at miniredis from
// a *miniredis.Miniredis (used to build a snapshot manager attached to
// an already-running cluster node without re-creating its Dispatcher).
func backendFromMr(t *testing.T, mr *miniredis.Miniredis) *backend.Backend {
	t.Helper()
	return backend.New(backend.Config{Addr: mr.Addr()})
}

// stop the linter from complaining about unused log dep (helper kept
// for potential follow-on tests).
var _ = zap.NewNop
var _ = syncpkg.NewPeerLink
