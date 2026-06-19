package snapshot

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/proxy"
	"github.com/geoproxy/geoproxy/internal/wal"
	pb "github.com/geoproxy/geoproxy/proto"
)

// build a dispatcher backed by miniredis + wal + vstore + snapshot mgr.
type tier struct {
	mr     *miniredis.Miniredis
	be     *backend.Backend
	vs     *crdt.VClockStore
	w      *wal.WAL
	disp   *proxy.Dispatcher
	snap   *Manager
}

func newTier(t *testing.T, name string) *tier {
	t.Helper()
	mr := miniredis.RunT(t)
	be := backend.New(backend.Config{Addr: mr.Addr()})

	tmp := t.TempDir()
	w, err := wal.Open(wal.Options{Dir: filepath.Join(tmp, "wal")})
	if err != nil {
		t.Fatal(err)
	}
	vs, err := crdt.OpenVClockStore(filepath.Join(tmp, "meta", "vclock.json"))
	if err != nil {
		t.Fatal(err)
	}
	router := proxy.NewRouter()
	disp := proxy.NewDispatcher(name, be, router, vs, w)
	mgr, err := Open(Options{
		Dir: filepath.Join(tmp, "snap"), Region: name, LocalReplica: name,
		Backend: be, VStore: vs, WAL: w,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = w.Close()
		_ = vs.Close()
		_ = be.Close()
	})
	return &tier{mr: mr, be: be, vs: vs, w: w, disp: disp, snap: mgr}
}

// TestSnapshotBuildAndApply: source tier writes a few keys via the
// dispatcher, builds a snapshot, then a fresh tier consumes the
// snapshot stream and ends up with the same backend state.
func TestSnapshotBuildAndApply(t *testing.T) {
	src := newTier(t, "A")
	dst := newTier(t, "B")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Writes via ApplyRemote-style synthetic entries (we don't have
	// the RESP server here; we simulate local CRDT writes by
	// directly invoking helpers via... actually use real backend).
	// Easier: write directly to source backend + meta as if we'd
	// done it through dispatcher.
	mustSet := func(key, val string) {
		t.Helper()
		if err := src.be.Set(ctx, key, []byte(val)); err != nil {
			t.Fatal(err)
		}
		src.vs.Put(key, "", crdt.MetaKindString, &crdt.Meta{
			Kind: crdt.MetaKindString, VClock: map[string]uint64{"A": 1},
			TS: 100, Origin: "A",
		})
	}
	mustHSet := func(key, field, val string) {
		t.Helper()
		if err := src.be.HSet(ctx, key, field, []byte(val)); err != nil {
			t.Fatal(err)
		}
		src.vs.Put(key, field, crdt.MetaKindField, &crdt.Meta{
			Kind: crdt.MetaKindField, VClock: map[string]uint64{"A": 1},
			TS: 100, Origin: "A",
		})
	}
	mustSet("k1", "v1")
	mustSet("k2", "v2")
	mustHSet("h1", "f1", "fv1")

	seq, path, err := src.snap.Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 0 {
		// no WAL entries were appended; nextSeq is 1, seqUpTo is 0
		t.Logf("snapshot seqUpTo=%d path=%s", seq, path)
	}

	// Replay snapshot into dst by invoking ApplyFromSnapshot on each
	// SnapshotEntry repackaged as a WalEntry. ApplyFromSnapshot does
	// NOT re-WAL or advance dedup watermarks (snapshots are state, not
	// events) — distinct from ApplyRemote which is for live entries.
	_, err = src.snap.StreamLatest(ctx, func(env *pb.Envelope) error {
		switch m := env.Msg.(type) {
		case *pb.Envelope_SnapshotEntry:
			e := m.SnapshotEntry
			return dst.disp.ApplyFromSnapshot(ctx, &pb.WalEntry{
				Op: e.Op, Key: e.Key, Field: e.Field, Value: e.Value,
				TimestampMs: e.TimestampMs, Vclock: e.Vclock,
				OriginReplica: e.OriginReplica, ExpireAtMs: e.ExpireAtMs,
			})
		case *pb.Envelope_SnapshotHeader, *pb.Envelope_SnapshotEnd:
			return nil
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify destination state matches source.
	if v, _ := dst.mr.DB(0).Get("k1"); v != "v1" {
		t.Errorf("k1: got %q want v1", v)
	}
	if v, _ := dst.mr.DB(0).Get("k2"); v != "v2" {
		t.Errorf("k2: got %q want v2", v)
	}
	if v := dst.mr.DB(0).HGet("h1", "f1"); v != "fv1" {
		t.Errorf("h1.f1: got %q want fv1", v)
	}
}

// TestSnapshotEmpty: building on an empty tier and streaming returns
// header + end, no entries.
func TestSnapshotEmpty(t *testing.T) {
	src := newTier(t, "A")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, _, err := src.snap.Build(ctx); err != nil {
		t.Fatal(err)
	}
	var headers, entries, ends int
	_, err := src.snap.StreamLatest(ctx, func(env *pb.Envelope) error {
		switch env.Msg.(type) {
		case *pb.Envelope_SnapshotHeader:
			headers++
		case *pb.Envelope_SnapshotEntry:
			entries++
		case *pb.Envelope_SnapshotEnd:
			ends++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if headers != 1 || entries != 0 || ends != 1 {
		t.Errorf("got headers=%d entries=%d ends=%d, want 1/0/1", headers, entries, ends)
	}
}

// TestMaintainOnceCompactsWAL: WAL with a registered peer fully ack'd,
// MaintainOnce must take min(snapshot.upTo, peer.ack) and compact.
// We construct several segments by lowering SegmentMaxSize, append
// many entries, ack everything, then verify compaction removed sealed
// segments.
func TestMaintainOnceCompactsWAL(t *testing.T) {
	tmp := t.TempDir()
	mr := miniredis.RunT(t)
	be := backend.New(backend.Config{Addr: mr.Addr()})
	t.Cleanup(func() { _ = be.Close() })

	w, err := wal.Open(wal.Options{Dir: filepath.Join(tmp, "wal"), SegmentMaxSize: 256})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	vs, err := crdt.OpenVClockStore(filepath.Join(tmp, "meta", "vclock.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = vs.Close() })

	mgr, err := Open(Options{
		Dir: filepath.Join(tmp, "snap"), Region: "A", LocalReplica: "A",
		Backend: be, VStore: vs, WAL: w,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// register a peer (commit watermark is min over registered peers)
	w.RegisterTarget("B")

	// Append enough records to force several segment rolls.
	for i := 0; i < 50; i++ {
		_, err := w.Append(&pb.WalEntry{
			Op: pb.OpType_OP_SET_STRING, Key: "k",
			Value:         []byte("padding-padding-padding-padding"),
			OriginReplica: "A", OriginSeq: uint64(i + 1),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	walDir := filepath.Join(tmp, "wal")
	matches, _ := filepath.Glob(filepath.Join(walDir, "*.wal"))
	preCompact := len(matches)
	if preCompact < 2 {
		t.Fatalf("expected multiple segments, got %d", preCompact)
	}

	// Peer B not yet ack'd anything: MaintainOnce builds snapshot but
	// must NOT compact (floor = min(snapUpTo, 0) = 0).
	if err := mgr.MaintainOnce(ctx); err != nil {
		t.Fatal(err)
	}
	matches, _ = filepath.Glob(filepath.Join(walDir, "*.wal"))
	if len(matches) != preCompact {
		t.Errorf("MaintainOnce compacted with peer at 0: pre=%d now=%d", preCompact, len(matches))
	}

	// Ack peer past the tail; now compaction can advance.
	if err := w.AckTarget("B", w.NextSeq()-1); err != nil {
		t.Fatal(err)
	}
	if err := mgr.MaintainOnce(ctx); err != nil {
		t.Fatal(err)
	}
	matches, _ = filepath.Glob(filepath.Join(walDir, "*.wal"))
	postCompact := len(matches)
	if postCompact >= preCompact {
		t.Errorf("compaction did not reduce segment count: pre=%d post=%d", preCompact, postCompact)
	}
}
