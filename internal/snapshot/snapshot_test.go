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

	// Replay snapshot into dst by invoking ApplyRemote on each
	// SnapshotEntry repackaged as a WalEntry.
	_, err = src.snap.StreamLatest(ctx, func(env *pb.Envelope) error {
		switch m := env.Msg.(type) {
		case *pb.Envelope_SnapshotEntry:
			e := m.SnapshotEntry
			return dst.disp.ApplyRemote(ctx, &pb.WalEntry{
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
