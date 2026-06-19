package e2e

// Tests in this file pin down the *winner-state* of LWW conflicts: not
// just "did both regions converge?" (covered by string_test.go) but
//
//   1. WHICH side wins given the LWW rule (ts; origin tiebreak),
//   2. The loser's local backend value is overwritten by the winner,
//   3. The loser's CRDT meta records the winner's origin/ts/vclock,
//   4. The loser's WAL contains a relay entry preserving the winner's
//      origin identity (this is the M2 "winner-also-re-WALs" guarantee
//      that gives gossip its propagation acceleration), AND
//   5. The loser is not "locked out" — a subsequent write from the
//      losing side with a fresher ts can still win.
//
// We exercise this two ways:
//   - Black-box: partition, write on each side, heal — verifies the
//     end-to-end pipeline (proxy + WAL + sync + merge) under a real
//     concurrent-write scenario.
//   - White-box: synthesise WalEntry values and feed them through
//     ApplyRemote so timestamps and origins are *exactly* controllable
//     and assertions about the winner are deterministic.

import (
	"context"
	"testing"
	"time"

	"github.com/geoproxy/geoproxy/internal/crdt"
	pb "github.com/geoproxy/geoproxy/proto"
)

// makeSetEntry builds a SET_STRING WalEntry directly, with a caller-
// chosen ts / origin / origin_seq / vclock. Used to drive ApplyRemote
// without going through go-redis (which would put us at the mercy of
// wall-clock for ts).
func makeSetEntry(origin string, originSeq uint64, ts int64, vc crdt.VClock, key, val string) *pb.WalEntry {
	return &pb.WalEntry{
		Op:            pb.OpType_OP_SET_STRING,
		Key:           key,
		Value:         []byte(val),
		TimestampMs:   ts,
		Vclock:        vc.ToProto(),
		OriginReplica: origin,
		OriginSeq:     originSeq,
	}
}

// TestLWWWinner_TimestampDominates: when two writes are concurrent
// (incomparable vclocks), the larger timestamp wins regardless of
// origin id.
//
// We arrange A (rep0, ts=100) vs B (rep1, ts=200) on the SAME key.
// Both vclocks are {self: 1} → concurrent. Winner = B by ts.
// We pre-seed each region's local state with its OWN entry (using a
// direct VStore.Put + Backend.Set so we bypass the wall-clock the
// dispatcher would otherwise stamp), then hand-deliver the OTHER
// side's entry through ApplyRemote. We assert both regions converge
// to B's value, with B's origin / ts / vclock recorded; we also
// assert A's WAL contains a relay copy of B's entry — the M2
// "winner-also-re-WALs" guarantee.
func TestLWWWinner_TimestampDominates(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Nodes[0] // rep0
	b := c.Nodes[1] // rep1

	// Stop the running mesh so we can hand-deliver entries instead of
	// racing with the live gossip pump.
	stopAllLinks(c)

	const key = "shared"
	aEntry := makeSetEntry(a.Name, 1, 100, crdt.VClock{a.Name: 1}, key, "from-A")
	bEntry := makeSetEntry(b.Name, 1, 200, crdt.VClock{b.Name: 1}, key, "from-B")

	// Seed each region's local meta + backend with its own entry,
	// using fully-controlled ts/origin/vclock (i.e. NOT going through
	// the dispatcher's local write path which would stamp wall-clock
	// ts and dominate our synthetic ts).
	seedLocal(t, a, aEntry)
	seedLocal(t, b, bEntry)

	// Hand-deliver the other side's entry. ApplyRemote runs the same
	// LWW comparison the live gossip pump would.
	if err := a.Dispatcher.ApplyRemote(context.Background(), bEntry); err != nil {
		t.Fatalf("A.ApplyRemote(B's winner): %v", err)
	}
	if err := b.Dispatcher.ApplyRemote(context.Background(), aEntry); err != nil {
		t.Fatalf("B.ApplyRemote(A's loser): %v", err)
	}

	// Winner = B (ts=200 > 100). Both backends must hold B's value.
	for _, n := range c.Nodes {
		if v, err := n.Backend.DB(0).Get(key); err != nil || v != "from-B" {
			t.Fatalf("%s backend: want 'from-B', got %q (err=%v)", n.Name, v, err)
		}
		m := n.VStore.Get(key, "", crdt.MetaKindString)
		if m == nil {
			t.Fatalf("%s meta missing", n.Name)
		}
		if m.Origin != b.Name {
			t.Fatalf("%s meta origin: want %s, got %s", n.Name, b.Name, m.Origin)
		}
		if m.TS != 200 {
			t.Fatalf("%s meta ts: want 200, got %d", n.Name, m.TS)
		}
		if m.VClock[b.Name] != 1 {
			t.Fatalf("%s meta vclock: want %s=1, got %v", n.Name, b.Name, m.VClock)
		}
	}

	// A's WAL must contain a relay of B's winning entry (origin=rep1,
	// origin_seq=1). This is the M2 "winner-also-re-WALs" rule that
	// lets A's peers learn B's write through A even if B's direct link
	// to them is partitioned.
	if !walHasRelay(t, a, b.Name, 1) {
		t.Fatalf("A.WAL missing relay of B's winner (origin=%s seq=1)", b.Name)
	}
	// B's WAL must NOT carry A's losing entry: applyRemote returned
	// applied=false so no re-WAL.
	if walHasRelay(t, b, a.Name, 1) {
		t.Fatalf("B.WAL should not have re-WALed A's losing entry")
	}
}

// TestLWWWinner_OriginTiebreak: equal ts → larger origin id wins
// (lexicographic). rep1 > rep0, so B always wins.
func TestLWWWinner_OriginTiebreak(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Nodes[0] // rep0
	b := c.Nodes[1] // rep1
	stopAllLinks(c)

	const key = "tied"
	const ts int64 = 555
	aEntry := makeSetEntry(a.Name, 1, ts, crdt.VClock{a.Name: 1}, key, "from-A")
	bEntry := makeSetEntry(b.Name, 1, ts, crdt.VClock{b.Name: 1}, key, "from-B")

	// Both regions ingest their own write by direct seeding (not
	// through the dispatcher) so ts/origin/vclock are exactly what we
	// declared.
	seedLocal(t, a, aEntry)
	seedLocal(t, b, bEntry)

	// Cross-deliver.
	if err := a.Dispatcher.ApplyRemote(context.Background(), bEntry); err != nil {
		t.Fatalf("A.ApplyRemote(B): %v", err)
	}
	if err := b.Dispatcher.ApplyRemote(context.Background(), aEntry); err != nil {
		t.Fatalf("B.ApplyRemote(A): %v", err)
	}

	// rep1 > rep0 → B wins on both sides.
	for _, n := range c.Nodes {
		if v, err := n.Backend.DB(0).Get(key); err != nil || v != "from-B" {
			t.Fatalf("%s backend: want 'from-B', got %q (err=%v)", n.Name, v, err)
		}
		m := n.VStore.Get(key, "", crdt.MetaKindString)
		if m == nil || m.Origin != b.Name || m.TS != ts {
			t.Fatalf("%s meta: want origin=%s ts=%d, got %+v", n.Name, b.Name, ts, m)
		}
	}

	// A is the loser: its WAL must carry B's winner as a relay entry.
	if !walHasRelay(t, a, b.Name, 1) {
		t.Fatalf("A.WAL missing relay of B's winner")
	}
	// B is the winner: its WAL must NOT carry A's losing entry as a
	// relay — applyRemote returned applied=false so no re-WAL.
	if walHasRelay(t, b, a.Name, 1) {
		t.Fatalf("B.WAL should not have re-WALed A's losing entry")
	}
}

// TestLWWWinner_LoserCanOverwriteAfter: the loser of a conflict is not
// locked out. A subsequent write from the previously-losing side with
// a strictly larger ts dominates the previous winner.
func TestLWWWinner_LoserCanOverwriteAfter(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Nodes[0]
	b := c.Nodes[1]
	stopAllLinks(c)

	const key = "rolling"

	// Round 1: A writes ts=100, B writes ts=200. B wins.
	a1 := makeSetEntry(a.Name, 1, 100, crdt.VClock{a.Name: 1}, key, "A1")
	b1 := makeSetEntry(b.Name, 1, 200, crdt.VClock{b.Name: 1}, key, "B1")
	seedLocal(t, a, a1)

	if err := a.Dispatcher.ApplyRemote(context.Background(), b1); err != nil {
		t.Fatal(err)
	}
	if v, _ := a.Backend.DB(0).Get(key); v != "B1" {
		t.Fatalf("after round1, A backend want B1 got %q", v)
	}

	// Round 2: A writes again with ts=300 (larger than B's 200) and
	// vclock {rep0:2, rep1:1} — this DOMINATES B's vclock, so the
	// comparison is OrderAfter (not concurrent), and A wins
	// unconditionally.
	a2 := makeSetEntry(a.Name, 2, 300,
		crdt.VClock{a.Name: 2, b.Name: 1}, key, "A2")
	// A simulates its OWN local write by direct seed (so the local
	// state mirrors what a real local SET would have produced after
	// merging in B's earlier write).
	seedLocal(t, a, a2)

	if err := b.Dispatcher.ApplyRemote(context.Background(), a2); err != nil {
		t.Fatal(err)
	}
	if v, _ := b.Backend.DB(0).Get(key); v != "A2" {
		t.Fatalf("after round2, B backend want A2 got %q", v)
	}
	if m := b.VStore.Get(key, "", crdt.MetaKindString); m == nil || m.Origin != a.Name || m.TS != 300 {
		t.Fatalf("after round2, B meta want origin=%s ts=300, got %+v", a.Name, m)
	}
}

// TestLWWWinner_DominatedRemoteIgnored: if a remote entry is strictly
// older in vclock than the local state (OrderAfter from local
// perspective), it loses regardless of timestamp / origin. This is the
// "monotonicity" half of the LWW rule that bounds the gossip storm.
func TestLWWWinner_DominatedRemoteIgnored(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Nodes[0]
	b := c.Nodes[1]
	stopAllLinks(c)

	const key = "dominated"

	// Local A state: vclock {rep0:5, rep1:3}, ts=1000, val="LATEST"
	a.VStore.Put(key, "", crdt.MetaKindString, &crdt.Meta{
		Kind:   crdt.MetaKindString,
		VClock: crdt.VClock{a.Name: 5, b.Name: 3},
		TS:     1000,
		Origin: a.Name,
	})
	_ = a.Backend.DB(0).Set(key, "LATEST")

	// Stale remote: vclock {rep1:2}, even though ts=9999 (would beat
	// LWW if concurrent). vclock-wise local DOMINATES, so this MUST
	// be dropped despite the huge ts.
	stale := makeSetEntry(b.Name, 7, 9999, crdt.VClock{b.Name: 2}, key, "STALE")
	if err := a.Dispatcher.ApplyRemote(context.Background(), stale); err != nil {
		t.Fatal(err)
	}

	if v, _ := a.Backend.DB(0).Get(key); v != "LATEST" {
		t.Fatalf("A backend was overwritten by dominated remote: got %q", v)
	}
	m := a.VStore.Get(key, "", crdt.MetaKindString)
	if m == nil || m.Origin != a.Name || m.TS != 1000 {
		t.Fatalf("A meta unexpectedly changed: %+v", m)
	}
	// Stale entry should also NOT be re-WALed since it lost.
	if walHasRelay(t, a, b.Name, 7) {
		t.Fatalf("A.WAL re-WALed a stale (dominated) entry")
	}
}

// TestLWWWinner_RealClockPartitionHeal: black-box variant. We split
// the mesh, write on each side with a real >5ms gap so the later
// writer's wall-clock ts dominates, then heal. Both backends MUST
// converge to the later writer's value. We don't pin which side wins
// (the test orders the writes deterministically) but we DO assert that
// the loser's WAL acquired a relay of the winner's entry after heal —
// proof that the winner-also-re-WALs path runs through the real sync
// pipeline, not just unit-tested code.
func TestLWWWinner_RealClockPartitionHeal(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	stopAllLinks(c)
	time.Sleep(50 * time.Millisecond)

	const key = "real-conflict"

	// Loser writes first with ts ~ T0.
	withCtx(t, func(ctx context.Context) {
		if err := a.Set(ctx, key, "loser-A", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})
	// Sleep well over millisecond resolution to guarantee distinct ts.
	time.Sleep(20 * time.Millisecond)
	withCtx(t, func(ctx context.Context) {
		if err := b.Set(ctx, key, "winner-B", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})

	// Heal the partition.
	la := newLinkRebuild(t, c, 0, 1)
	lb := newLinkRebuild(t, c, 1, 0)
	la.Start()
	lb.Start()
	t.Cleanup(la.Stop)
	t.Cleanup(lb.Stop)

	// Both backends must converge to "winner-B".
	c.WaitConverged(t, 5*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get(key)
		return v == "winner-B"
	})

	// And A's WAL — the loser — must carry a relay entry from B
	// (origin=rep1). We don't know B's origin_seq, just that some
	// entry with that origin exists (it's the only thing B sent).
	if !walHasAnyRelayFrom(t, c.Nodes[0], c.Nodes[1].Name) {
		t.Fatalf("A.WAL did not absorb a relay entry from B after heal")
	}
}

// TestLWWWinner_ThreeRegionGossipRelay: 3-region mesh. A writes a key.
// B's link to A is "down" so B can only learn through C's relay (this
// is the propagation-acceleration motivation for re-WALing winners).
// We assert that on B, the meta ends up with origin=A, not origin=C —
// gossip relay must NOT rewrite the origin field.
func TestLWWWinner_ThreeRegionGossipRelay(t *testing.T) {
	c := NewCluster(t, 3)
	a := c.Nodes[0] // rep0
	b := c.Nodes[1] // rep1
	// c.Nodes[2] is the relay (rep2)

	// Drop only the A↔B direct links. Keep A↔C and B↔C alive.
	dropLinkBetween(c, 0, 1)

	withCtx(t, func(ctx context.Context) {
		if err := c.Client(0).Set(ctx, "relayed", "from-A", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})

	c.WaitConverged(t, 5*time.Second, func(n *Node) bool {
		v, err := n.Backend.DB(0).Get("relayed")
		return err == nil && v == "from-A"
	})

	// Crucial: B learned through C, but the origin field on B's meta
	// must still be A (rep0). If it were rep2 then dedup / future LWW
	// tiebreaks would degrade.
	m := b.VStore.Get("relayed", "", crdt.MetaKindString)
	if m == nil {
		t.Fatal("B has no meta for 'relayed'")
	}
	if m.Origin != a.Name {
		t.Fatalf("B meta origin: want %s (preserved through relay), got %s", a.Name, m.Origin)
	}
}

// ---------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------

// stopAllLinks tears down every PeerLink in the cluster so the test
// can drive ApplyRemote directly without racing the live gossip pump.
func stopAllLinks(c *Cluster) {
	for _, n := range c.Nodes {
		for _, l := range n.PeerLinks {
			l.Stop()
		}
		n.PeerLinks = nil
	}
	time.Sleep(50 * time.Millisecond)
}

// dropLinkBetween stops both directions of the link between cluster
// nodes i and j without touching the rest of the mesh.
func dropLinkBetween(c *Cluster, i, j int) {
	stopOneDirection := func(from, to int) {
		src := c.Nodes[from]
		dstAddr := c.Nodes[to].SyncSrv.Addr()
		kept := src.PeerLinks[:0]
		for _, l := range src.PeerLinks {
			if l.RemoteAddr() == dstAddr {
				l.Stop()
				continue
			}
			kept = append(kept, l)
		}
		src.PeerLinks = kept
	}
	stopOneDirection(i, j)
	stopOneDirection(j, i)
	time.Sleep(50 * time.Millisecond)
}

// seedLocal directly installs (vclock, ts, origin, value) into a node's
// VStore + miniredis backend, mimicking what the dispatcher's local
// write path would do — except WITHOUT calling the dispatcher (which
// would stamp wall-clock ts and a self-incremented vclock). Used so
// tests can declare exact LWW conditions.
func seedLocal(t *testing.T, n *Node, e *pb.WalEntry) {
	t.Helper()
	n.VStore.Put(e.Key, "", crdt.MetaKindString, &crdt.Meta{
		Kind:   crdt.MetaKindString,
		VClock: crdt.FromProto(e.Vclock),
		TS:     e.TimestampMs,
		Origin: e.OriginReplica,
	})
	if err := n.Backend.DB(0).Set(e.Key, string(e.Value)); err != nil {
		t.Fatal(err)
	}
}

// walHasRelay scans n's WAL for an entry with the given origin and
// origin_seq. Used to verify the "winner-also-re-WALs" guarantee.
func walHasRelay(t *testing.T, n *Node, origin string, originSeq uint64) bool {
	t.Helper()
	found := false
	err := n.WAL.ScanAll(func(e *pb.WalEntry) (bool, error) {
		if e.OriginReplica == origin && e.OriginSeq == originSeq {
			found = true
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("WAL.ScanAll: %v", err)
	}
	return found
}

// walHasAnyRelayFrom checks whether the WAL contains at least one
// entry whose origin matches the given replica name. Used when the
// caller doesn't know the precise origin_seq.
func walHasAnyRelayFrom(t *testing.T, n *Node, origin string) bool {
	t.Helper()
	found := false
	err := n.WAL.ScanAll(func(e *pb.WalEntry) (bool, error) {
		if e.OriginReplica == origin {
			found = true
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("WAL.ScanAll: %v", err)
	}
	return found
}
