package proxy

import (
	"context"
	"fmt"
	"strconv"

	"github.com/geoproxy/geoproxy/internal/crdt"
	pb "github.com/geoproxy/geoproxy/proto"
)

// ApplyRemote merges a remote WalEntry that arrived via a LIVE peer
// stream (SyncBatch). When LWW elects this entry as the winner, we
// ALSO append it to the local WAL (preserving OriginReplica +
// OriginSeq) so that:
//
//  1. The local WAL becomes the metadata source-of-truth — startup
//     replay rebuilds in-memory CRDT state from a single log.
//
//  2. The entry is gossipped onward to all peers — accelerating global
//     propagation and providing path-redundancy when a direct peer
//     link is partitioned. LWW monotonicity guarantees this terminates:
//     once every region has incorporated the entry, subsequent arrivals
//     LOSE the LWW comparison and are dropped without re-WALing.
//
// Dedup uses (OriginReplica, OriginSeq), not (OriginReplica, SeqId):
// SeqId is reassigned by every region's WAL on relay, so it cannot
// identify the logical event globally. OriginSeq is stamped ONCE by
// the origin region and preserved verbatim through all relays.
//
// Returns nil if the entry was applied or suppressed by LWW; returns
// error only on backend / store / WAL I/O.
func (d *Dispatcher) ApplyRemote(ctx context.Context, e *pb.WalEntry) error {
	return d.applyRemote(ctx, e, true)
}

// ApplyFromSnapshot is the catch-up path used by FullSync. It applies
// the entry to backend + meta the same way ApplyRemote does, but
// does NOT re-WAL the result and does NOT advance the dedup watermark.
// Reasons:
//   - A snapshot is a STATE, not an event log; replaying its entries
//     onto the WAL would inflate it with thousands of synthesised
//     events that never actually flowed through the gossip topology.
//   - The recipient's `seen[]` watermark for each origin is irrelevant
//     under LWW once vclock dominates — and a snapshot does carry the
//     vclock, so future redundant deliveries will all lose LWW.
func (d *Dispatcher) ApplyFromSnapshot(ctx context.Context, e *pb.WalEntry) error {
	return d.applyRemote(ctx, e, false)
}

func (d *Dispatcher) applyRemote(ctx context.Context, e *pb.WalEntry, recordToWAL bool) error {
	// Mesh-topology + gossip dedup. With "winner-also-re-WALs" the
	// same logical event can arrive on N paths (direct peer plus
	// gossip-relayed copies via every other region). Drop replays
	// based on origin watermark.
	d.applyMu.Lock()
	defer d.applyMu.Unlock()

	if recordToWAL && e.OriginReplica != "" && e.OriginSeq > 0 {
		if e.OriginSeq <= d.seen[e.OriginReplica] {
			return nil
		}
		d.seen[e.OriginReplica] = e.OriginSeq
	}
	// If this entry was originally produced by US (loop-back via
	// gossip), drop it — we already have it in our own WAL.
	if recordToWAL && e.OriginReplica == d.Replica {
		return nil
	}

	// Always merge our local vclock view forward; this guarantees that
	// future LOCAL writes have a vclock that strictly succeeds anything
	// we've already observed.
	remoteVC := crdt.FromProto(e.Vclock)
	d.mergeLocal(remoteVC)

	var (
		applied bool
		err     error
	)
	switch e.Op {
	case pb.OpType_OP_SET_STRING:
		applied, err = d.applyRemoteSetString(ctx, e)
	case pb.OpType_OP_DELETE_KEY:
		applied, err = d.applyRemoteDeleteKey(ctx, e)
	case pb.OpType_OP_SET_FIELD:
		applied, err = d.applyRemoteSetField(ctx, e)
	case pb.OpType_OP_DELETE_FIELD:
		applied, err = d.applyRemoteDeleteField(ctx, e)
	case pb.OpType_OP_DELTA:
		applied, err = d.applyRemoteDelta(ctx, e)
	case pb.OpType_OP_EXPIRE:
		applied, err = d.applyRemoteExpire(ctx, e)
	default:
		return fmt.Errorf("apply: unknown op %v", e.Op)
	}
	if err != nil {
		return err
	}
	if !applied || !recordToWAL {
		return nil
	}
	// Winner: persist into OUR WAL too, preserving origin identity.
	// The WAL will assign a fresh local SeqId; OriginReplica +
	// OriginSeq stay verbatim. This entry will then be gossipped to
	// peers (the outbound pump iterates by local SeqId) where it will
	// LOSE LWW (peers already have a state >= remote) and be dropped.
	relay := *e
	relay.SeqId = 0 // let the WAL assign
	if _, werr := d.WAL.Append(&relay); werr != nil {
		return werr
	}
	return nil
}

// shouldOverwrite returns true if the remote write should overwrite the
// local one. Three cases:
//
//  1. No local meta -> remote wins.
//  2. Local <= remote in vclock -> remote dominates -> remote wins.
//  3. Concurrent / equal -> LWW (ts then origin tiebreak).
//
// Case 4 (local > remote) -> ignore.
func shouldOverwrite(local *crdt.Meta, remoteVC crdt.VClock, remoteTS int64, remoteOrigin string) bool {
	if local == nil {
		return true
	}
	localVC := crdt.VClock(local.VClock)
	switch crdt.Compare(localVC, remoteVC) {
	case crdt.OrderBefore, crdt.OrderEqual:
		// Equal vclocks but possibly different ts (different replicas
		// with overlapping sequencing); fall through to LWW for safety.
		if crdt.LWWWinner(local.TS, local.Origin, remoteTS, remoteOrigin) {
			return true
		}
		return crdt.Compare(localVC, remoteVC) == crdt.OrderBefore
	case crdt.OrderAfter:
		return false
	case crdt.OrderConcurrent:
		return crdt.LWWWinner(local.TS, local.Origin, remoteTS, remoteOrigin)
	}
	return false
}

func (d *Dispatcher) applyRemoteSetString(ctx context.Context, e *pb.WalEntry) (bool, error) {
	local := d.VStore.Get(e.Key, "", crdt.MetaKindString)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return false, nil
	}
	d.VStore.Put(e.Key, "", crdt.MetaKindString, &crdt.Meta{
		Kind: crdt.MetaKindString, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica,
	})
	return true, d.Backend.Set(ctx, e.Key, e.Value)
}

func (d *Dispatcher) applyRemoteDeleteKey(ctx context.Context, e *pb.WalEntry) (bool, error) {
	local := d.VStore.Get(e.Key, "", crdt.MetaKindString)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return false, nil
	}
	d.VStore.DeleteKey(e.Key)
	d.VStore.Put(e.Key, "", crdt.MetaKindString, &crdt.Meta{
		Kind: crdt.MetaKindString, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica, Tombstone: true,
	})
	_, err := d.Backend.Del(ctx, e.Key)
	return true, err
}

func (d *Dispatcher) applyRemoteSetField(ctx context.Context, e *pb.WalEntry) (bool, error) {
	local := d.VStore.Get(e.Key, e.Field, crdt.MetaKindField)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return false, nil
	}
	d.VStore.Put(e.Key, e.Field, crdt.MetaKindField, &crdt.Meta{
		Kind: crdt.MetaKindField, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica,
	})
	return true, d.Backend.HSet(ctx, e.Key, e.Field, e.Value)
}

func (d *Dispatcher) applyRemoteDeleteField(ctx context.Context, e *pb.WalEntry) (bool, error) {
	local := d.VStore.Get(e.Key, e.Field, crdt.MetaKindField)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return false, nil
	}
	d.VStore.Put(e.Key, e.Field, crdt.MetaKindField, &crdt.Meta{
		Kind: crdt.MetaKindField, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica, Tombstone: true,
	})
	_, err := d.Backend.HDel(ctx, e.Key, e.Field)
	return true, err
}

func (d *Dispatcher) applyRemoteDelta(ctx context.Context, e *pb.WalEntry) (bool, error) {
	// PN-Counter merge:
	//   the remote delta carries vclock V; we have already incorporated
	//   contributions from origin r up to Observed[r]. If V[r] >
	//   Observed[r], the remote represents a NEW contribution from r
	//   that we haven't seen — apply the delta. Otherwise it's a replay
	//   we've already booked (idempotency).
	remoteVC := crdt.FromProto(e.Vclock)
	r := e.OriginReplica
	delta, err := strconv.ParseInt(string(e.Value), 10, 64)
	if err != nil {
		return false, fmt.Errorf("apply delta: bad value %q", string(e.Value))
	}
	prev := d.VStore.Get(e.Key, "", crdt.MetaKindCounter)
	obs := map[string]uint64{}
	if prev != nil && prev.Observed != nil {
		for k, v := range prev.Observed {
			obs[k] = v
		}
	}
	if remoteVC[r] <= obs[r] {
		// duplicate contribution
		return false, nil
	}
	obs[r] = remoteVC[r]
	d.VStore.Put(e.Key, "", crdt.MetaKindCounter, &crdt.Meta{
		Kind: crdt.MetaKindCounter, Observed: obs, TS: e.TimestampMs, Origin: e.OriginReplica,
	})
	if _, err := d.Backend.IncrBy(ctx, e.Key, delta); err != nil {
		return false, err
	}
	return true, nil
}

func (d *Dispatcher) applyRemoteExpire(ctx context.Context, e *pb.WalEntry) (bool, error) {
	local := d.VStore.Get(e.Key, "", crdt.MetaKindExpire)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return false, nil
	}
	d.VStore.Put(e.Key, "", crdt.MetaKindExpire, &crdt.Meta{
		Kind: crdt.MetaKindExpire, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica, ExpireAt: e.ExpireAtMs,
	})
	return true, d.Backend.PExpireAt(ctx, e.Key, e.ExpireAtMs)
}
