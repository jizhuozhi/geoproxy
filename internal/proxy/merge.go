package proxy

import (
	"context"
	"fmt"
	"strconv"

	"github.com/geoproxy/geoproxy/internal/crdt"
	pb "github.com/geoproxy/geoproxy/proto"
)

// ApplyRemote merges a remote WalEntry into the local backend + meta
// store. It does NOT produce a new WAL entry — that would create an
// infinite re-emit loop. Returns nil if the entry was applied or
// suppressed by LWW; returns error only on backend / store I/O.
//
// All decision logic for "apply vs ignore" is centralised here so
// snapshot replay and live sync share one implementation.
func (d *Dispatcher) ApplyRemote(ctx context.Context, e *pb.WalEntry) error {
	// Mesh-topology dedup: in a full mesh each peer has two physical
	// gRPC streams to us (their client → our server, our client →
	// their server). The same WAL entry can arrive on both. We
	// silently drop replays.
	//
	// We also serialise apply() so that the counter RMW on Observed
	// (read meta, decide, IncrBy, write meta) is atomic w.r.t. local
	// INCR handlers (which take applyMu too).
	d.applyMu.Lock()
	defer d.applyMu.Unlock()

	if e.OriginReplica != "" && e.SeqId > 0 {
		if e.SeqId <= d.seen[e.OriginReplica] {
			return nil
		}
		d.seen[e.OriginReplica] = e.SeqId
	}

	// Always merge our local vclock view forward; this guarantees that
	// future LOCAL writes have a vclock that strictly succeeds anything
	// we've already observed.
	remoteVC := crdt.FromProto(e.Vclock)
	d.mergeLocal(remoteVC)

	switch e.Op {
	case pb.OpType_OP_SET_STRING:
		return d.applyRemoteSetString(ctx, e)
	case pb.OpType_OP_DELETE_KEY:
		return d.applyRemoteDeleteKey(ctx, e)
	case pb.OpType_OP_SET_FIELD:
		return d.applyRemoteSetField(ctx, e)
	case pb.OpType_OP_DELETE_FIELD:
		return d.applyRemoteDeleteField(ctx, e)
	case pb.OpType_OP_DELTA:
		return d.applyRemoteDelta(ctx, e)
	case pb.OpType_OP_EXPIRE:
		return d.applyRemoteExpire(ctx, e)
	}
	return fmt.Errorf("apply: unknown op %v", e.Op)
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

func (d *Dispatcher) applyRemoteSetString(ctx context.Context, e *pb.WalEntry) error {
	local := d.VStore.Get(e.Key, "", crdt.MetaKindString)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return nil
	}
	d.VStore.Put(e.Key, "", crdt.MetaKindString, &crdt.Meta{
		Kind: crdt.MetaKindString, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica,
	})
	return d.Backend.Set(ctx, e.Key, e.Value)
}

func (d *Dispatcher) applyRemoteDeleteKey(ctx context.Context, e *pb.WalEntry) error {
	local := d.VStore.Get(e.Key, "", crdt.MetaKindString)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return nil
	}
	d.VStore.DeleteKey(e.Key)
	d.VStore.Put(e.Key, "", crdt.MetaKindString, &crdt.Meta{
		Kind: crdt.MetaKindString, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica, Tombstone: true,
	})
	_, err := d.Backend.Del(ctx, e.Key)
	return err
}

func (d *Dispatcher) applyRemoteSetField(ctx context.Context, e *pb.WalEntry) error {
	local := d.VStore.Get(e.Key, e.Field, crdt.MetaKindField)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return nil
	}
	d.VStore.Put(e.Key, e.Field, crdt.MetaKindField, &crdt.Meta{
		Kind: crdt.MetaKindField, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica,
	})
	return d.Backend.HSet(ctx, e.Key, e.Field, e.Value)
}

func (d *Dispatcher) applyRemoteDeleteField(ctx context.Context, e *pb.WalEntry) error {
	local := d.VStore.Get(e.Key, e.Field, crdt.MetaKindField)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return nil
	}
	d.VStore.Put(e.Key, e.Field, crdt.MetaKindField, &crdt.Meta{
		Kind: crdt.MetaKindField, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica, Tombstone: true,
	})
	_, err := d.Backend.HDel(ctx, e.Key, e.Field)
	return err
}

func (d *Dispatcher) applyRemoteDelta(ctx context.Context, e *pb.WalEntry) error {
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
		return fmt.Errorf("apply delta: bad value %q", string(e.Value))
	}
	prev := d.VStore.Get(e.Key, "", crdt.MetaKindCounter)
	obs := map[string]uint64{}
	if prev != nil && prev.Observed != nil {
		for k, v := range prev.Observed {
			obs[k] = v
		}
	}
	if remoteVC[r] <= obs[r] {
		// duplicate
		return nil
	}
	obs[r] = remoteVC[r]
	d.VStore.Put(e.Key, "", crdt.MetaKindCounter, &crdt.Meta{
		Kind: crdt.MetaKindCounter, Observed: obs, TS: e.TimestampMs, Origin: e.OriginReplica,
	})
	_, err = d.Backend.IncrBy(ctx, e.Key, delta)
	return err
}

func (d *Dispatcher) applyRemoteExpire(ctx context.Context, e *pb.WalEntry) error {
	local := d.VStore.Get(e.Key, "", crdt.MetaKindExpire)
	remoteVC := crdt.FromProto(e.Vclock)
	if !shouldOverwrite(local, remoteVC, e.TimestampMs, e.OriginReplica) {
		return nil
	}
	d.VStore.Put(e.Key, "", crdt.MetaKindExpire, &crdt.Meta{
		Kind: crdt.MetaKindExpire, VClock: remoteVC, TS: e.TimestampMs, Origin: e.OriginReplica, ExpireAt: e.ExpireAtMs,
	})
	return d.Backend.PExpireAt(ctx, e.Key, e.ExpireAtMs)
}
