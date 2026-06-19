// Package proxy: dispatch + handlers.
//
// The dispatcher is the single point where a parsed RESP command turns
// into either:
//   - a passthrough call to backend, or
//   - a CRDT operation (merge + WAL append + backend write + reply), or
//   - a -ERR reply.
//
// CRDT handlers live in this file. They normalise multi-write commands
// (MSET, GETSET, HMSET, INCR-family, ...) into the small canonical set
// of OpTypes declared in proto/geoproxy.proto. This keeps the wire
// protocol minimal and the merge logic unique per kind.
package proxy

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/resp"
	"github.com/geoproxy/geoproxy/internal/wal"
	pb "github.com/geoproxy/geoproxy/proto"
)

// Dispatcher executes a parsed command against the local backend +
// CRDT layer + WAL.
type Dispatcher struct {
	Replica   string
	Backend   *backend.Backend
	Router    *Router
	VStore    *crdt.VClockStore
	WAL       *wal.WAL
	NowMillis func() int64 // injectable clock for tests
	NextDedup func() string

	// vcMu guards localVClock and nextOriginSeq. ALL paths that
	// observe-then-mutate the proxy's notion of "now-in-logical-time"
	// (local writes via Dispatch, remote merges via ApplyRemote)
	// acquire this lock. Without it, concurrent local writes +
	// concurrent remote applies can lose increments. The dedup counter
	// uses a separate atomic.
	vcMu        sync.Mutex
	localVClock crdt.VClock

	// nextOriginSeq is the GLOBAL per-origin monotonic id this region
	// will assign to the next locally-produced WalEntry. Unlike
	// wal.SeqId (which is reassigned by every region's WAL on
	// re-append), origin_seq is stamped ONCE on local writes and
	// preserved verbatim through gossip relays. It is durable: on
	// startup we initialise it from max(localVClock[Replica], any
	// observed entry's OriginSeq) so we never reuse a value across
	// process restarts.
	nextOriginSeq uint64

	// applyMu serialises BOTH local-write CRDT handlers (counter RMW
	// on Observed map) AND remote ApplyRemote calls. In the mesh
	// topology each peer has TWO physical links to us (their dial +
	// our dial), so the same WAL entry may arrive at two inbound
	// goroutines simultaneously. The seen[] map below uses applyMu
	// to make "have we seen (origin,seq)?" atomic with the apply.
	applyMu sync.Mutex
	// seen tracks the highest seq_id we've already applied per
	// origin replica. Protected by applyMu. Subsequent (origin,seq)
	// pairs with seq <= seen[origin] are silently dropped.
	seen map[string]uint64
}

// NewDispatcher wires up the dependencies; localVClock starts empty.
func NewDispatcher(replica string, b *backend.Backend, r *Router, vs *crdt.VClockStore, w *wal.WAL) *Dispatcher {
	d := &Dispatcher{
		Replica:     replica,
		Backend:     b,
		Router:      r,
		VStore:      vs,
		WAL:         w,
		localVClock: crdt.New(),
		seen:        map[string]uint64{},
	}
	d.NowMillis = func() int64 { return time.Now().UnixMilli() }
	var dedupCounter uint64
	d.NextDedup = func() string {
		n := atomic.AddUint64(&dedupCounter, 1)
		return fmt.Sprintf("%s:%d", replica, n)
	}
	return d
}

// Restore rebuilds the dispatcher's in-memory state from the durable
// WAL. It MUST be called once after NewDispatcher and before the proxy
// starts accepting client traffic or peer streams. It performs three
// things:
//
//  1. Re-derives nextOriginSeq from the highest OriginSeq we ourselves
//     ever produced. This is the SOLE source of truth for "next id we
//     hand out" — relying on localVClock would understate the true
//     value when origin_seq has skipped vclock increments (e.g. coupled
//     SET+EXPIRE reuses a single vclock bump but stamps two origin_seq
//     values).
//
//  2. Re-derives seen[origin] watermarks from every relayed entry we
//     have on disk. Without this, a process restart would let a peer
//     re-deliver entries we already booked, double-counting counters
//     and triggering spurious LWW recomputations.
//
//  3. Re-derives localVClock by merging in the vclock of every entry
//     in the WAL — both ours and relayed. This guarantees future
//     bumpLocal() returns a vclock strictly greater than anything
//     we've ever observed.
//
// Note: the CRDT meta store (VClockStore) is rebuilt from its own
// JSON snapshot independently. Eventually we will move it under the
// same WAL replay; for now both are persisted and Restore is purely
// additive.
func (d *Dispatcher) Restore() error {
	d.vcMu.Lock()
	defer d.vcMu.Unlock()
	d.applyMu.Lock()
	defer d.applyMu.Unlock()

	return d.WAL.ScanAll(func(e *pb.WalEntry) (bool, error) {
		// origin watermark
		if e.OriginReplica != "" && e.OriginSeq > 0 {
			if e.OriginReplica == d.Replica {
				if e.OriginSeq > d.nextOriginSeq {
					d.nextOriginSeq = e.OriginSeq
				}
			} else {
				if e.OriginSeq > d.seen[e.OriginReplica] {
					d.seen[e.OriginReplica] = e.OriginSeq
				}
			}
		}
		// vclock high-water
		if e.Vclock != nil {
			d.localVClock.Merge(crdt.FromProto(e.Vclock))
		}
		return true, nil
	})
}

// bumpLocal increments the local replica's vclock and origin-seq
// counter under the lock and returns a snapshot suitable for use as
// "vclock AFTER this op" plus the freshly-allocated origin_seq for
// stamping the WalEntry. All CRDT-write-producing handlers go through
// this helper.
func (d *Dispatcher) bumpLocal() (crdt.VClock, int64, uint64) {
	d.vcMu.Lock()
	defer d.vcMu.Unlock()
	d.localVClock.Inc(d.Replica)
	d.nextOriginSeq++
	return d.localVClock.Clone(), d.NowMillis(), d.nextOriginSeq
}

// mergeLocal updates the local vclock to dominate `other`. Used by the
// remote-merge path to keep our own logical time strictly ahead.
func (d *Dispatcher) mergeLocal(other crdt.VClock) {
	d.vcMu.Lock()
	defer d.vcMu.Unlock()
	d.localVClock.Merge(other)
}

// Dispatch handles a single client command.
func (d *Dispatcher) Dispatch(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	name := c.Name()
	switch d.Router.Decide(name) {
	case RouteDeny:
		return w.WriteError(fmt.Sprintf(
			`ERR command "%s" is not supported by GeoProxy (non-identifiable collection / unsafe / not yet modeled). Pin the workload to a single region or use a CRDT-modeled type.`,
			name))
	case RoutePassthrough:
		return d.passthrough(ctx, c, w)
	case RouteCRDT:
		return d.crdt(ctx, c, w)
	}
	return w.WriteError("ERR internal: unknown route")
}

// =====================================================================
// Passthrough
// =====================================================================

func (d *Dispatcher) passthrough(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	args := make([]any, len(c.Args))
	for i, a := range c.Args {
		args[i] = string(a)
	}
	v, err := d.Backend.Do(ctx, args...)
	return writeReply(w, v, err)
}

// =====================================================================
// CRDT
// =====================================================================

func (d *Dispatcher) crdt(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	switch c.Name() {
	case "SET":
		return d.handleSet(ctx, c, w, false)
	case "SETNX":
		return d.handleSetNX(ctx, c, w)
	case "SETEX":
		return d.handleSetExpiring(ctx, c, w, false)
	case "PSETEX":
		return d.handleSetExpiring(ctx, c, w, true)
	case "GETSET":
		return d.handleGetSet(ctx, c, w)
	case "GETDEL":
		return d.handleGetDel(ctx, c, w)
	case "MSET":
		return d.handleMSet(ctx, c, w)
	case "APPEND":
		return d.handleAppend(ctx, c, w)
	case "DEL":
		return d.handleDel(ctx, c, w)
	case "UNLINK":
		return d.handleDel(ctx, c, w)
	case "INCR":
		return d.handleIncrBy(ctx, c, w, 1)
	case "DECR":
		return d.handleIncrBy(ctx, c, w, -1)
	case "INCRBY":
		return d.handleIncrByArg(ctx, c, w, 1)
	case "DECRBY":
		return d.handleIncrByArg(ctx, c, w, -1)
	case "INCRBYFLOAT":
		return d.handleIncrByFloat(ctx, c, w)
	case "HSET":
		return d.handleHSet(ctx, c, w)
	case "HMSET":
		return d.handleHMSet(ctx, c, w)
	case "HSETNX":
		return d.handleHSetNX(ctx, c, w)
	case "HDEL":
		return d.handleHDel(ctx, c, w)
	case "HINCRBY":
		return d.handleHIncrBy(ctx, c, w)
	case "HINCRBYFLOAT":
		return d.handleHIncrByFloat(ctx, c, w)
	case "EXPIRE":
		return d.handleExpire(ctx, c, w, expireRel, false)
	case "PEXPIRE":
		return d.handleExpire(ctx, c, w, expireRel, true)
	case "EXPIREAT":
		return d.handleExpire(ctx, c, w, expireAbs, false)
	case "PEXPIREAT":
		return d.handleExpire(ctx, c, w, expireAbs, true)
	case "PERSIST":
		return d.handlePersist(ctx, c, w)
	}
	return w.WriteError("ERR internal: CRDT-routed but unhandled: " + c.Name())
}

// -----------------------------------------------------------------
// String handlers
// -----------------------------------------------------------------

// applySetString is the canonical String LWW write path. It is shared
// by every command that ends up assigning a whole-key value.
func (d *Dispatcher) applySetString(ctx context.Context, key string, value []byte, expireAtMs int64) (*pb.WalEntry, error) {
	vc, ts, oseq := d.bumpLocal()

	// Update CRDT meta
	d.VStore.Put(key, "", crdt.MetaKindString, &crdt.Meta{
		Kind: crdt.MetaKindString, VClock: vc, TS: ts, Origin: d.Replica,
	})
	if err := d.Backend.Set(ctx, key, value); err != nil {
		return nil, err
	}
	if expireAtMs > 0 {
		// Coupled expire — record both ops in WAL so peers see both.
		d.VStore.Put(key, "", crdt.MetaKindExpire, &crdt.Meta{
			Kind: crdt.MetaKindExpire, VClock: vc.Clone(), TS: ts, Origin: d.Replica, ExpireAt: expireAtMs,
		})
		_ = d.Backend.PExpireAt(ctx, key, expireAtMs)
	}

	entry := &pb.WalEntry{
		Op: pb.OpType_OP_SET_STRING, Key: key, Value: value,
		TimestampMs: ts, Vclock: vc.ToProto(), OriginReplica: d.Replica,
		OriginSeq: oseq,
	}
	if _, err := d.WAL.Append(entry); err != nil {
		return nil, err
	}
	if expireAtMs > 0 {
		// Coupled-expire's own origin_seq: bump again so the two ops
		// have distinct (origin, origin_seq) identities. Both are
		// produced by the same local write but they carry independent
		// LWW witnesses on different MetaKinds, so they must dedup
		// independently on peers.
		_, _, eoseq := d.bumpLocal()
		exp := &pb.WalEntry{
			Op: pb.OpType_OP_EXPIRE, Key: key, ExpireAtMs: expireAtMs,
			TimestampMs: ts, Vclock: vc.Clone().ToProto(), OriginReplica: d.Replica,
			OriginSeq: eoseq,
		}
		if _, err := d.WAL.Append(exp); err != nil {
			return nil, err
		}
	}
	return entry, nil
}

func (d *Dispatcher) handleSet(ctx context.Context, c *resp.Command, w *resp.Writer, _ bool) error {
	if len(c.Args) < 3 {
		return w.WriteError("ERR wrong number of arguments for 'set'")
	}
	key := c.Arg(1)
	value := c.ArgBytes(2)
	// Parse options (NX/XX/EX/PX/KEEPTTL/EXAT/PXAT).
	var (
		nx, xx     bool
		expireAtMs int64
	)
	for i := 3; i < len(c.Args); i++ {
		opt := strings.ToUpper(c.Arg(i))
		switch opt {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(c.Args) {
				return w.WriteError("ERR syntax error")
			}
			n, err := strconv.ParseInt(c.Arg(i+1), 10, 64)
			if err != nil {
				return w.WriteError("ERR value is not an integer or out of range")
			}
			now := d.NowMillis()
			switch opt {
			case "EX":
				expireAtMs = now + n*1000
			case "PX":
				expireAtMs = now + n
			case "EXAT":
				expireAtMs = n * 1000
			case "PXAT":
				expireAtMs = n
			}
			i++
		case "KEEPTTL":
			// no-op for our model (we don't reset TTL on SET unless explicit)
		default:
			return w.WriteError("ERR syntax error")
		}
	}
	if nx && xx {
		return w.WriteError("ERR syntax error")
	}
	if nx || xx {
		_, exists, err := d.Backend.Get(ctx, key)
		if err != nil {
			return w.WriteError("ERR backend: " + err.Error())
		}
		if nx && exists {
			return w.WriteNullBulk()
		}
		if xx && !exists {
			return w.WriteNullBulk()
		}
	}
	if _, err := d.applySetString(ctx, key, value, expireAtMs); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteSimpleString("OK")
}

func (d *Dispatcher) handleSetNX(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) != 3 {
		return w.WriteError("ERR wrong number of arguments for 'setnx'")
	}
	key := c.Arg(1)
	_, exists, err := d.Backend.Get(ctx, key)
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	if exists {
		return w.WriteInt(0)
	}
	if _, err := d.applySetString(ctx, key, c.ArgBytes(2), 0); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(1)
}

func (d *Dispatcher) handleSetExpiring(ctx context.Context, c *resp.Command, w *resp.Writer, ms bool) error {
	if len(c.Args) != 4 {
		return w.WriteError("ERR wrong number of arguments")
	}
	n, err := strconv.ParseInt(c.Arg(2), 10, 64)
	if err != nil {
		return w.WriteError("ERR value is not an integer or out of range")
	}
	now := d.NowMillis()
	var expireAt int64
	if ms {
		expireAt = now + n
	} else {
		expireAt = now + n*1000
	}
	if _, err := d.applySetString(ctx, c.Arg(1), c.ArgBytes(3), expireAt); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteSimpleString("OK")
}

func (d *Dispatcher) handleGetSet(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) != 3 {
		return w.WriteError("ERR wrong number of arguments")
	}
	key := c.Arg(1)
	old, exists, err := d.Backend.Get(ctx, key)
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	if _, err := d.applySetString(ctx, key, c.ArgBytes(2), 0); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	if !exists {
		return w.WriteNullBulk()
	}
	return w.WriteBulkString(old)
}

func (d *Dispatcher) handleGetDel(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) != 2 {
		return w.WriteError("ERR wrong number of arguments")
	}
	key := c.Arg(1)
	old, exists, err := d.Backend.Get(ctx, key)
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	if !exists {
		return w.WriteNullBulk()
	}
	if err := d.applyDelete(ctx, key); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteBulkString(old)
}

func (d *Dispatcher) handleMSet(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) < 3 || len(c.Args)%2 == 0 {
		return w.WriteError("ERR wrong number of arguments for 'mset'")
	}
	for i := 1; i+1 < len(c.Args); i += 2 {
		if _, err := d.applySetString(ctx, c.Arg(i), c.ArgBytes(i+1), 0); err != nil {
			return w.WriteError("ERR " + err.Error())
		}
	}
	return w.WriteSimpleString("OK")
}

func (d *Dispatcher) handleAppend(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) != 3 {
		return w.WriteError("ERR wrong number of arguments")
	}
	key := c.Arg(1)
	old, _, err := d.Backend.Get(ctx, key)
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	newVal := append(append([]byte{}, old...), c.ArgBytes(2)...)
	if _, err := d.applySetString(ctx, key, newVal, 0); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(int64(len(newVal)))
}

func (d *Dispatcher) applyDelete(ctx context.Context, key string) error {
	vc, ts, oseq := d.bumpLocal()

	// Tombstone meta on the string slot. We also blow away field-level
	// metadata for the same key — Redis DEL erases the key entirely.
	d.VStore.Put(key, "", crdt.MetaKindString, &crdt.Meta{
		Kind: crdt.MetaKindString, VClock: vc, TS: ts, Origin: d.Replica, Tombstone: true,
	})
	d.VStore.DeleteKey(key)
	d.VStore.Put(key, "", crdt.MetaKindString, &crdt.Meta{
		Kind: crdt.MetaKindString, VClock: vc, TS: ts, Origin: d.Replica, Tombstone: true,
	})
	if _, err := d.Backend.Del(ctx, key); err != nil {
		return err
	}
	_, err := d.WAL.Append(&pb.WalEntry{
		Op: pb.OpType_OP_DELETE_KEY, Key: key,
		TimestampMs: ts, Vclock: vc.ToProto(), OriginReplica: d.Replica,
		OriginSeq: oseq,
	})
	return err
}

func (d *Dispatcher) handleDel(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) < 2 {
		return w.WriteError("ERR wrong number of arguments")
	}
	var n int64
	for i := 1; i < len(c.Args); i++ {
		key := c.Arg(i)
		_, exists, err := d.Backend.Get(ctx, key)
		if err != nil {
			return w.WriteError("ERR backend: " + err.Error())
		}
		// Issue DEL irrespective; existence determines reply count.
		if err := d.applyDelete(ctx, key); err != nil {
			return w.WriteError("ERR " + err.Error())
		}
		if exists {
			n++
		}
	}
	return w.WriteInt(n)
}

// -----------------------------------------------------------------
// Counter handlers (PN-Counter via OP_DELTA)
// -----------------------------------------------------------------

func (d *Dispatcher) applyDelta(ctx context.Context, key string, delta int64) (int64, error) {
	// PN-Counter Observed map is RMW. Take applyMu so we serialise
	// w.r.t. concurrent ApplyRemote on the same key.
	d.applyMu.Lock()
	defer d.applyMu.Unlock()

	vc, ts, oseq := d.bumpLocal()

	// Update Observed map: bump our own component, never decrement.
	prev := d.VStore.Get(key, "", crdt.MetaKindCounter)
	obs := map[string]uint64{}
	if prev != nil && prev.Observed != nil {
		for k, v := range prev.Observed {
			obs[k] = v
		}
	}
	obs[d.Replica] = vc[d.Replica] // monotonic
	d.VStore.Put(key, "", crdt.MetaKindCounter, &crdt.Meta{
		Kind: crdt.MetaKindCounter, Observed: obs, TS: ts, Origin: d.Replica,
	})
	cur, err := d.Backend.IncrBy(ctx, key, delta)
	if err != nil {
		return 0, err
	}
	dedup := d.NextDedup()
	deltaBytes := []byte(strconv.FormatInt(delta, 10))
	_, err = d.WAL.Append(&pb.WalEntry{
		Op: pb.OpType_OP_DELTA, Key: key, Value: deltaBytes,
		TimestampMs: ts, Vclock: vc.ToProto(), OriginReplica: d.Replica, DedupId: dedup,
		OriginSeq: oseq,
	})
	return cur, err
}

func (d *Dispatcher) handleIncrBy(ctx context.Context, c *resp.Command, w *resp.Writer, sign int64) error {
	if len(c.Args) != 2 {
		return w.WriteError("ERR wrong number of arguments")
	}
	v, err := d.applyDelta(ctx, c.Arg(1), sign)
	if err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(v)
}

func (d *Dispatcher) handleIncrByArg(ctx context.Context, c *resp.Command, w *resp.Writer, sign int64) error {
	if len(c.Args) != 3 {
		return w.WriteError("ERR wrong number of arguments")
	}
	n, err := strconv.ParseInt(c.Arg(2), 10, 64)
	if err != nil {
		return w.WriteError("ERR value is not an integer or out of range")
	}
	v, err := d.applyDelta(ctx, c.Arg(1), sign*n)
	if err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(v)
}

func (d *Dispatcher) handleIncrByFloat(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	// Float counters are LWW (not PN) in our model: float addition is
	// commutative but the absolute view-of-truth is the resulting float
	// string. We treat it as a String LWW write where the new value is
	// the backend's reply after an INCRBYFLOAT applied locally.
	if len(c.Args) != 3 {
		return w.WriteError("ERR wrong number of arguments")
	}
	args := []any{"INCRBYFLOAT", c.Arg(1), c.Arg(2)}
	v, err := d.Backend.Do(ctx, args...)
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	s, _ := v.(string)
	if _, err := d.applySetString(ctx, c.Arg(1), []byte(s), 0); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteBulkString([]byte(s))
}

// -----------------------------------------------------------------
// Hash handlers
// -----------------------------------------------------------------

func (d *Dispatcher) applySetField(ctx context.Context, key, field string, value []byte) error {
	vc, ts, oseq := d.bumpLocal()

	d.VStore.Put(key, field, crdt.MetaKindField, &crdt.Meta{
		Kind: crdt.MetaKindField, VClock: vc, TS: ts, Origin: d.Replica,
	})
	if err := d.Backend.HSet(ctx, key, field, value); err != nil {
		return err
	}
	_, err := d.WAL.Append(&pb.WalEntry{
		Op: pb.OpType_OP_SET_FIELD, Key: key, Field: field, Value: value,
		TimestampMs: ts, Vclock: vc.ToProto(), OriginReplica: d.Replica,
		OriginSeq: oseq,
	})
	return err
}

func (d *Dispatcher) applyDelField(ctx context.Context, key, field string) (bool, error) {
	vc, ts, oseq := d.bumpLocal()

	d.VStore.Put(key, field, crdt.MetaKindField, &crdt.Meta{
		Kind: crdt.MetaKindField, VClock: vc, TS: ts, Origin: d.Replica, Tombstone: true,
	})
	n, err := d.Backend.HDel(ctx, key, field)
	if err != nil {
		return false, err
	}
	_, err = d.WAL.Append(&pb.WalEntry{
		Op: pb.OpType_OP_DELETE_FIELD, Key: key, Field: field,
		TimestampMs: ts, Vclock: vc.ToProto(), OriginReplica: d.Replica,
		OriginSeq: oseq,
	})
	return n > 0, err
}

func (d *Dispatcher) handleHSet(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) < 4 || (len(c.Args)-2)%2 != 0 {
		return w.WriteError("ERR wrong number of arguments for 'hset'")
	}
	key := c.Arg(1)
	var added int64
	for i := 2; i+1 < len(c.Args); i += 2 {
		field := c.Arg(i)
		_, existed, err := d.Backend.HGet(ctx, key, field)
		if err != nil {
			return w.WriteError("ERR backend: " + err.Error())
		}
		if err := d.applySetField(ctx, key, field, c.ArgBytes(i+1)); err != nil {
			return w.WriteError("ERR " + err.Error())
		}
		if !existed {
			added++
		}
	}
	return w.WriteInt(added)
}

func (d *Dispatcher) handleHMSet(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) < 4 || (len(c.Args)-2)%2 != 0 {
		return w.WriteError("ERR wrong number of arguments for 'hmset'")
	}
	for i := 2; i+1 < len(c.Args); i += 2 {
		if err := d.applySetField(ctx, c.Arg(1), c.Arg(i), c.ArgBytes(i+1)); err != nil {
			return w.WriteError("ERR " + err.Error())
		}
	}
	return w.WriteSimpleString("OK")
}

func (d *Dispatcher) handleHSetNX(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) != 4 {
		return w.WriteError("ERR wrong number of arguments")
	}
	_, existed, err := d.Backend.HGet(ctx, c.Arg(1), c.Arg(2))
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	if existed {
		return w.WriteInt(0)
	}
	if err := d.applySetField(ctx, c.Arg(1), c.Arg(2), c.ArgBytes(3)); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(1)
}

func (d *Dispatcher) handleHDel(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) < 3 {
		return w.WriteError("ERR wrong number of arguments")
	}
	var n int64
	for i := 2; i < len(c.Args); i++ {
		removed, err := d.applyDelField(ctx, c.Arg(1), c.Arg(i))
		if err != nil {
			return w.WriteError("ERR " + err.Error())
		}
		if removed {
			n++
		}
	}
	return w.WriteInt(n)
}

func (d *Dispatcher) handleHIncrBy(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	// Hash counter is implemented as field LWW on the *post-increment*
	// value, evaluated locally. Cross-region semantics: last writer wins
	// on the absolute number — matches the design's "HINCRBY simple
	// LWW" decision in §8.1 (was "no support"; v2 lifts to LWW).
	if len(c.Args) != 4 {
		return w.WriteError("ERR wrong number of arguments")
	}
	v, err := d.Backend.Do(ctx, "HINCRBY", c.Arg(1), c.Arg(2), c.Arg(3))
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	n, _ := backend.AsInt64(v)
	bs := []byte(strconv.FormatInt(n, 10))
	if err := d.applySetField(ctx, c.Arg(1), c.Arg(2), bs); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(n)
}

func (d *Dispatcher) handleHIncrByFloat(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) != 4 {
		return w.WriteError("ERR wrong number of arguments")
	}
	v, err := d.Backend.Do(ctx, "HINCRBYFLOAT", c.Arg(1), c.Arg(2), c.Arg(3))
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	s, _ := v.(string)
	if err := d.applySetField(ctx, c.Arg(1), c.Arg(2), []byte(s)); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteBulkString([]byte(s))
}

// -----------------------------------------------------------------
// Expire handlers (LWW on TTL)
// -----------------------------------------------------------------

type expireMode int

const (
	expireRel expireMode = iota
	expireAbs
)

func (d *Dispatcher) handleExpire(ctx context.Context, c *resp.Command, w *resp.Writer, mode expireMode, ms bool) error {
	if len(c.Args) < 3 {
		return w.WriteError("ERR wrong number of arguments")
	}
	n, err := strconv.ParseInt(c.Arg(2), 10, 64)
	if err != nil {
		return w.WriteError("ERR value is not an integer or out of range")
	}
	now := d.NowMillis()
	var expireAt int64
	switch mode {
	case expireRel:
		if ms {
			expireAt = now + n
		} else {
			expireAt = now + n*1000
		}
	case expireAbs:
		if ms {
			expireAt = n
		} else {
			expireAt = n * 1000
		}
	}
	_, exists, err := d.Backend.Get(ctx, c.Arg(1))
	if err != nil {
		return w.WriteError("ERR backend: " + err.Error())
	}
	if !exists {
		// Key may be a Hash; also try.
		hgRes, err := d.Backend.Do(ctx, "EXISTS", c.Arg(1))
		if err == nil {
			if n, ok := backend.AsInt64(hgRes); ok && n == 1 {
				exists = true
			}
		}
	}
	if !exists {
		return w.WriteInt(0)
	}
	if err := d.applyExpire(ctx, c.Arg(1), expireAt); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(1)
}

func (d *Dispatcher) handlePersist(ctx context.Context, c *resp.Command, w *resp.Writer) error {
	if len(c.Args) != 2 {
		return w.WriteError("ERR wrong number of arguments")
	}
	if err := d.applyExpire(ctx, c.Arg(1), 0); err != nil {
		return w.WriteError("ERR " + err.Error())
	}
	return w.WriteInt(1)
}

func (d *Dispatcher) applyExpire(ctx context.Context, key string, expireAtMs int64) error {
	vc, ts, oseq := d.bumpLocal()
	d.VStore.Put(key, "", crdt.MetaKindExpire, &crdt.Meta{
		Kind: crdt.MetaKindExpire, VClock: vc, TS: ts, Origin: d.Replica, ExpireAt: expireAtMs,
	})
	_ = d.Backend.PExpireAt(ctx, key, expireAtMs)
	_, err := d.WAL.Append(&pb.WalEntry{
		Op: pb.OpType_OP_EXPIRE, Key: key, ExpireAtMs: expireAtMs,
		TimestampMs: ts, Vclock: vc.ToProto(), OriginReplica: d.Replica,
		OriginSeq: oseq,
	})
	return err
}

// -----------------------------------------------------------------
// Reply translation helpers
// -----------------------------------------------------------------

func writeReply(w *resp.Writer, v any, err error) error {
	if err != nil {
		// go-redis uses the special error "redis: nil" for nil bulks.
		if strings.HasSuffix(err.Error(), "redis: nil") {
			return w.WriteNullBulk()
		}
		return w.WriteError("ERR " + err.Error())
	}
	switch t := v.(type) {
	case nil:
		return w.WriteNullBulk()
	case string:
		// Could be "OK" simple-string OR a payload bulk. We can't tell
		// after go-redis; "OK" is the common conventional reply.
		if t == "OK" || t == "PONG" || t == "QUEUED" {
			return w.WriteSimpleString(t)
		}
		return w.WriteBulkString([]byte(t))
	case []byte:
		return w.WriteBulkString(t)
	case int64:
		return w.WriteInt(t)
	case int:
		return w.WriteInt(int64(t))
	case bool:
		if t {
			return w.WriteInt(1)
		}
		return w.WriteInt(0)
	case []any:
		if err := w.WriteArrayHeader(len(t)); err != nil {
			return err
		}
		for _, item := range t {
			if err := writeReply(w, item, nil); err != nil {
				return err
			}
		}
		return nil
	case []string:
		if err := w.WriteArrayHeader(len(t)); err != nil {
			return err
		}
		for _, s := range t {
			if err := w.WriteBulkString([]byte(s)); err != nil {
				return err
			}
		}
		return nil
	case map[string]string:
		if err := w.WriteArrayHeader(len(t) * 2); err != nil {
			return err
		}
		for k, vv := range t {
			if err := w.WriteBulkString([]byte(k)); err != nil {
				return err
			}
			if err := w.WriteBulkString([]byte(vv)); err != nil {
				return err
			}
		}
		return nil
	}
	return w.WriteError(fmt.Sprintf("ERR unsupported reply type %T", v))
}
