// Package snapshot builds and streams "state-of-world" snapshots for
// long-disconnect catch-up.
//
// A snapshot is a single file, atomically renamed into place, that
// contains:
//
//   - one SnapshotHeader (version, seq_up_to, source ids)
//   - N SnapshotEntry records, one per (key, field, kind) currently
//     present in the proxy's CRDT meta store
//
// Format mirrors the WAL: varint length-prefixed proto bytes, no CRC
// (the file is rewritten from scratch on each build, so a torn write
// is detected by the temp-rename + version check).
//
// Build strategy:
//
//	for each meta in vstore.SnapshotEntries():
//	    if Tombstone -> skip (don't ship deleted items)
//	    fetch current value from backend (Get / HGet)
//	    emit SnapshotEntry{op, key, field, value, ts, vc, origin, expire}
//
// Counters are emitted as OP_DELTA entries whose Value is the *current*
// backend integer (recipient's PN-Counter Observed map will absorb it
// idempotently).
//
// StreamLatest:
//   - sends header
//   - sends each entry via the supplied callback
//   - sends a SnapshotEnd marker
//   - returns seq_up_to so the caller can resume tailing the WAL
package snapshot

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/geoproxy/geoproxy/internal/backend"
	"github.com/geoproxy/geoproxy/internal/crdt"
	"github.com/geoproxy/geoproxy/internal/wal"
	pb "github.com/geoproxy/geoproxy/proto"
	"google.golang.org/protobuf/proto"
)

const (
	snapshotPrefix  = "snap-"
	snapshotSuffix  = ".snap"
	snapshotVersion = uint32(1)
)

// Manager builds and serves snapshots.
type Manager struct {
	dir    string
	region string
	local  string

	be     *backend.Backend
	vstore *crdt.VClockStore
	wal    *wal.WAL

	mu      sync.Mutex
	current string // path of latest snapshot file
	upTo    uint64
}

// Options configures a Manager.
type Options struct {
	Dir          string
	Region       string
	LocalReplica string
	Backend      *backend.Backend
	VStore       *crdt.VClockStore
	WAL          *wal.WAL
}

// Open creates (or reopens) a Manager. If existing snapshot files are
// present, Open picks the latest by parsed seq_up_to.
func Open(opts Options) (*Manager, error) {
	if opts.Dir == "" {
		return nil, errors.New("snapshot: Dir required")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	m := &Manager{
		dir: opts.Dir, region: opts.Region, local: opts.LocalReplica,
		be: opts.Backend, vstore: opts.VStore, wal: opts.WAL,
	}
	if path, seq := latestExistingSnap(opts.Dir); path != "" {
		m.current = path
		m.upTo = seq
	}
	return m, nil
}

// LatestSeq is the seq_up_to of the most recent built snapshot, or 0.
func (m *Manager) LatestSeq() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.upTo
}

// MaintainOnce runs ONE iteration of the snapshot+compact loop:
//
//  1. Build a fresh snapshot reflecting the proxy's current state.
//     The captured seq_up_to is the highest seq seen up to that
//     moment; subsequent appends will be served by tail-replay on top
//     of the snapshot.
//
//  2. Compact the WAL: drop sealed segments whose entire contents are
//     covered by BOTH (a) the snapshot we just built AND (b) every
//     registered peer's ack watermark. The intersection is what's
//     truly free to delete:
//
//       - the snapshot guarantees we won't need those entries for
//         metadata replay on this node's restart, and
//       - the peer ack watermarks guarantee we won't need them to
//         ship to a still-behind peer.
//
//     Without (b), removing a segment would orphan a peer that had
//     fallen behind below seq_up_to. Without (a), a restart would
//     find an empty WAL but no snapshot to recover from. We need
//     BOTH to advance the GC frontier.
func (m *Manager) MaintainOnce(ctx context.Context) error {
	upTo, _, err := m.Build(ctx)
	if err != nil {
		return err
	}
	floor := upTo
	for _, peerSeq := range m.wal.Targets() {
		if peerSeq < floor {
			floor = peerSeq
		}
	}
	if floor == 0 {
		return nil
	}
	// CompactBefore deletes segments with endSeq < floor+1; we want to
	// drop segments wholly <= floor, so pass floor+1.
	return m.wal.CompactBefore(floor + 1)
}

// Run starts a background loop that calls MaintainOnce every interval.
// Returns a stop function the caller MUST invoke at shutdown to drain
// the loop. interval <= 0 disables periodic builds (caller may still
// invoke MaintainOnce manually, useful for tests).
func (m *Manager) Run(interval time.Duration, logErr func(error)) (stop func()) {
	if interval <= 0 {
		return func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := m.MaintainOnce(ctx); err != nil && logErr != nil {
					logErr(err)
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// Build constructs a fresh snapshot file. seqUpTo is captured BEFORE
// scanning meta, ensuring any subsequent WAL append (seq > seqUpTo)
// will be replayed by tail-sync after the snapshot consumer catches up.
func (m *Manager) Build(ctx context.Context) (uint64, string, error) {
	seqUpTo := m.wal.NextSeq() - 1
	entries := m.vstore.SnapshotEntries()

	tmp := filepath.Join(m.dir, fmt.Sprintf("%s%020d%s.tmp", snapshotPrefix, seqUpTo, snapshotSuffix))
	final := filepath.Join(m.dir, fmt.Sprintf("%s%020d%s", snapshotPrefix, seqUpTo, snapshotSuffix))
	f, err := os.Create(tmp)
	if err != nil {
		return 0, "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()

	header := &pb.SnapshotHeader{
		Version: snapshotVersion, SeqUpTo: seqUpTo,
		SourceRegion: m.region, SourceReplica: m.local,
	}
	if err := writeProto(f, header); err != nil {
		return 0, "", err
	}

	for _, ent := range entries {
		if ent.Meta == nil || ent.Meta.Tombstone {
			continue
		}
		select {
		case <-ctx.Done():
			return 0, "", ctx.Err()
		default:
		}
		se, err := m.materialise(ctx, ent)
		if err != nil {
			return 0, "", err
		}
		if se == nil {
			continue
		}
		if err := writeProto(f, se); err != nil {
			return 0, "", err
		}
	}
	if err := f.Sync(); err != nil {
		return 0, "", err
	}
	if err := f.Close(); err != nil {
		return 0, "", err
	}
	if err := os.Rename(tmp, final); err != nil {
		return 0, "", err
	}
	cleanup = false

	m.mu.Lock()
	prev := m.current
	m.current = final
	m.upTo = seqUpTo
	m.mu.Unlock()

	// Best-effort: drop strictly older snapshots (keep only the newest).
	if prev != "" && prev != final {
		_ = os.Remove(prev)
	}
	return seqUpTo, final, nil
}

// materialise turns a meta entry into a SnapshotEntry by reading the
// current backend value. Missing / nil-valued backend reads cause the
// entry to be skipped (the meta is stale w.r.t. the backend).
func (m *Manager) materialise(ctx context.Context, ent crdt.SnapshotEntry) (*pb.SnapshotEntry, error) {
	switch ent.Kind {
	case crdt.MetaKindString:
		v, ok, err := m.be.Get(ctx, ent.Key)
		if err != nil || !ok {
			return nil, err
		}
		return &pb.SnapshotEntry{
			Op:           pb.OpType_OP_SET_STRING,
			Key:          ent.Key,
			Value:        v,
			TimestampMs:  ent.Meta.TS,
			Vclock:       toVClock(ent.Meta.VClock),
			OriginReplica: ent.Meta.Origin,
		}, nil
	case crdt.MetaKindField:
		v, ok, err := m.be.HGet(ctx, ent.Key, ent.Field)
		if err != nil || !ok {
			return nil, err
		}
		return &pb.SnapshotEntry{
			Op:           pb.OpType_OP_SET_FIELD,
			Key:          ent.Key,
			Field:        ent.Field,
			Value:        v,
			TimestampMs:  ent.Meta.TS,
			Vclock:       toVClock(ent.Meta.VClock),
			OriginReplica: ent.Meta.Origin,
		}, nil
	case crdt.MetaKindCounter:
		v, ok, err := m.be.Get(ctx, ent.Key)
		if err != nil || !ok {
			return nil, err
		}
		// SnapshotEntry uses Vclock derived from Observed map: this
		// IS the precise per-replica view that the recipient's
		// Observed should be set to after applying.
		return &pb.SnapshotEntry{
			Op:           pb.OpType_OP_DELTA,
			Key:          ent.Key,
			Value:        v, // ASCII int64
			TimestampMs:  ent.Meta.TS,
			Vclock:       toVClock(ent.Meta.Observed),
			OriginReplica: ent.Meta.Origin,
		}, nil
	case crdt.MetaKindExpire:
		return &pb.SnapshotEntry{
			Op:           pb.OpType_OP_EXPIRE,
			Key:          ent.Key,
			TimestampMs:  ent.Meta.TS,
			Vclock:       toVClock(ent.Meta.VClock),
			OriginReplica: ent.Meta.Origin,
			ExpireAtMs:   ent.Meta.ExpireAt,
		}, nil
	}
	return nil, nil
}

// StreamLatest sends the latest snapshot header + entries through send,
// followed by a SnapshotEnd marker. Returns the seq_up_to consumed so
// the caller can resume tailing.
//
// If no snapshot exists yet, returns (0, nil) without sending anything.
// Caller MUST then fall back to live tail from seq=1.
func (m *Manager) StreamLatest(ctx context.Context, send func(env *pb.Envelope) error) (uint64, error) {
	m.mu.Lock()
	path := m.current
	upTo := m.upTo
	m.mu.Unlock()
	if path == "" {
		return 0, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	r := newReader(f)
	// First record MUST be the header.
	body, err := r.next()
	if err != nil {
		return 0, fmt.Errorf("snapshot: read header: %w", err)
	}
	header := &pb.SnapshotHeader{}
	if err := proto.Unmarshal(body, header); err != nil {
		return 0, err
	}
	if header.Version != snapshotVersion {
		return 0, fmt.Errorf("snapshot: unsupported version %d", header.Version)
	}
	if err := send(&pb.Envelope{Msg: &pb.Envelope_SnapshotHeader{SnapshotHeader: header}}); err != nil {
		return 0, err
	}

	for {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		default:
		}
		body, err := r.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, err
		}
		entry := &pb.SnapshotEntry{}
		if err := proto.Unmarshal(body, entry); err != nil {
			return 0, err
		}
		if err := send(&pb.Envelope{Msg: &pb.Envelope_SnapshotEntry{SnapshotEntry: entry}}); err != nil {
			return 0, err
		}
	}
	if err := send(&pb.Envelope{Msg: &pb.Envelope_SnapshotEnd{SnapshotEnd: &pb.SnapshotEnd{SeqUpTo: upTo}}}); err != nil {
		return 0, err
	}
	return upTo, nil
}

// =====================================================================
// Helpers
// =====================================================================

func toVClock(m map[string]uint64) *pb.VectorClock {
	if m == nil {
		return &pb.VectorClock{Counters: map[string]uint64{}}
	}
	out := make(map[string]uint64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return &pb.VectorClock{Counters: out}
}

func writeProto(w io.Writer, msg proto.Message) error {
	body, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	var hdr [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(hdr[:], uint64(len(body)))
	if _, err := w.Write(hdr[:n]); err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	return nil
}

// reader: simple varint+body iterator.
type reader struct {
	f       *os.File
	buf     []byte
	bufPos  int
	bufFill int
}

func newReader(f *os.File) *reader { return &reader{f: f, buf: make([]byte, 64*1024)} }

func (r *reader) ensure(n int) error {
	for r.bufFill-r.bufPos < n {
		if r.bufPos > 0 {
			copy(r.buf, r.buf[r.bufPos:r.bufFill])
			r.bufFill -= r.bufPos
			r.bufPos = 0
		}
		if r.bufFill == len(r.buf) {
			grown := make([]byte, len(r.buf)*2)
			copy(grown, r.buf[:r.bufFill])
			r.buf = grown
		}
		nr, err := r.f.Read(r.buf[r.bufFill:])
		if nr > 0 {
			r.bufFill += nr
			continue
		}
		if errors.Is(err, io.EOF) {
			if r.bufFill-r.bufPos == 0 {
				return io.EOF
			}
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *reader) next() ([]byte, error) {
	if err := r.ensure(1); err != nil {
		return nil, err
	}
	for {
		l, n := binary.Uvarint(r.buf[r.bufPos:r.bufFill])
		if n > 0 {
			r.bufPos += n
			if err := r.ensure(int(l)); err != nil {
				return nil, err
			}
			body := make([]byte, l)
			copy(body, r.buf[r.bufPos:r.bufPos+int(l)])
			r.bufPos += int(l)
			return body, nil
		}
		if n == 0 {
			if err := r.ensure(r.bufFill - r.bufPos + 1); err != nil {
				return nil, err
			}
			continue
		}
		return nil, fmt.Errorf("snapshot: varint overflow")
	}
}

// latestExistingSnap returns the (path, seqUpTo) of the highest-seq
// snapshot file in dir, or ("", 0) if none.
func latestExistingSnap(dir string) (string, uint64) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", 0
	}
	var best uint64
	var bestPath string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, snapshotPrefix) || !strings.HasSuffix(name, snapshotSuffix) {
			continue
		}
		core := strings.TrimSuffix(strings.TrimPrefix(name, snapshotPrefix), snapshotSuffix)
		seq, err := strconv.ParseUint(core, 10, 64)
		if err != nil {
			continue
		}
		if seq >= best {
			best = seq
			bestPath = filepath.Join(dir, name)
		}
	}
	return bestPath, best
}

// sortableSnaps lets unit tests deterministically exercise multi-snap
// dir cleanup. Not used in production code paths.
type sortableSnaps []string

func (s sortableSnaps) Len() int           { return len(s) }
func (s sortableSnaps) Less(i, j int) bool { return s[i] < s[j] }
func (s sortableSnaps) Swap(i, j int)      { s[i], s[j] = s[j], s[i] }

var _ sort.Interface = sortableSnaps{}
