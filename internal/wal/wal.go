// Package wal implements the proxy's segmented write-ahead log.
//
// Layout
//
//	wal_dir/
//	  00000000000000000001.wal   sealed segment, append-only
//	  00000000000000010001.wal   active segment, append-only
//	  state.json                 per-target watermarks + commit watermark
//
// Each segment is a stream of length-prefixed proto WalEntry records:
//
//	<varint payload_size><WalEntry bytes><crc32>
//
// Records carry a globally monotonic seq_id. The WAL itself produces
// the seq_id when entries are appended; callers do NOT pre-assign it.
//
// Targets register with the WAL and pull pending tails per their own
// watermark; the WAL never deletes a sealed segment until ALL registered
// targets have ack'd past its end.
package wal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	pb "github.com/geoproxy/geoproxy/proto"
	"google.golang.org/protobuf/proto"
)

const (
	segmentExt        = ".wal"
	segmentNameDigits = 20
	stateFile         = "state.json"
	defaultSegmentMax = int64(64 << 20) // 64 MiB sealed roll-over
)

// Options configures the WAL.
type Options struct {
	Dir            string
	SegmentMaxSize int64 // 0 -> default
}

// WAL is the segmented write-ahead log.
type WAL struct {
	mu         sync.Mutex
	dir        string
	segmentMax int64

	segments    []*segment
	active      *segment
	nextSeq     uint64
	commitWM    uint64            // floor of all per-target watermarks
	targets     map[string]uint64 // target name -> last acked seq
	notifyChans []chan struct{}
}

// segment represents one sealed-or-active segment file.
type segment struct {
	id     uint64 // first seq in this segment
	endSeq uint64 // last seq in this segment (0 if active)
	path   string
	file   *os.File
	size   int64
}

// Open opens or creates a WAL under opts.Dir.
func Open(opts Options) (*WAL, error) {
	if opts.Dir == "" {
		return nil, errors.New("wal: Dir required")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	if opts.SegmentMaxSize == 0 {
		opts.SegmentMaxSize = defaultSegmentMax
	}

	w := &WAL{
		dir:        opts.Dir,
		segmentMax: opts.SegmentMaxSize,
		targets:    map[string]uint64{},
	}
	if err := w.loadState(); err != nil {
		return nil, err
	}
	if err := w.loadSegments(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *WAL) loadState() error {
	b, err := os.ReadFile(filepath.Join(w.dir, stateFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st struct {
		NextSeq  uint64            `json:"next_seq"`
		CommitWM uint64            `json:"commit_wm"`
		Targets  map[string]uint64 `json:"targets"`
	}
	if err := json.Unmarshal(b, &st); err != nil {
		return err
	}
	w.nextSeq = st.NextSeq
	w.commitWM = st.CommitWM
	if st.Targets != nil {
		w.targets = st.Targets
	}
	return nil
}

func (w *WAL) saveStateLocked() error {
	st := struct {
		NextSeq  uint64            `json:"next_seq"`
		CommitWM uint64            `json:"commit_wm"`
		Targets  map[string]uint64 `json:"targets"`
	}{w.nextSeq, w.commitWM, w.targets}
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(w.dir, stateFile+".tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(w.dir, stateFile))
}

func (w *WAL) loadSegments() error {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return err
	}
	var ids []uint64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), segmentExt) {
			continue
		}
		base := strings.TrimSuffix(e.Name(), segmentExt)
		id, err := strconv.ParseUint(base, 10, 64)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)

	for i, id := range ids {
		seg := &segment{
			id:   id,
			path: filepath.Join(w.dir, fmt.Sprintf("%0*d%s", segmentNameDigits, id, segmentExt)),
		}
		f, err := os.OpenFile(seg.path, os.O_RDWR, 0o644)
		if err != nil {
			return err
		}
		fi, err := f.Stat()
		if err != nil {
			f.Close()
			return err
		}
		seg.size = fi.Size()

		// determine endSeq by scanning last record (only for sealed)
		isLast := i == len(ids)-1
		if !isLast {
			seg.endSeq, err = scanLastSeq(f)
			if err != nil {
				f.Close()
				return err
			}
		}
		f.Close()
		w.segments = append(w.segments, seg)
	}
	if len(w.segments) > 0 {
		// open last as active
		last := w.segments[len(w.segments)-1]
		f, err := os.OpenFile(last.path, os.O_RDWR|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		last.file = f
		w.active = last
		// recover nextSeq from the active segment if state.json was stale
		lastSeq, err := scanLastSeq(f)
		if err != nil {
			return err
		}
		if lastSeq+1 > w.nextSeq {
			w.nextSeq = lastSeq + 1
		}
	}
	if w.nextSeq == 0 {
		w.nextSeq = 1
	}
	return nil
}

// rollLocked starts a new active segment beginning at w.nextSeq.
func (w *WAL) rollLocked() error {
	if w.active != nil {
		// seal current active
		w.active.endSeq = w.nextSeq - 1
		if err := w.active.file.Sync(); err != nil {
			return err
		}
		if err := w.active.file.Close(); err != nil {
			return err
		}
		w.active.file = nil
	}
	id := w.nextSeq
	path := filepath.Join(w.dir, fmt.Sprintf("%0*d%s", segmentNameDigits, id, segmentExt))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	seg := &segment{id: id, path: path, file: f}
	w.segments = append(w.segments, seg)
	w.active = seg
	return nil
}

// Append assigns a seq_id to e and writes it, returning the assigned
// seq. Caller must NOT have set e.SeqId beforehand.
func (w *WAL) Append(e *pb.WalEntry) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active == nil {
		if err := w.rollLocked(); err != nil {
			return 0, err
		}
	}
	e.SeqId = w.nextSeq
	w.nextSeq++

	if err := writeRecord(w.active.file, e); err != nil {
		return 0, err
	}
	fi, _ := w.active.file.Stat()
	if fi != nil {
		w.active.size = fi.Size()
	}
	if w.active.size >= w.segmentMax {
		if err := w.rollLocked(); err != nil {
			return 0, err
		}
	}
	if err := w.saveStateLocked(); err != nil {
		return 0, err
	}
	w.notifyAllLocked()
	return e.SeqId, nil
}

// NextSeq returns the seq the NEXT Append will assign.
func (w *WAL) NextSeq() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextSeq
}

// RegisterTarget makes the WAL aware of a target. If the target is new
// it starts at watermark 0 (everything pending). If known, returns the
// existing watermark.
func (w *WAL) RegisterTarget(name string) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if v, ok := w.targets[name]; ok {
		return v
	}
	w.targets[name] = 0
	_ = w.saveStateLocked()
	return 0
}

// AckTarget moves the per-target watermark forward.
func (w *WAL) AckTarget(name string, seq uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	cur, ok := w.targets[name]
	if !ok {
		return fmt.Errorf("wal: unknown target %q", name)
	}
	if seq > cur {
		w.targets[name] = seq
	}
	w.recomputeCommitWMLocked()
	return w.saveStateLocked()
}

// CommitWM returns the current commit watermark = min(all targets).
func (w *WAL) CommitWM() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.commitWM
}

func (w *WAL) recomputeCommitWMLocked() {
	if len(w.targets) == 0 {
		w.commitWM = w.nextSeq - 1
		return
	}
	min := ^uint64(0)
	for _, v := range w.targets {
		if v < min {
			min = v
		}
	}
	w.commitWM = min
}

// CompactBefore deletes sealed segments whose endSeq < seq.
func (w *WAL) CompactBefore(seq uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	keep := w.segments[:0]
	for _, s := range w.segments {
		if s == w.active || s.endSeq == 0 {
			keep = append(keep, s)
			continue
		}
		if s.endSeq < seq {
			_ = os.Remove(s.path)
			continue
		}
		keep = append(keep, s)
	}
	w.segments = keep
	return nil
}

// Targets returns a snapshot of registered target watermarks.
func (w *WAL) Targets() map[string]uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make(map[string]uint64, len(w.targets))
	for k, v := range w.targets {
		out[k] = v
	}
	return out
}

// GetUnackedFor returns up to maxBatch entries with seq > target's wm.
// Entries are returned in seq order.
func (w *WAL) GetUnackedFor(target string, maxBatch int) ([]*pb.WalEntry, error) {
	w.mu.Lock()
	wm, ok := w.targets[target]
	segs := append([]*segment(nil), w.segments...)
	w.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("wal: unknown target %q", target)
	}
	out := make([]*pb.WalEntry, 0, maxBatch)
	for _, seg := range segs {
		// skip sealed segs that are entirely <= wm
		if seg.endSeq != 0 && seg.endSeq <= wm {
			continue
		}
		f, err := os.Open(seg.path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		err = scanRecords(f, func(e *pb.WalEntry) (bool, error) {
			if e.SeqId <= wm {
				return true, nil
			}
			out = append(out, e)
			if len(out) >= maxBatch {
				return false, nil
			}
			return true, nil
		})
		f.Close()
		if err != nil {
			return nil, err
		}
		if len(out) >= maxBatch {
			break
		}
	}
	return out, nil
}

// ScanAll iterates every record in seq-id order across all segments,
// from the lowest seq still on disk through the active tail. The
// callback returns (continue, err); returning false stops cleanly.
//
// Used by:
//   - dispatcher startup recovery (rebuild in-memory CRDT state +
//     nextOriginSeq from durable log; see proxy.Dispatcher.Restore)
//   - tests inspecting the on-disk log
//
// ScanAll skips segments that have been compacted away (their entries
// are then assumed to be subsumed by a snapshot covering them).
func (w *WAL) ScanAll(cb func(*pb.WalEntry) (bool, error)) error {
	w.mu.Lock()
	segs := append([]*segment(nil), w.segments...)
	w.mu.Unlock()
	for _, seg := range segs {
		f, err := os.Open(seg.path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		stop := false
		err = scanRecords(f, func(e *pb.WalEntry) (bool, error) {
			cont, err := cb(e)
			if !cont {
				stop = true
			}
			return cont, err
		})
		f.Close()
		if err != nil {
			return err
		}
		if stop {
			return nil
		}
	}
	return nil
}

// FirstSegmentStart returns the first seq covered by any segment still
// on disk, or 0 if the WAL is empty. Useful to decide whether a
// snapshot's seq_up_to + 1 is still tail-replayable from the WAL.
func (w *WAL) FirstSegmentStart() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.segments) == 0 {
		return 0
	}
	return w.segments[0].id
}

// FirstSegmentPath returns the on-disk path of the lowest-seq segment
// (any of the segments works for filepath.Dir purposes). Returns ""
// if no segments exist. Test-only helper.
func (w *WAL) FirstSegmentPath() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.segments) == 0 {
		return ""
	}
	return w.segments[0].path
}

// Notify returns a channel that's signalled (non-blocking) whenever new
// records are appended. Receivers re-poll GetUnackedFor on signal.
func (w *WAL) Notify() <-chan struct{} {
	ch := make(chan struct{}, 1)
	w.mu.Lock()
	w.notifyChans = append(w.notifyChans, ch)
	w.mu.Unlock()
	return ch
}

func (w *WAL) notifyAllLocked() {
	for _, ch := range w.notifyChans {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// Close flushes and closes the active segment.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active != nil && w.active.file != nil {
		_ = w.active.file.Sync()
		_ = w.active.file.Close()
		w.active.file = nil
	}
	return w.saveStateLocked()
}

// =====================================================================
// Record codec
// =====================================================================

func writeRecord(f *os.File, e *pb.WalEntry) error {
	body, err := proto.Marshal(e)
	if err != nil {
		return err
	}
	var hdr [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(hdr[:], uint64(len(body)))
	if _, err := f.Write(hdr[:n]); err != nil {
		return err
	}
	if _, err := f.Write(body); err != nil {
		return err
	}
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], crc32.ChecksumIEEE(body))
	if _, err := f.Write(crc[:]); err != nil {
		return err
	}
	return nil
}

// scanRecords iterates records in f from current offset; cb returns
// (continue, error). Truncated tails (partial record) are ignored — the
// WAL tolerates an unfinished tail-write at process crash.
func scanRecords(f *os.File, cb func(*pb.WalEntry) (bool, error)) error {
	r := newReader(f)
	for {
		body, err := r.readRecord()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if errors.Is(err, errTruncated) {
			return nil
		}
		if err != nil {
			return err
		}
		var e pb.WalEntry
		if err := proto.Unmarshal(body, &e); err != nil {
			return err
		}
		cont, err := cb(&e)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
}

// scanLastSeq returns the seq_id of the last well-formed record in f.
func scanLastSeq(f *os.File) (uint64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	var last uint64
	err := scanRecords(f, func(e *pb.WalEntry) (bool, error) {
		last = e.SeqId
		return true, nil
	})
	return last, err
}

// reader is a buffered varint+payload+crc record reader.
type recReader struct {
	r       *os.File
	buf     []byte
	bufPos  int
	bufFill int
}

var errTruncated = errors.New("wal: truncated record")

func newReader(f *os.File) *recReader { return &recReader{r: f, buf: make([]byte, 64*1024)} }

func (r *recReader) ensure(n int) error {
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
		nr, err := r.r.Read(r.buf[r.bufFill:])
		if nr > 0 {
			r.bufFill += nr
			continue
		}
		if errors.Is(err, io.EOF) {
			if r.bufFill-r.bufPos == 0 {
				return io.EOF
			}
			return errTruncated
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *recReader) readRecord() ([]byte, error) {
	// read varint length
	if err := r.ensure(1); err != nil {
		return nil, err
	}
	// try expanding until varint complete (max 10 bytes)
	for {
		l, n := binary.Uvarint(r.buf[r.bufPos:r.bufFill])
		if n > 0 {
			// have length, ensure body+crc
			r.bufPos += n
			if err := r.ensure(int(l) + 4); err != nil {
				return nil, errTruncated
			}
			body := make([]byte, l)
			copy(body, r.buf[r.bufPos:r.bufPos+int(l)])
			r.bufPos += int(l)
			gotCRC := binary.BigEndian.Uint32(r.buf[r.bufPos : r.bufPos+4])
			r.bufPos += 4
			if gotCRC != crc32.ChecksumIEEE(body) {
				return nil, fmt.Errorf("wal: CRC mismatch")
			}
			return body, nil
		}
		if n == 0 {
			// need more bytes
			if err := r.ensure(r.bufFill - r.bufPos + 1); err != nil {
				return nil, errTruncated
			}
			continue
		}
		// n < 0 -> overflow
		return nil, fmt.Errorf("wal: varint overflow")
	}
}
