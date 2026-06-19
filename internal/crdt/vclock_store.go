package crdt

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// MetaKind tags the kind of CRDT metadata held under a Meta key.
type MetaKind uint8

const (
	MetaKindString  MetaKind = 1 // LWW-Register on a whole-key value
	MetaKindField   MetaKind = 2 // per-field LWW on a hash field
	MetaKindCounter MetaKind = 3 // PN-counter, no LWW; uses observed map
	MetaKindExpire  MetaKind = 4 // LWW on TTL/expire-at
)

// Meta is the unit of CRDT metadata persisted by the proxy.
//
// For LWW kinds (String / Field / Expire): VClock + TS + Origin form the
// LWW witness; Tombstone marks deletion (so SET "" is distinguishable
// from DEL).
//
// For Counter kind: Observed[replica] is the highest counter component
// from that replica we've already incorporated into the backend value.
// On merge we add (incoming.delta where incoming.vclock[r] > Observed[r]).
type Meta struct {
	Kind      MetaKind          `json:"k"`
	VClock    map[string]uint64 `json:"v"`
	TS        int64             `json:"t"`
	Origin    string            `json:"o"`
	Tombstone bool              `json:"d,omitempty"`
	ExpireAt  int64             `json:"e,omitempty"` // ms; only for MetaKindExpire
	Observed  map[string]uint64 `json:"obs,omitempty"`
}

// metaKey is the in-memory map key. For string/expire/counter, field is "".
type metaKey struct {
	Key   string
	Field string
	Kind  MetaKind
}

// VClockStore is the proxy's persistent CRDT metadata catalogue.
//
// Persistence model: a JSON snapshot file on every Put under a single
// mutex. This is intentionally simple — for the working set sizes we
// target (millions of keys) and the throughput envelope (tens of
// thousands of ops/sec), the dominant cost is forwarding to backend +
// WAL append, not metadata ser/deser. If profiling later shows it as a
// bottleneck we can swap in an LSM (e.g. badger) without touching call
// sites.
type VClockStore struct {
	mu        sync.RWMutex
	path      string
	dirty     bool
	closed    bool
	flushTick *time.Ticker
	stopCh    chan struct{}
	wg        sync.WaitGroup
	data      map[metaKey]*Meta
}

// OpenVClockStore opens (or creates) a store at path. If path is empty
// the store is in-memory only.
func OpenVClockStore(path string) (*VClockStore, error) {
	s := &VClockStore{
		path:   path,
		data:   make(map[metaKey]*Meta),
		stopCh: make(chan struct{}),
	}
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		if err := s.load(); err != nil {
			return nil, err
		}
		s.flushTick = time.NewTicker(500 * time.Millisecond)
		s.wg.Add(1)
		go s.flushLoop()
	}
	return s, nil
}

// load reads the JSON snapshot if it exists.
func (s *VClockStore) load() error {
	b, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var dump map[string]*Meta
	if len(b) == 0 {
		return nil
	}
	if err := json.Unmarshal(b, &dump); err != nil {
		return err
	}
	for k, m := range dump {
		mk, ok := decodeMetaKey(k)
		if !ok {
			continue
		}
		s.data[mk] = m
	}
	return nil
}

func (s *VClockStore) flushLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.stopCh:
			_ = s.flush()
			return
		case <-s.flushTick.C:
			_ = s.flush()
		}
	}
}

// flush atomically writes the snapshot if dirty.
func (s *VClockStore) flush() error {
	s.mu.Lock()
	if !s.dirty || s.path == "" {
		s.mu.Unlock()
		return nil
	}
	dump := make(map[string]*Meta, len(s.data))
	for k, m := range s.data {
		dump[encodeMetaKey(k)] = m
	}
	s.dirty = false
	s.mu.Unlock()

	tmp := s.path + ".tmp"
	b, err := json.Marshal(dump)
	if err != nil {
		return err
	}
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

// Close flushes and stops the background loop.
func (s *VClockStore) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	if s.flushTick != nil {
		s.flushTick.Stop()
		close(s.stopCh)
		s.wg.Wait()
	}
	return s.flush()
}

// Get returns the meta record (or nil if absent). The returned value is
// a copy; callers may mutate freely.
func (s *VClockStore) Get(key, field string, kind MetaKind) *Meta {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.data[metaKey{Key: key, Field: field, Kind: kind}]
	if !ok {
		return nil
	}
	return cloneMeta(m)
}

// Put writes meta for (key, field, kind). The store takes ownership of
// the pointer's data (callers should not mutate after Put).
func (s *VClockStore) Put(key, field string, kind MetaKind, m *Meta) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[metaKey{Key: key, Field: field, Kind: kind}] = m
	s.dirty = true
}

// DeleteKey removes ALL metadata associated with key (string + every
// hash field + counter + expire). Used when a backend key is gone via
// LWW tombstone or DEL.
func (s *VClockStore) DeleteKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.data {
		if k.Key == key {
			delete(s.data, k)
		}
	}
	s.dirty = true
}

// DeleteField removes only the metadata for one (key, field).
func (s *VClockStore) DeleteField(key, field string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, metaKey{Key: key, Field: field, Kind: MetaKindField})
	s.dirty = true
}

// SnapshotEntries returns a copy of all entries (used by snapshot
// builder).
type SnapshotEntry struct {
	Key   string
	Field string
	Kind  MetaKind
	Meta  *Meta
}

func (s *VClockStore) SnapshotEntries() []SnapshotEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]SnapshotEntry, 0, len(s.data))
	for k, m := range s.data {
		out = append(out, SnapshotEntry{
			Key: k.Key, Field: k.Field, Kind: k.Kind, Meta: cloneMeta(m),
		})
	}
	return out
}

func cloneMeta(m *Meta) *Meta {
	if m == nil {
		return nil
	}
	out := *m
	if m.VClock != nil {
		out.VClock = make(map[string]uint64, len(m.VClock))
		for k, v := range m.VClock {
			out.VClock[k] = v
		}
	}
	if m.Observed != nil {
		out.Observed = make(map[string]uint64, len(m.Observed))
		for k, v := range m.Observed {
			out.Observed[k] = v
		}
	}
	return &out
}

// encodeMetaKey / decodeMetaKey: persist (kind, key, field) triple as a
// single JSON map key. Format: "<kind>:<keyLen>:<key><field>".
func encodeMetaKey(k metaKey) string {
	// Use a delimiter that's invalid in length prefixes ("/") to avoid
	// ambiguity between key and field boundaries.
	return jsonKey(k.Kind, k.Key, k.Field)
}

func decodeMetaKey(s string) (metaKey, bool) {
	return parseJSONKey(s)
}
