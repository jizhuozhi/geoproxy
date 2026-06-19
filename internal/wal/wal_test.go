package wal

import (
	"path/filepath"
	"testing"

	pb "github.com/geoproxy/geoproxy/proto"
)

func TestWALAppendAndRead(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	w.RegisterTarget("peerA")
	w.RegisterTarget("peerB")

	for i := 0; i < 5; i++ {
		_, err := w.Append(&pb.WalEntry{
			Op:           pb.OpType_OP_SET_STRING,
			Key:          "k",
			Value:        []byte("v"),
			TimestampMs:  int64(1000 + i),
			OriginReplica: "bj",
			Vclock:       &pb.VectorClock{Counters: map[string]uint64{"bj": uint64(i + 1)}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	got, err := w.GetUnackedFor("peerA", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 {
		t.Fatalf("want 5, got %d", len(got))
	}
	for i, e := range got {
		if e.SeqId != uint64(i+1) {
			t.Fatalf("seq[%d]=%d want %d", i, e.SeqId, i+1)
		}
	}

	// Ack peerA up to seq 3, peerB still at 0
	if err := w.AckTarget("peerA", 3); err != nil {
		t.Fatal(err)
	}
	got, _ = w.GetUnackedFor("peerA", 100)
	if len(got) != 2 || got[0].SeqId != 4 {
		t.Fatalf("after ack, peerA pending = %v", seqs(got))
	}
	got, _ = w.GetUnackedFor("peerB", 100)
	if len(got) != 5 {
		t.Fatalf("peerB unaffected, got %d", len(got))
	}
	if w.CommitWM() != 0 {
		t.Fatalf("commit wm = %d, want 0 (peerB still at 0)", w.CommitWM())
	}
	if err := w.AckTarget("peerB", 5); err != nil {
		t.Fatal(err)
	}
	if err := w.AckTarget("peerA", 5); err != nil {
		t.Fatal(err)
	}
	if w.CommitWM() != 5 {
		t.Fatalf("commit wm = %d, want 5", w.CommitWM())
	}

	w.Close()
}

func TestWALReopen(t *testing.T) {
	dir := t.TempDir()
	w, _ := Open(Options{Dir: dir})
	w.RegisterTarget("p")
	for i := 0; i < 3; i++ {
		w.Append(&pb.WalEntry{Op: pb.OpType_OP_SET_STRING, Key: "k", Value: []byte("v")})
	}
	w.Close()

	w2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if got := w2.NextSeq(); got != 4 {
		t.Fatalf("nextSeq=%d want 4", got)
	}
	es, _ := w2.GetUnackedFor("p", 100)
	if len(es) != 3 {
		t.Fatalf("after reopen got %d entries", len(es))
	}
}

func TestWALSegmentRollAndCompact(t *testing.T) {
	dir := t.TempDir()
	w, _ := Open(Options{Dir: dir, SegmentMaxSize: 256}) // tiny
	w.RegisterTarget("p")
	for i := 0; i < 50; i++ {
		w.Append(&pb.WalEntry{
			Op: pb.OpType_OP_SET_STRING, Key: "k",
			Value: []byte("padding-padding-padding-padding"),
		})
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "*.wal"))
	if len(matches) < 2 {
		t.Fatalf("expected multiple segments, got %d", len(matches))
	}
	w.AckTarget("p", 50)
	w.CompactBefore(40)
	matches, _ = filepath.Glob(filepath.Join(dir, "*.wal"))
	// at least the active segment should remain
	if len(matches) == 0 {
		t.Fatalf("compaction removed everything")
	}
	w.Close()
}

func seqs(es []*pb.WalEntry) []uint64 {
	out := make([]uint64, len(es))
	for i, e := range es {
		out[i] = e.SeqId
	}
	return out
}
