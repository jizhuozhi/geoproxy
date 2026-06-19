package crdt

import (
	"path/filepath"
	"testing"
)

func TestVClockCompare(t *testing.T) {
	type tc struct {
		name string
		a, b VClock
		want Order
	}
	cases := []tc{
		{"equal", VClock{"a": 1, "b": 2}, VClock{"a": 1, "b": 2}, OrderEqual},
		{"a before b", VClock{"a": 1, "b": 1}, VClock{"a": 1, "b": 2}, OrderBefore},
		{"a after b", VClock{"a": 2, "b": 2}, VClock{"a": 1, "b": 2}, OrderAfter},
		{"concurrent", VClock{"a": 2, "b": 1}, VClock{"a": 1, "b": 2}, OrderConcurrent},
		{"new replica in b", VClock{"a": 1}, VClock{"a": 1, "b": 1}, OrderBefore},
		{"new replica in a", VClock{"a": 1, "c": 1}, VClock{"a": 1}, OrderAfter},
		{"empty equal", VClock{}, VClock{}, OrderEqual},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Compare(c.a, c.b); got != c.want {
				t.Fatalf("Compare(%v,%v) = %v want %v", c.a, c.b, got, c.want)
			}
		})
	}
}

func TestVClockMergeAndInc(t *testing.T) {
	a := New().Inc("bj").Inc("bj").Inc("bj") // bj=3
	b := New().Inc("sg").Inc("sg")           // sg=2
	a.Merge(b)
	if a["bj"] != 3 || a["sg"] != 2 {
		t.Fatalf("merge result = %v", a)
	}
}

func TestLWWWinner(t *testing.T) {
	// Larger ts wins.
	if !LWWWinner(100, "bj", 200, "sg") {
		t.Fatal("remote ts > local ts should win")
	}
	if LWWWinner(200, "bj", 100, "sg") {
		t.Fatal("local ts > remote ts should keep local")
	}
	// Tie broken by lexicographically larger origin.
	if !LWWWinner(100, "bj", 100, "sg") {
		t.Fatal("tie should go to lex larger")
	}
	if LWWWinner(100, "sg", 100, "bj") {
		t.Fatal("tie should keep local when local origin is bigger")
	}
}

func TestVClockStorePersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "meta.json")

	s, err := OpenVClockStore(path)
	if err != nil {
		t.Fatal(err)
	}
	s.Put("k", "", MetaKindString, &Meta{
		Kind: MetaKindString, VClock: VClock{"bj": 5}, TS: 1000, Origin: "bj",
	})
	s.Put("h", "f1", MetaKindField, &Meta{
		Kind: MetaKindField, VClock: VClock{"bj": 6}, TS: 2000, Origin: "bj",
	})
	s.Put("c", "", MetaKindCounter, &Meta{
		Kind: MetaKindCounter, Observed: map[string]uint64{"bj": 7, "sg": 3},
	})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := OpenVClockStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	m := s2.Get("k", "", MetaKindString)
	if m == nil || m.VClock["bj"] != 5 || m.TS != 1000 {
		t.Fatalf("string meta lost after reopen: %+v", m)
	}
	m = s2.Get("h", "f1", MetaKindField)
	if m == nil || m.VClock["bj"] != 6 {
		t.Fatalf("field meta lost: %+v", m)
	}
	m = s2.Get("c", "", MetaKindCounter)
	if m == nil || m.Observed["bj"] != 7 || m.Observed["sg"] != 3 {
		t.Fatalf("counter meta lost: %+v", m)
	}
}

func TestJSONKeyRoundTrip(t *testing.T) {
	cases := []metaKey{
		{Key: "user:1", Field: "", Kind: MetaKindString},
		{Key: "h", Field: "f1", Kind: MetaKindField},
		{Key: "x|y|z", Field: "", Kind: MetaKindCounter},
		{Key: "", Field: "f", Kind: MetaKindField},
	}
	for _, c := range cases {
		got, ok := parseJSONKey(jsonKey(c.Kind, c.Key, c.Field))
		if !ok || got != c {
			t.Fatalf("roundtrip fail: in=%+v out=%+v ok=%v", c, got, ok)
		}
	}
}
