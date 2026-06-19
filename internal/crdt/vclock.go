// Package crdt contains the convergent data types used by GeoProxy:
// VClock (logical time) plus per-key (LWW-Register, OR-Map per-field
// LWW) and per-counter (PN-Counter) state machines.
//
// The proxy keeps CRDT metadata in its own VClockStore; the backing
// Redis/Kvrocks always stores plain user values. This separation is
// what lets us layer global multi-master semantics onto an unmodified
// backend.
package crdt

import (
	pb "github.com/geoproxy/geoproxy/proto"
)

// VClock is a thin wrapper over map[string]uint64 with the standard
// CRDT operations (Inc, Compare, Merge) plus protobuf round-tripping.
type VClock map[string]uint64

// Order describes the relationship between two vclocks.
type Order int

const (
	OrderEqual      Order = iota // a == b component-wise
	OrderBefore                  // a < b (b dominates)
	OrderAfter                   // a > b (a dominates)
	OrderConcurrent              // a || b
)

// New returns an empty VClock.
func New() VClock { return VClock{} }

// FromProto converts a *pb.VectorClock to VClock; nil safe.
func FromProto(p *pb.VectorClock) VClock {
	if p == nil {
		return VClock{}
	}
	out := make(VClock, len(p.Counters))
	for k, v := range p.Counters {
		out[k] = v
	}
	return out
}

// ToProto serialises a VClock for the wire/WAL.
func (v VClock) ToProto() *pb.VectorClock {
	if v == nil {
		return &pb.VectorClock{}
	}
	c := make(map[string]uint64, len(v))
	for k, vv := range v {
		c[k] = vv
	}
	return &pb.VectorClock{Counters: c}
}

// Clone returns a deep copy.
func (v VClock) Clone() VClock {
	out := make(VClock, len(v))
	for k, vv := range v {
		out[k] = vv
	}
	return out
}

// Inc bumps the counter for replica r and returns v (chain-friendly).
func (v VClock) Inc(r string) VClock {
	v[r] = v[r] + 1
	return v
}

// Get returns the counter value for replica r (0 if absent).
func (v VClock) Get(r string) uint64 { return v[r] }

// Merge takes the per-replica max with other (in place on v).
func (v VClock) Merge(other VClock) VClock {
	for r, c := range other {
		if c > v[r] {
			v[r] = c
		}
	}
	return v
}

// Compare returns the partial order between a and b.
func Compare(a, b VClock) Order {
	aLessSomewhere := false
	aMoreSomewhere := false
	seen := make(map[string]struct{}, len(a)+len(b))
	for r, av := range a {
		seen[r] = struct{}{}
		bv := b[r]
		if av < bv {
			aLessSomewhere = true
		} else if av > bv {
			aMoreSomewhere = true
		}
	}
	for r, bv := range b {
		if _, ok := seen[r]; ok {
			continue
		}
		av := a[r]
		if av < bv {
			aLessSomewhere = true
		} else if av > bv {
			aMoreSomewhere = true
		}
	}
	switch {
	case !aLessSomewhere && !aMoreSomewhere:
		return OrderEqual
	case aLessSomewhere && !aMoreSomewhere:
		return OrderBefore
	case !aLessSomewhere && aMoreSomewhere:
		return OrderAfter
	default:
		return OrderConcurrent
	}
}

// LWWWinner decides between two writes that the caller has already
// determined to be concurrent (OrderConcurrent or OrderEqual). The
// winner is the one with the larger timestamp; ties broken by larger
// origin replica id (lexicographic). Returns true iff the remote write
// should overwrite the local one.
func LWWWinner(localTS int64, localOrigin string, remoteTS int64, remoteOrigin string) bool {
	if remoteTS > localTS {
		return true
	}
	if remoteTS < localTS {
		return false
	}
	return remoteOrigin > localOrigin
}
