package e2e

import (
	"context"
	"testing"
	"time"
)

// TestExpireLWW: writing a key on A then setting a TTL on B should
// converge: both regions see the TTL applied to the same value.
//
// We don't sleep through the actual expiry (miniredis fast-forwards
// time on demand if needed; here we just verify TTL > 0 propagates).
func TestExpireLWW_TTLPropagates(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	withCtx(t, func(ctx context.Context) {
		if err := a.Set(ctx, "k", "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})

	// Wait until B sees k=v.
	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get("k")
		return v == "v"
	})

	// Now set TTL on B.
	withCtx(t, func(ctx context.Context) {
		if _, err := b.Expire(ctx, "k", 60*time.Second).Result(); err != nil {
			t.Fatal(err)
		}
	})

	// Both backends should observe a positive TTL on k.
	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		ttl := n.Backend.DB(0).TTL("k")
		return ttl > 0
	})
}

// TestExpireLWW_PersistOverridesTTL: PERSIST on the higher-vclock side
// must win over an earlier EXPIRE on the lower-vclock side.
func TestExpireLWW_PersistOverridesTTL(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	withCtx(t, func(ctx context.Context) {
		if err := a.Set(ctx, "k", "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})
	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get("k")
		return v == "v"
	})

	withCtx(t, func(ctx context.Context) {
		_, _ = a.Expire(ctx, "k", 60*time.Second).Result()
	})
	// Let TTL propagate.
	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		return n.Backend.DB(0).TTL("k") > 0
	})

	// Persist on B: causally after the EXPIRE since B already saw it.
	withCtx(t, func(ctx context.Context) {
		_, _ = b.Persist(ctx, "k").Result()
	})

	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		// TTL == 0 in miniredis means "no TTL set".
		return n.Backend.DB(0).TTL("k") == 0
	})
}
