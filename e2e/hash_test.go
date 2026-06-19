package e2e

import (
	"context"
	"testing"
	"time"
)

// TestHashIndependentFields: writes to different fields in the same
// hash from different regions should both survive (per-field LWW, no
// last-writer-wins on the whole-hash level).
func TestHashIndependentFields(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	withCtx(t, func(ctx context.Context) {
		if err := a.HSet(ctx, "order:1", "status", "paid").Err(); err != nil {
			t.Fatal(err)
		}
		if err := b.HSet(ctx, "order:1", "logistics", "shipped").Err(); err != nil {
			t.Fatal(err)
		}
	})

	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		db := n.Backend.DB(0)
		return db.HGet("order:1", "status") == "paid" &&
			db.HGet("order:1", "logistics") == "shipped"
	})
}

// TestHashFieldDeleteIsIndependent: HDEL of one field doesn't blow
// away the other.
func TestHashFieldDeleteIsIndependent(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)

	withCtx(t, func(ctx context.Context) {
		if err := a.HSet(ctx, "h", "f1", "v1", "f2", "v2").Err(); err != nil {
			t.Fatal(err)
		}
	})
	c.WaitConverged(t, 2*time.Second, func(n *Node) bool {
		db := n.Backend.DB(0)
		return db.HGet("h", "f1") == "v1" && db.HGet("h", "f2") == "v2"
	})
	withCtx(t, func(ctx context.Context) {
		if err := a.HDel(context.Background(), "h", "f1").Err(); err != nil {
			t.Fatal(err)
		}
	})
	c.WaitConverged(t, 2*time.Second, func(n *Node) bool {
		db := n.Backend.DB(0)
		return db.HGet("h", "f1") == "" && db.HGet("h", "f2") == "v2"
	})
}
