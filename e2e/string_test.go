package e2e

import (
	"context"
	"testing"
	"time"
)

// TestStringLWW_TwoRegion: writes on each side converge; later
// timestamp wins on concurrent writes to the same key.
func TestStringLWW_TwoRegion(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	withCtx(t, func(ctx context.Context) {
		// Different keys: both writes should land on both regions.
		if err := a.Set(ctx, "k1", "from-A", 0).Err(); err != nil {
			t.Fatal(err)
		}
		if err := b.Set(ctx, "k2", "from-B", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})

	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		v1 := n.Backend.DB(0)
		got1, err1 := v1.Get("k1")
		if err1 != nil || got1 != "from-A" {
			return false
		}
		got2, err2 := v1.Get("k2")
		return err2 == nil && got2 == "from-B"
	})
}

// TestStringLWW_ConcurrentSameKey: concurrent SET on the same key from
// both regions should converge to the same value across both backends.
// We don't assert WHICH value wins (depends on wall-clock); only that
// they agree.
func TestStringLWW_ConcurrentSameKey(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	parallel(
		func() { _ = a.Set(context.Background(), "shared", "A-wrote", 0).Err() },
		func() { _ = b.Set(context.Background(), "shared", "B-wrote", 0).Err() },
	)

	// Wait for the BACKENDS to converge to the same value (not just any
	// value).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		v0, _ := c.Nodes[0].Backend.DB(0).Get("shared")
		v1, _ := c.Nodes[1].Backend.DB(0).Get("shared")
		if v0 != "" && v0 == v1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	v0, _ := c.Nodes[0].Backend.DB(0).Get("shared")
	v1, _ := c.Nodes[1].Backend.DB(0).Get("shared")
	t.Fatalf("did not converge: A=%q B=%q (meta_A=%+v meta_B=%+v)",
		v0, v1,
		c.Nodes[0].VStore.Get("shared", "", 1),
		c.Nodes[1].VStore.Get("shared", "", 1))
}

// TestStringLWW_DeleteAfterSet: a later DEL should remove the key on
// both sides.
func TestStringLWW_DeleteAfterSet(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)

	withCtx(t, func(ctx context.Context) {
		if err := a.Set(ctx, "k", "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})
	c.WaitConverged(t, 2*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get("k")
		return v == "v"
	})
	withCtx(t, func(ctx context.Context) {
		if err := a.Del(ctx, "k").Err(); err != nil {
			t.Fatal(err)
		}
	})
	c.WaitConverged(t, 2*time.Second, func(n *Node) bool {
		_, err := n.Backend.DB(0).Get("k")
		return err != nil // miniredis returns error on missing key
	})
}
