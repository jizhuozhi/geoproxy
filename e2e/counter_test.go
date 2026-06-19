package e2e

import (
	"context"
	"strconv"
	"testing"
	"time"
)

// TestCounterPNAdditive: each region issues N INCRs concurrently.
// Final value at every backend MUST equal totalIncrements*delta.
func TestCounterPNAdditive(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	const N = 20
	parallel(
		func() {
			for i := 0; i < N; i++ {
				_ = a.Incr(context.Background(), "ctr").Err()
			}
		},
		func() {
			for i := 0; i < N; i++ {
				_ = b.Incr(context.Background(), "ctr").Err()
			}
		},
	)

	want := strconv.FormatInt(int64(2*N), 10)
	c.WaitConverged(t, 10*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get("ctr")
		return v == want
	})
}

// TestCounterIncrByMixed: INCR/DECR/INCRBY/DECRBY all stream and merge.
func TestCounterIncrByMixed(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)
	b := c.Client(1)

	withCtx(t, func(ctx context.Context) {
		_ = a.IncrBy(ctx, "ctr", 10).Err()
		_ = a.Decr(ctx, "ctr").Err()
		_ = b.IncrBy(ctx, "ctr", 5).Err()
		_ = b.DecrBy(ctx, "ctr", 2).Err()
	})

	// expected: +10 -1 +5 -2 = 12
	c.WaitConverged(t, 3*time.Second, func(n *Node) bool {
		v, _ := n.Backend.DB(0).Get("ctr")
		return v == "12"
	})
}
