package e2e

import (
	"context"
	"testing"
	"time"
)

// TestPartitionAndReconnect: stop a peer link, write while it's gone,
// then resume — the previously-disconnected peer should catch up to the
// final state.
func TestPartitionAndReconnect(t *testing.T) {
	c := NewCluster(t, 2)
	a := c.Client(0)

	// Simulate a partition by stopping ALL peer links between A and B.
	// (Bidirectional mesh has 2 stream directions; we must close both.)
	for _, link := range c.Nodes[0].PeerLinks {
		link.Stop()
	}
	c.Nodes[0].PeerLinks = nil
	for _, link := range c.Nodes[1].PeerLinks {
		link.Stop()
	}
	c.Nodes[1].PeerLinks = nil
	// Allow any in-flight RPCs from the server side to drain.
	time.Sleep(100 * time.Millisecond)

	withCtx(t, func(ctx context.Context) {
		for i := 0; i < 5; i++ {
			if err := a.Set(ctx, "p"+itoa(i), "v"+itoa(i), 0).Err(); err != nil {
				t.Fatal(err)
			}
		}
	})
	// B should NOT have these yet.
	time.Sleep(300 * time.Millisecond)
	if v, err := c.Nodes[1].Backend.DB(0).Get("p0"); err == nil && v == "v0" {
		t.Fatalf("B should not see writes during partition (got %q)", v)
	}

	// "Heal" by re-creating both peer links.
	la := newLinkRebuild(t, c, 0, 1)
	lb := newLinkRebuild(t, c, 1, 0)
	la.Start()
	lb.Start()
	t.Cleanup(la.Stop)
	t.Cleanup(lb.Stop)

	c.WaitConverged(t, 5*time.Second, func(n *Node) bool {
		for i := 0; i < 5; i++ {
			v, err := n.Backend.DB(0).Get("p" + itoa(i))
			if err != nil || v != "v"+itoa(i) {
				return false
			}
		}
		return true
	})
}

// itoa keeps tests dependency-free.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}
