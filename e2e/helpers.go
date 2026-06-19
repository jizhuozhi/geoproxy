package e2e

import (
	syncpkg "github.com/geoproxy/geoproxy/internal/sync"
	"go.uber.org/zap"
	"testing"
)

// newLinkRebuild constructs a fresh PeerLink from cluster node[from] to
// cluster node[to]. Used by partition tests to "heal" a previously-
// stopped link.
func newLinkRebuild(tb testing.TB, c *Cluster, from, to int) *syncpkg.PeerLink {
	tb.Helper()
	src := c.Nodes[from]
	dst := c.Nodes[to]
	return syncpkg.NewPeerLink(syncpkg.PeerLinkConfig{
		LocalReplica: src.Name, LocalRegion: src.Name,
		RemoteAddr: dst.SyncSrv.Addr(),
		Logger:     zap.NewNop(), Dispatcher: src.Dispatcher, WAL: src.WAL,
	})
}
