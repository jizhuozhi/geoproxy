package backend

import (
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestNew_ModeWiring verifies that backend.New constructs the correct
// underlying go-redis client type for each (explicit / auto-detected) mode.
//
// We only inspect the runtime type of b.cli — no network is touched. This
// guards against regressions where a config knob (Mode / Addrs / MasterName)
// silently routes to the wrong client implementation.
func TestNew_ModeWiring(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		// want is matched by type-assertion. We can't reliably tell
		// FailoverClient apart from a plain *redis.Client at runtime
		// (NewFailoverClient returns *redis.Client), so for sentinel
		// we just assert "not a ClusterClient".
		wantCluster bool // true → expect *redis.ClusterClient
	}{
		{
			name:        "explicit standalone single addr",
			cfg:         Config{Mode: ModeStandalone, Addrs: []string{"127.0.0.1:6379"}},
			wantCluster: false,
		},
		{
			name:        "explicit cluster multi addr",
			cfg:         Config{Mode: ModeCluster, Addrs: []string{"127.0.0.1:7001", "127.0.0.1:7002"}},
			wantCluster: true,
		},
		{
			name:        "explicit sentinel",
			cfg:         Config{Mode: ModeSentinel, Addrs: []string{"127.0.0.1:26379"}, MasterName: "mymaster"},
			wantCluster: false,
		},
		{
			name:        "auto: single addr → standalone",
			cfg:         Config{Addrs: []string{"127.0.0.1:6379"}},
			wantCluster: false,
		},
		{
			name:        "auto: multi addr → cluster",
			cfg:         Config{Addrs: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}},
			wantCluster: true,
		},
		{
			name:        "auto: master_name set → sentinel",
			cfg:         Config{Addrs: []string{"127.0.0.1:26379"}, MasterName: "mymaster"},
			wantCluster: false,
		},
		{
			name:        "legacy Addr field still works (back-compat)",
			cfg:         Config{Addr: "127.0.0.1:6379"},
			wantCluster: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := New(tc.cfg)
			defer b.Close()

			_, isCluster := b.cli.(*redis.ClusterClient)
			if isCluster != tc.wantCluster {
				t.Fatalf("client type mismatch: got cluster=%v, want cluster=%v (actual=%T)",
					isCluster, tc.wantCluster, b.cli)
			}

			// Sanity: the client is non-nil and implements
			// UniversalClient (compile-time check via assignment).
			var _ redis.UniversalClient = b.cli
		})
	}
}

// TestNew_LegacyAddrPromotion ensures the deprecated Addr field is promoted
// into Addrs when Addrs is empty — the configs in config/*.yaml and the
// existing e2e harness rely on this.
func TestNew_LegacyAddrPromotion(t *testing.T) {
	b := New(Config{Addr: "127.0.0.1:6379"})
	defer b.Close()

	cli, ok := b.cli.(*redis.Client)
	if !ok {
		t.Fatalf("expected *redis.Client for single-addr legacy config, got %T", b.cli)
	}
	if got := cli.Options().Addr; got != "127.0.0.1:6379" {
		t.Fatalf("addr not propagated: got %q", got)
	}
}

// TestNew_PoolSizeDefault ensures the documented default (32) is applied
// when caller leaves PoolSize zero.
func TestNew_PoolSizeDefault(t *testing.T) {
	b := New(Config{Addr: "127.0.0.1:6379"})
	defer b.Close()

	cli, ok := b.cli.(*redis.Client)
	if !ok {
		t.Fatalf("expected *redis.Client, got %T", b.cli)
	}
	if got := cli.Options().PoolSize; got != 32 {
		t.Fatalf("default pool size = %d, want 32", got)
	}
}
