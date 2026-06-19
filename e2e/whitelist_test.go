package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestWhitelistDenied: every command outside the strict whitelist must
// return an -ERR reply (and NOT silently succeed).
func TestWhitelistDenied(t *testing.T) {
	c := NewCluster(t, 1)
	cli := c.Client(0)

	denyCases := []struct {
		name string
		do   func(context.Context) error
	}{
		{"LPUSH", func(ctx context.Context) error { return cli.LPush(ctx, "l", "x").Err() }},
		{"SADD", func(ctx context.Context) error { return cli.SAdd(ctx, "s", "x").Err() }},
		{"ZADD", func(ctx context.Context) error { return cli.ZAdd(ctx, "z", redis.Z{Score: 1, Member: "x"}).Err() }},
		{"XADD", func(ctx context.Context) error {
			return cli.Do(ctx, "XADD", "stream", "*", "f", "v").Err()
		}},
		{"PUBLISH", func(ctx context.Context) error { return cli.Publish(ctx, "ch", "x").Err() }},
		{"FLUSHALL", func(ctx context.Context) error { return cli.FlushAll(ctx).Err() }},
		{"EVAL", func(ctx context.Context) error { return cli.Do(ctx, "EVAL", "return 1", "0").Err() }},
		{"KEYS", func(ctx context.Context) error { return cli.Keys(ctx, "*").Err() }},
		{"BITCOUNT", func(ctx context.Context) error { return cli.Do(ctx, "BITCOUNT", "k").Err() }},
	}

	for _, tc := range denyCases {
		t.Run(tc.name, func(t *testing.T) {
			withCtx(t, func(ctx context.Context) {
				err := tc.do(ctx)
				if err == nil {
					t.Fatalf("%s: expected error, got nil", tc.name)
				}
				if !strings.Contains(err.Error(), "not supported by GeoProxy") {
					t.Fatalf("%s: unexpected error: %v", tc.name, err)
				}
			})
		})
	}
}

// TestPassthroughReads: reads forward to backend and yield correct
// values.
func TestPassthroughReads(t *testing.T) {
	c := NewCluster(t, 1)
	cli := c.Client(0)
	withCtx(t, func(ctx context.Context) {
		if err := cli.Set(ctx, "x", "y", 0).Err(); err != nil {
			t.Fatal(err)
		}
		got, err := cli.Get(ctx, "x").Result()
		if err != nil || got != "y" {
			t.Fatalf("get: %q err=%v", got, err)
		}
		if err := cli.Ping(ctx).Err(); err != nil {
			t.Fatalf("ping: %v", err)
		}
		if _, err := cli.Exists(ctx, "x").Result(); err != nil {
			t.Fatalf("exists: %v", err)
		}
	})
}

// helper removed: redis.Z used directly above.

func TestNoiseTimeout(t *testing.T) {
	// Defensive: ensure the harness itself doesn't deadlock on a fully
	// idle cluster. Boots, sleeps, exits.
	c := NewCluster(t, 2)
	time.Sleep(100 * time.Millisecond)
	_ = c
}
