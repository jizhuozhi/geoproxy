// Package backend wraps the local Redis/Kvrocks connection.
//
// We use go-redis here because it handles connection pooling, retry on
// transient errors, and pipelining — none of which are core to GeoProxy
// itself. The proxy only depends on the standard Redis text protocol.
//
// The backend client is a redis.UniversalClient so the same code path can
// drive a single-node Redis/Kvrocks, a Redis Cluster, or a Sentinel-fronted
// failover deployment without changes to the proxy core. Mode selection is
// driven by Config (or auto-derived from the address list).
//
// NOTE on cross-slot semantics: GeoProxy is a sidecar that forwards client
// commands verbatim. When the backend is a Redis Cluster, multi-key
// commands that span slots (MGET / MSET / DEL k1 k2 ... across slots, EVAL
// touching multiple slots, MULTI/EXEC, ...) are the caller's responsibility
// — the proxy does not split or reroute them.
package backend

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Mode selects the backend topology. Empty / "auto" means: derive from the
// address list (1 addr → standalone, >1 addr → cluster, MasterName set →
// sentinel).
type Mode string

const (
	ModeAuto       Mode = ""
	ModeStandalone Mode = "standalone"
	ModeCluster    Mode = "cluster"
	ModeSentinel   Mode = "sentinel"
)

type Config struct {
	// Mode selects the topology. Optional; if empty we auto-detect from
	// Addrs / MasterName.
	Mode Mode

	// Addrs is the list of backend endpoints.
	//   standalone: exactly one addr.
	//   cluster:    one or more cluster seed nodes.
	//   sentinel:   one or more sentinel addrs (MasterName required).
	Addrs []string

	// Addr is the legacy single-endpoint field, kept for backward
	// compatibility. If Addrs is empty and Addr is set, we treat it as a
	// single-element Addrs list.
	Addr string

	// MasterName is required for sentinel mode (the logical master id
	// registered with Sentinel).
	MasterName string

	Password string
	DB       int // ignored in cluster mode (cluster only has db 0)
	PoolSize int

	// RouteByLatency / RouteRandomly are cluster-only knobs forwarded to
	// go-redis. Both default to false.
	RouteByLatency bool
	RouteRandomly  bool
}

type Backend struct {
	cli redis.UniversalClient
}

func New(c Config) *Backend {
	if c.PoolSize == 0 {
		c.PoolSize = 32
	}
	addrs := c.Addrs
	if len(addrs) == 0 && c.Addr != "" {
		addrs = []string{c.Addr}
	}

	// Resolve mode. UniversalOptions already auto-detects, but we keep an
	// explicit Mode so config can pin a specific topology and surface
	// misconfiguration early (e.g. mode=cluster but only one addr given).
	mode := c.Mode
	if mode == ModeAuto {
		switch {
		case c.MasterName != "":
			mode = ModeSentinel
		case len(addrs) > 1:
			mode = ModeCluster
		default:
			mode = ModeStandalone
		}
	}

	opts := &redis.UniversalOptions{
		Addrs:          addrs,
		MasterName:     c.MasterName,
		Password:       c.Password,
		DB:             c.DB,
		PoolSize:       c.PoolSize,
		RouteByLatency: c.RouteByLatency,
		RouteRandomly:  c.RouteRandomly,
	}

	var cli redis.UniversalClient
	switch mode {
	case ModeCluster:
		cli = redis.NewClusterClient(opts.Cluster())
	case ModeSentinel:
		cli = redis.NewFailoverClient(opts.Failover())
	default: // standalone
		cli = redis.NewClient(opts.Simple())
	}

	return &Backend{cli: cli}
}

func (b *Backend) Close() error { return b.cli.Close() }

// Ping returns nil if the backend is reachable.
func (b *Backend) Ping(ctx context.Context) error {
	return b.cli.Ping(ctx).Err()
}

// =====================================================================
// Direct write helpers (used by the CRDT handler after merge decisions).
//
// All writes here go to the LOCAL backend ONLY. They do not produce
// WAL entries; the caller is responsible for that.
// =====================================================================

func (b *Backend) Set(ctx context.Context, key string, value []byte) error {
	return b.cli.Set(ctx, key, value, 0).Err()
}

func (b *Backend) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, err := b.cli.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	return v, err == nil, err
}

func (b *Backend) Del(ctx context.Context, keys ...string) (int64, error) {
	return b.cli.Del(ctx, keys...).Result()
}

func (b *Backend) HSet(ctx context.Context, key, field string, value []byte) error {
	return b.cli.HSet(ctx, key, field, value).Err()
}

func (b *Backend) HGet(ctx context.Context, key, field string) ([]byte, bool, error) {
	v, err := b.cli.HGet(ctx, key, field).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	return v, err == nil, err
}

func (b *Backend) HDel(ctx context.Context, key string, fields ...string) (int64, error) {
	return b.cli.HDel(ctx, key, fields...).Result()
}

func (b *Backend) IncrBy(ctx context.Context, key string, delta int64) (int64, error) {
	return b.cli.IncrBy(ctx, key, delta).Result()
}

// PExpireAt sets an absolute expiration in ms-epoch. ms <= 0 -> PERSIST.
func (b *Backend) PExpireAt(ctx context.Context, key string, msEpoch int64) error {
	if msEpoch <= 0 {
		return b.cli.Persist(ctx, key).Err()
	}
	return b.cli.PExpireAt(ctx, key, time.UnixMilli(msEpoch)).Err()
}

// =====================================================================
// Generic passthrough — used for read commands and connection-mgmt
// commands that we don't model.
// =====================================================================

// Do invokes the backend with raw arguments and returns the underlying
// reply object. The caller is responsible for translating it back to
// RESP.
func (b *Backend) Do(ctx context.Context, args ...any) (any, error) {
	return b.cli.Do(ctx, args...).Result()
}

// HGetAll is broken out because go-redis returns map[string]string
// rather than the raw command flow.
func (b *Backend) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	return b.cli.HGetAll(ctx, key).Result()
}

// =====================================================================
// Helpers for parsing response types
// =====================================================================

// AsInt64 coerces a Do() reply into int64 (used for INCR/INCRBY etc.)
func AsInt64(v any) (int64, bool) {
	switch t := v.(type) {
	case int64:
		return t, true
	case int:
		return int64(t), true
	case string:
		n, err := strconv.ParseInt(t, 10, 64)
		return n, err == nil
	}
	return 0, false
}
