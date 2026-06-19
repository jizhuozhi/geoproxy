// Package proxy implements the command router and dispatch chain.
//
// Routing model (architectural red-line, see GeoProxy_Design.md §6):
//
//	strict whitelist + default deny
//	  RouteCRDT        — full sync pipeline (fan-out + WAL + replicate)
//	  RoutePassthrough — forward to local backend, do not replicate
//	  RouteDeny        — return -ERR (also covers any unknown command)
//
// There is NO "local-only" route. A whitelist miss MUST surface as an
// error to the client; we will never silently swallow a write that
// won't propagate.
package proxy

import "strings"

type Route int

const (
	RouteDeny Route = iota
	RoutePassthrough
	RouteCRDT
)

// Router holds the three command tables. It is concurrency-safe for
// reads; mutations should happen at startup.
type Router struct {
	crdt        map[string]struct{}
	passthrough map[string]struct{}
	deny        map[string]struct{}
}

// NewRouter returns the default v2 router.
func NewRouter() *Router {
	r := &Router{
		crdt:        map[string]struct{}{},
		passthrough: map[string]struct{}{},
		deny:        map[string]struct{}{},
	}
	for _, c := range defaultCRDTCommands {
		r.crdt[c] = struct{}{}
	}
	for _, c := range defaultPassthroughCommands {
		r.passthrough[c] = struct{}{}
	}
	for _, c := range defaultDenyCommands {
		r.deny[c] = struct{}{}
	}
	return r
}

// Decide returns the route for a normalised (upper-case) command name.
func (r *Router) Decide(name string) Route {
	name = strings.ToUpper(name)
	if _, ok := r.deny[name]; ok {
		return RouteDeny
	}
	if _, ok := r.crdt[name]; ok {
		return RouteCRDT
	}
	if _, ok := r.passthrough[name]; ok {
		return RoutePassthrough
	}
	return RouteDeny
}

// AddCRDT / AddPassthrough / AddDeny extend whitelists at startup. Use
// only if your backend exposes module commands and you understand the
// CRDT correctness implications (see Design §6.6).
func (r *Router) AddCRDT(name string)        { r.crdt[strings.ToUpper(name)] = struct{}{} }
func (r *Router) AddPassthrough(name string) { r.passthrough[strings.ToUpper(name)] = struct{}{} }
func (r *Router) AddDeny(name string)        { r.deny[strings.ToUpper(name)] = struct{}{} }

// Default whitelists.
//
// CRDT commands cover String LWW, Counter PN, Hash per-field LWW, and
// the new Expire LWW (v2). Multi-write commands (MSET, HMSET, GETSET,
// SETEX, PSETEX, INCRBYFLOAT, HINCRBY, HSETNX, ...) are decomposed at
// the handler level into the canonical OpType set declared in
// proto/geoproxy.proto.
var defaultCRDTCommands = []string{
	// String LWW
	"SET", "SETNX", "SETEX", "PSETEX", "GETSET", "GETDEL", "MSET", "APPEND",
	// Delete
	"DEL", "UNLINK",
	// Counter PN
	"INCR", "INCRBY", "DECR", "DECRBY", "INCRBYFLOAT",
	// Hash LWW
	"HSET", "HMSET", "HSETNX", "HDEL", "HINCRBY", "HINCRBYFLOAT",
	// Expire LWW (v2)
	"EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST",
}

// Passthrough is reads + connection management. GETBIT is the only
// Bitmap operation we allow (read-only; write side is denied).
var defaultPassthroughCommands = []string{
	// connection mgmt
	"PING", "ECHO", "AUTH", "HELLO", "SELECT", "QUIT", "RESET", "CLIENT",
	// cluster (typically intercepted by clusterEmu, but pass through if not)
	"CLUSTER",
	// String reads
	"GET", "MGET", "GETRANGE", "STRLEN", "GETBIT",
	// Hash reads
	"HGET", "HGETALL", "HMGET", "HKEYS", "HVALS", "HLEN", "HEXISTS", "HRANDFIELD",
	// Key meta
	"EXISTS", "TYPE", "TTL", "PTTL", "EXPIRETIME", "PEXPIRETIME", "OBJECT", "RANDOMKEY",
	// Service
	"INFO", "DBSIZE", "TIME", "COMMAND", "LATENCY", "MEMORY", "WAIT",
}

// Deny list overrides everything else (defence in depth).
var defaultDenyCommands = []string{
	"FLUSHALL", "FLUSHDB", "DEBUG", "CONFIG", "REPLICAOF", "SLAVEOF", "SHUTDOWN",
	"SCRIPT", "EVAL", "EVALSHA", "FUNCTION",
	"KEYS", "SCAN",
	"MIGRATE", "SWAPDB", "FAILOVER", "MONITOR",
}
