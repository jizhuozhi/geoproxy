package proxy

import "testing"

func TestRouterDefaults(t *testing.T) {
	r := NewRouter()
	cases := []struct {
		cmd  string
		want Route
	}{
		{"SET", RouteCRDT},
		{"set", RouteCRDT},
		{"INCR", RouteCRDT},
		{"HSET", RouteCRDT},
		{"EXPIRE", RouteCRDT},
		{"GET", RoutePassthrough},
		{"PING", RoutePassthrough},
		{"GETBIT", RoutePassthrough},
		{"LPUSH", RouteDeny},   // List
		{"SADD", RouteDeny},    // Set
		{"ZADD", RouteDeny},    // ZSet
		{"XADD", RouteDeny},    // Stream
		{"PUBLISH", RouteDeny}, // PubSub
		{"MULTI", RouteDeny},
		{"EVAL", RouteDeny},
		{"FLUSHALL", RouteDeny},
		{"KEYS", RouteDeny},
		{"FOO", RouteDeny}, // unknown -> deny
	}
	for _, c := range cases {
		if got := r.Decide(c.cmd); got != c.want {
			t.Errorf("Decide(%q) = %v want %v", c.cmd, got, c.want)
		}
	}
}

func TestDenyOverridesWhitelist(t *testing.T) {
	r := NewRouter()
	r.AddCRDT("FLUSHALL") // user mistakenly whitelists
	if r.Decide("FLUSHALL") != RouteDeny {
		t.Fatal("deny should override CRDT whitelist")
	}
}
