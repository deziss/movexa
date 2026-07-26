package connector

import (
	"fmt"
	"sort"
	"sync"
)

// The global registry is populated at init() time by each connector package,
// imported for side effects by internal/connreg/all.go — see
// docs/adr/0001-registry-not-so.md for why this is compile-time rather than
// a dynamic plugin loader.
var (
	registryMu sync.RWMutex
	registry   = map[Scheme]Connector{}
)

// Register adds c to the global registry under c.Scheme(). Intended to be
// called from a connector package's init(); panics on a duplicate scheme
// since that can only happen from a programming error (two packages
// registering the same scheme), never from user input.
func Register(c Connector) {
	registryMu.Lock()
	defer registryMu.Unlock()
	s := c.Scheme()
	if _, exists := registry[s]; exists {
		panic(fmt.Sprintf("connector: scheme %q registered twice", s))
	}
	registry[s] = c
}

// Lookup returns the connector registered for scheme, or (nil, false).
func Lookup(scheme Scheme) (Connector, bool) {
	registryMu.RLock()
	defer registryMu.RUnlock()
	c, ok := registry[scheme]
	return c, ok
}

// OpenURI parses raw, looks up its scheme's connector, and attaches secret.
// It returns the resolved Endpoint and Connector rather than an open Session
// because opening requires a context.Context and callers vary in how they
// want to bound that call (timeout, cancellation) — call connector.Open(ctx,
// ep) on the returned pair to get a live Session.
func OpenURI(raw string, secret SecretRef) (Endpoint, Connector, error) {
	ep, err := ParseURI(raw)
	if err != nil {
		return Endpoint{}, nil, err
	}
	ep = ep.WithSecret(secret)
	c, ok := Lookup(ep.Scheme)
	if !ok {
		return Endpoint{}, nil, fmt.Errorf("connector: no connector registered for scheme %q", ep.Scheme)
	}
	return ep, c, nil
}

// Schemes returns every registered scheme, sorted, for `movexa connectors`.
func Schemes() []Scheme {
	registryMu.RLock()
	defer registryMu.RUnlock()
	out := make([]Scheme, 0, len(registry))
	for s := range registry {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// All returns every registered connector, sorted by scheme.
func All() []Connector {
	registryMu.RLock()
	defer registryMu.RUnlock()
	schemes := make([]string, 0, len(registry))
	for s := range registry {
		schemes = append(schemes, s)
	}
	sort.Strings(schemes)
	out := make([]Connector, 0, len(schemes))
	for _, s := range schemes {
		out = append(out, registry[s])
	}
	return out
}
