package invalidation

import (
	"fmt"
	"strconv"
	"sync"
)

// EpochTracker returns the cache epoch for a tenant. Changing the epoch
// invalidates all exact cache entries for that tenant.
type EpochTracker interface {
	Epoch(tenantID string) string
}

// MemoryEpoch is a concurrency-safe in-process epoch tracker.
type MemoryEpoch struct {
	mu   sync.RWMutex
	base string
	gens map[string]uint64
}

// NewMemoryEpoch builds an epoch tracker with the given base epoch value.
func NewMemoryEpoch(base string) *MemoryEpoch {
	if base == "" {
		base = "1"
	}
	return &MemoryEpoch{base: base, gens: make(map[string]uint64)}
}

// Epoch returns the current epoch string for tenantID.
func (e *MemoryEpoch) Epoch(tenantID string) string {
	if e == nil {
		return "1"
	}
	e.mu.RLock()
	gen := e.gens[tenantID]
	e.mu.RUnlock()
	return e.format(gen)
}

// Invalidate bumps the tenant epoch and returns the new value.
func (e *MemoryEpoch) Invalidate(tenantID string) string {
	if e == nil {
		return "1"
	}
	e.mu.Lock()
	e.gens[tenantID]++
	gen := e.gens[tenantID]
	e.mu.Unlock()
	return e.format(gen)
}

func (e *MemoryEpoch) format(gen uint64) string {
	if gen == 0 {
		return e.base
	}
	return e.base + "-" + strconv.FormatUint(gen, 10)
}

// Global returns a tracker that ignores tenant ID.
type Global struct {
	mu  sync.RWMutex
	val string
	gen uint64
}

// NewGlobal builds a single global epoch tracker.
func NewGlobal(base string) *Global {
	if base == "" {
		base = "1"
	}
	return &Global{val: base}
}

// Epoch returns the global epoch.
func (g *Global) Epoch(string) string {
	if g == nil {
		return "1"
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.val
}

// Invalidate bumps the global epoch.
func (g *Global) Invalidate(string) string {
	if g == nil {
		return "1"
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gen++
	g.val = fmt.Sprintf("%s-%d", baseOf(g.val), g.gen)
	return g.val
}

func baseOf(value string) string {
	for i := len(value) - 1; i >= 0; i-- {
		if value[i] == '-' {
			if _, err := strconv.ParseUint(value[i+1:], 10, 64); err == nil {
				return value[:i]
			}
		}
	}
	return value
}
