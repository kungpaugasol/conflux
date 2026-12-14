// Package metrics defines the gateway's in-process metrics counter interface
// and cache metadata aggregation used by the Phase 6 admin endpoints.
package metrics

import (
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Labels are key/value metric dimensions. Values must never contain prompt text.
type Labels map[string]string

// Counter is the minimal metrics sink interface used by governance components.
type Counter interface {
	Add(name string, labels Labels, delta int64)
}

// Registry is a Counter that can also expose a stable snapshot for reporting.
type Registry interface {
	Counter
	Snapshot() map[string]int64
}

// MemoryRegistry is a concurrency-safe in-process Counter.
type MemoryRegistry struct {
	mu     sync.RWMutex
	values map[string]int64
}

// NewMemoryRegistry builds an empty in-process metrics registry.
func NewMemoryRegistry() *MemoryRegistry {
	return &MemoryRegistry{values: make(map[string]int64)}
}

// Add increments the counter identified by name and labels.
func (m *MemoryRegistry) Add(name string, labels Labels, delta int64) {
	if m == nil || name == "" {
		return
	}
	key := canonicalKey(name, labels)
	m.mu.Lock()
	m.values[key] += delta
	m.mu.Unlock()
}

// Value returns the current counter value for name and labels.
func (m *MemoryRegistry) Value(name string, labels Labels) int64 {
	if m == nil {
		return 0
	}
	key := canonicalKey(name, labels)
	m.mu.RLock()
	value := m.values[key]
	m.mu.RUnlock()
	return value
}

// Snapshot returns a copy of all counters.
func (m *MemoryRegistry) Snapshot() map[string]int64 {
	if m == nil {
		return map[string]int64{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]int64, len(m.values))
	for key, value := range m.values {
		out[key] = value
	}
	return out
}

func canonicalKey(name string, labels Labels) string {
	if len(labels) == 0 {
		return name
	}
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	for _, key := range keys {
		b.WriteByte('\x00')
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(strconv.Quote(labels[key]))
	}
	return b.String()
}
