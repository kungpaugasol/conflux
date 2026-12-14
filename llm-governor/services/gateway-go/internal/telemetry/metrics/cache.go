package metrics

import "sync"

// CacheStats is the per-tenant cache metadata returned by the admin stats
// endpoint. SavedCostEstimate is expressed in integer micro-USD.
type CacheStats struct {
	Tenant            string           `json:"tenant"`
	Hits              int64            `json:"hits"`
	HitsExact         int64            `json:"hits_exact"`
	HitsSemantic      int64            `json:"hits_semantic"`
	Misses            int64            `json:"misses"`
	MissesExact       int64            `json:"misses_exact"`
	MissesSemantic    int64            `json:"misses_semantic"`
	Bypass            int64            `json:"bypass"`
	SkipReasons       map[string]int64 `json:"skip_reasons"`
	SavedCostEstimate int64            `json:"saved_cost_estimate"`
}

type tenantCacheCounters struct {
	hits           int64
	hitsExact      int64
	hitsSemantic   int64
	misses         int64
	missesExact    int64
	missesSemantic int64
	bypass         int64
	skip           map[string]int64
	savedCost      int64
}

// CacheMetrics records cache counters through a Counter and maintains the
// per-tenant totals needed by the stats endpoint.
type CacheMetrics struct {
	counter Counter
	mu      sync.RWMutex
	tenants map[string]*tenantCacheCounters
}

// NewCacheMetrics builds cache counters on top of a metrics Counter.
func NewCacheMetrics(counter Counter) *CacheMetrics {
	if counter == nil {
		counter = NewMemoryRegistry()
	}
	return &CacheMetrics{counter: counter, tenants: make(map[string]*tenantCacheCounters)}
}

func (m *CacheMetrics) tenant(tenant string) *tenantCacheCounters {
	entry := m.tenants[tenant]
	if entry == nil {
		entry = &tenantCacheCounters{skip: make(map[string]int64)}
		m.tenants[tenant] = entry
	}
	return entry
}

// Hit records a cache hit for layer ("exact" or "semantic").
func (m *CacheMetrics) Hit(tenant, layer string) {
	if m == nil {
		return
	}
	if m.counter != nil {
		m.counter.Add("cache.hits", Labels{"tenant": tenant, "layer": layer}, 1)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.tenant(tenant)
	entry.hits++
	switch layer {
	case "exact":
		entry.hitsExact++
	case "semantic":
		entry.hitsSemantic++
	}
}

// Miss records a cache lookup miss with a bounded, non-sensitive reason.
func (m *CacheMetrics) Miss(tenant, layer, reason string) {
	if m == nil {
		return
	}
	if m.counter != nil {
		m.counter.Add("cache.misses", Labels{"tenant": tenant, "layer": layer, "reason": reason}, 1)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.tenant(tenant)
	entry.misses++
	switch layer {
	case "exact":
		entry.missesExact++
	case "semantic":
		entry.missesSemantic++
	}
}

// Bypass records an explicit per-request cache bypass.
func (m *CacheMetrics) Bypass(tenant, reason string) {
	if m == nil {
		return
	}
	if m.counter != nil {
		m.counter.Add("cache.bypass", Labels{"tenant": tenant, "reason": reason}, 1)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tenant(tenant).bypass++
}

// Skip records a request that was not eligible for caching.
func (m *CacheMetrics) Skip(tenant, reason string) {
	if m == nil {
		return
	}
	if reason == "" {
		reason = "unknown"
	}
	if m.counter != nil {
		m.counter.Add("cache.skips", Labels{"tenant": tenant, "reason": reason}, 1)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tenant(tenant).skip[reason]++
}

// SavedCost adds an estimated saved cost in micro-USD.
func (m *CacheMetrics) SavedCost(tenant string, micros int64) {
	if m == nil || micros <= 0 {
		return
	}
	if m.counter != nil {
		m.counter.Add("cache.saved_cost_micros", Labels{"tenant": tenant}, micros)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tenant(tenant).savedCost += micros
}

// Stats returns the current per-tenant cache metadata.
func (m *CacheMetrics) Stats(tenant string) CacheStats {
	if m == nil {
		return CacheStats{Tenant: tenant, SkipReasons: map[string]int64{}}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	entry := m.tenants[tenant]
	stats := CacheStats{Tenant: tenant, SkipReasons: map[string]int64{}}
	if entry == nil {
		return stats
	}
	stats.Hits = entry.hits
	stats.HitsExact = entry.hitsExact
	stats.HitsSemantic = entry.hitsSemantic
	stats.Misses = entry.misses
	stats.MissesExact = entry.missesExact
	stats.MissesSemantic = entry.missesSemantic
	stats.Bypass = entry.bypass
	stats.SavedCostEstimate = entry.savedCost
	for reason, count := range entry.skip {
		stats.SkipReasons[reason] = count
	}
	return stats
}
