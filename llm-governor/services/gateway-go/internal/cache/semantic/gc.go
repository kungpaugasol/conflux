package semantic

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"
)

// StaleDeleter deletes expired and stale-epoch semantic rows in bounded
// batches for one tenant.
type StaleDeleter interface {
	DeleteExpiredOrStale(ctx context.Context, tenantID, currentEpoch string, now time.Time, limit int) (int64, error)
}

// GCOptions configures the background semantic cache garbage collector.
type GCOptions struct {
	Store      StaleDeleter
	Tenants    func() map[string]string
	BatchSize  int
	Interval   time.Duration
	MaxBatches int
	Logger     *slog.Logger
	Now        func() time.Time
}

// GC removes expired and stale-epoch semantic rows in bounded batches.
type GC struct {
	store      StaleDeleter
	tenants    func() map[string]string
	batchSize  int
	interval   time.Duration
	maxBatches int
	logger     *slog.Logger
	now        func() time.Time

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// NewGC builds a background garbage collector. Call Start to run it.
func NewGC(opts GCOptions) *GC {
	if opts.BatchSize <= 0 {
		opts.BatchSize = 500
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Minute
	}
	if opts.MaxBatches <= 0 {
		opts.MaxBatches = 16
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &GC{
		store:      opts.Store,
		tenants:    opts.Tenants,
		batchSize:  opts.BatchSize,
		interval:   opts.Interval,
		maxBatches: opts.MaxBatches,
		logger:     opts.Logger,
		now:        opts.Now,
	}
}

// Start begins the background GC loop.
func (g *GC) Start(parent context.Context) {
	if g == nil || g.store == nil || g.tenants == nil {
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	g.mu.Lock()
	if g.cancel != nil {
		g.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	g.cancel = cancel
	g.done = make(chan struct{})
	done := g.done
	g.mu.Unlock()
	go func() {
		defer close(done)
		ticker := time.NewTicker(g.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = g.RunOnce(ctx)
			}
		}
	}()
}

// Close stops the background loop and waits for it to exit.
func (g *GC) Close() {
	if g == nil {
		return
	}
	g.mu.Lock()
	cancel := g.cancel
	done := g.done
	g.cancel = nil
	g.done = nil
	g.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// RunOnce executes one bounded GC pass over all known tenants.
func (g *GC) RunOnce(ctx context.Context) (int64, error) {
	if g == nil || g.store == nil || g.tenants == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	epochs := g.tenants()
	tenants := make([]string, 0, len(epochs))
	for tenant := range epochs {
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	now := g.now().UTC()
	var total int64
	for _, tenant := range tenants {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		epoch := epochs[tenant]
		if epoch == "" {
			continue
		}
		for batch := 0; batch < g.maxBatches; batch++ {
			deleted, err := g.store.DeleteExpiredOrStale(ctx, tenant, epoch, now, g.batchSize)
			if err != nil {
				if g.logger != nil {
					g.logger.Debug("semantic cache gc batch failed", "tenant", tenant, "err", err)
				}
				break
			}
			total += deleted
			if deleted < int64(g.batchSize) {
				break
			}
		}
	}
	return total, nil
}
