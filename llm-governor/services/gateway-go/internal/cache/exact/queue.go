package exact

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// PopulateJob is one async cache write.
type PopulateJob struct {
	Key   string
	Entry *Entry
	TTL   time.Duration
}

// PopulateQueue is a bounded non-blocking async cache writer. Enqueue never
// blocks; when the queue is full the job is dropped.
type PopulateQueue struct {
	store         Store
	ch            chan PopulateJob
	maxEntryBytes int
	logger        *slog.Logger
	wg            sync.WaitGroup

	mu      sync.Mutex
	pending int
	idle    chan struct{}
	closed  bool
	dropped atomic.Int64
	written atomic.Int64
}

// NewPopulateQueue starts bounded cache populate workers.
func NewPopulateQueue(store Store, workers, capacity, maxEntryBytes int, logger *slog.Logger) *PopulateQueue {
	if workers <= 0 {
		workers = 2
	}
	if capacity <= 0 {
		capacity = 256
	}
	q := &PopulateQueue{
		store:         store,
		ch:            make(chan PopulateJob, capacity),
		maxEntryBytes: maxEntryBytes,
		logger:        logger,
		idle:          closedChannel(),
	}
	for i := 0; i < workers; i++ {
		q.wg.Add(1)
		go q.worker()
	}
	return q
}

func closedChannel() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// Enqueue schedules a write without blocking. It returns false when dropped.
func (q *PopulateQueue) Enqueue(job PopulateJob) bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		q.dropped.Add(1)
		return false
	}
	select {
	case q.ch <- job:
		if q.pending == 0 {
			q.idle = make(chan struct{})
		}
		q.pending++
		return true
	default:
		q.dropped.Add(1)
		return false
	}
}

func (q *PopulateQueue) worker() {
	defer q.wg.Done()
	for job := range q.ch {
		q.process(job)
		q.mu.Lock()
		q.pending--
		if q.pending == 0 {
			close(q.idle)
		}
		q.mu.Unlock()
	}
}

func (q *PopulateQueue) process(job PopulateJob) {
	if q.store == nil || job.Entry == nil {
		return
	}
	if q.maxEntryBytes > 0 {
		size, err := EntrySize(job.Entry)
		if err != nil || size > q.maxEntryBytes {
			return
		}
	}
	if q.maxEntryBytes > 0 {
		encoded, err := EncodeEntry(job.Entry)
		if err != nil || len(encoded) > q.maxEntryBytes {
			return
		}
	}
	if err := q.store.Set(context.Background(), job.Key, job.Entry, job.TTL); err != nil {
		if q.logger != nil {
			q.logger.Debug("cache populate failed", "err", err)
		}
		return
	}
	q.written.Add(1)
}

// Wait blocks until all accepted populate jobs finish or ctx is done.
func (q *PopulateQueue) Wait(ctx context.Context) error {
	if q == nil {
		return nil
	}
	for {
		q.mu.Lock()
		if q.pending == 0 {
			q.mu.Unlock()
			return nil
		}
		idle := q.idle
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-idle:
		}
	}
}

// Dropped returns the number of jobs dropped due to a full/closed queue.
func (q *PopulateQueue) Dropped() int64 {
	if q == nil {
		return 0
	}
	return q.dropped.Load()
}

// Written returns the number of successful store writes.
func (q *PopulateQueue) Written() int64 {
	if q == nil {
		return 0
	}
	return q.written.Load()
}

// Close closes the queue and waits for workers.
func (q *PopulateQueue) Close() {
	if q == nil {
		return
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	close(q.ch)
	q.mu.Unlock()
	q.wg.Wait()
}

// RuntimeOptions configures the exact cache runtime.
type RuntimeOptions struct {
	MaxEntryBytes int
	DefaultTTL    time.Duration
	Workers       int
	QueueCapacity int
	Logger        *slog.Logger
	Now           func() time.Time
}

// Runtime bundles the exact cache store, policy limits, and async populator.
type Runtime struct {
	Store         Store
	Queue         *PopulateQueue
	MaxEntryBytes int
	DefaultTTL    time.Duration
	now           func() time.Time
}

// NewRuntime builds an exact cache runtime.
func NewRuntime(store Store, opts RuntimeOptions) (*Runtime, error) {
	if store == nil {
		return nil, fmt.Errorf("cache: store must not be nil")
	}
	if opts.MaxEntryBytes == 0 {
		opts.MaxEntryBytes = 1 << 20
	}
	if opts.DefaultTTL <= 0 {
		opts.DefaultTTL = 5 * time.Minute
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	queue := NewPopulateQueue(store, opts.Workers, opts.QueueCapacity, opts.MaxEntryBytes, opts.Logger)
	return &Runtime{
		Store:         store,
		Queue:         queue,
		MaxEntryBytes: opts.MaxEntryBytes,
		DefaultTTL:    opts.DefaultTTL,
		now:           now,
	}, nil
}

// Get performs a cache lookup. Errors are misses.
func (r *Runtime) Get(ctx context.Context, key string) (*Entry, bool) {
	if r == nil || r.Store == nil || key == "" {
		return nil, false
	}
	entry, err := r.Store.Get(ctx, key)
	if err != nil || entry == nil {
		return nil, false
	}
	return entry, true
}

// Enqueue schedules an async populate if within size limits.
func (r *Runtime) Enqueue(key string, entry *Entry, ttl time.Duration) bool {
	if r == nil || r.Queue == nil || key == "" || entry == nil {
		return false
	}
	if r.MaxEntryBytes > 0 {
		size, err := EntrySize(entry)
		if err != nil || size > r.MaxEntryBytes {
			return false
		}
	}
	return r.Queue.Enqueue(PopulateJob{Key: key, Entry: entry, TTL: ttl})
}

// Wait waits for queued populate jobs.
func (r *Runtime) Wait(ctx context.Context) error {
	if r == nil || r.Queue == nil {
		return nil
	}
	return r.Queue.Wait(ctx)
}

// Dropped returns the number of dropped populate jobs.
func (r *Runtime) Dropped() int64 {
	if r == nil || r.Queue == nil {
		return 0
	}
	return r.Queue.Dropped()
}

// Written returns the number of completed populate writes.
func (r *Runtime) Written() int64 {
	if r == nil || r.Queue == nil {
		return 0
	}
	return r.Queue.Written()
}

// Now returns the runtime clock.
func (r *Runtime) Now() time.Time {
	if r == nil || r.now == nil {
		return time.Now().UTC()
	}
	return r.now().UTC()
}

// Close stops workers and closes the store if it is an io.Closer.
func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	if r.Queue != nil {
		r.Queue.Close()
	}
	if closer, ok := r.Store.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}
