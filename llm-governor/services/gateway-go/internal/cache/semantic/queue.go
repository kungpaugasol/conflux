package semantic

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

type jobKind int

const (
	jobInsert jobKind = iota
	jobHit
)

type queueJob struct {
	kind   jobKind
	input  InsertInput
	tenant string
	hitID  int64
}

type populateQueue struct {
	store     Store
	opTimeout time.Duration
	logger    *slog.Logger
	ch        chan queueJob
	wg        sync.WaitGroup
	mu        sync.Mutex
	cond      *sync.Cond
	pending   int
	closed    bool
	dropped   atomic.Int64
	written   atomic.Int64
}

func newPopulateQueue(store Store, workers, capacity int, opTimeout time.Duration, logger *slog.Logger) *populateQueue {
	if workers <= 0 {
		workers = 2
	}
	if capacity <= 0 {
		capacity = 256
	}
	q := &populateQueue{
		store:     store,
		opTimeout: opTimeout,
		logger:    logger,
		ch:        make(chan queueJob, capacity),
	}
	q.cond = sync.NewCond(&q.mu)
	for i := 0; i < workers; i++ {
		q.wg.Add(1)
		go q.worker()
	}
	return q
}

func (q *populateQueue) worker() {
	defer q.wg.Done()
	for job := range q.ch {
		q.process(job)
		q.mu.Lock()
		q.pending--
		if q.pending == 0 {
			q.cond.Broadcast()
		}
		q.mu.Unlock()
	}
}

func (q *populateQueue) process(job queueJob) {
	ctx, cancel := context.WithTimeout(context.Background(), q.opTimeout)
	defer cancel()
	switch job.kind {
	case jobInsert:
		if err := q.store.Insert(ctx, job.input); err != nil {
			if q.logger != nil {
				q.logger.Debug("semantic cache populate failed", "err", err)
			}
			return
		}
		q.written.Add(1)
	case jobHit:
		if err := q.store.IncrementHit(ctx, job.tenant, job.hitID); err != nil {
			if q.logger != nil {
				q.logger.Debug("semantic cache hit increment failed", "err", err)
			}
		}
	}
}

func (q *populateQueue) enqueue(job queueJob) bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	select {
	case q.ch <- job:
		q.pending++
		return true
	default:
		q.dropped.Add(1)
		return false
	}
}

func (q *populateQueue) wait(ctx context.Context) error {
	if q == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan struct{})
	go func() {
		q.mu.Lock()
		for q.pending > 0 {
			q.cond.Wait()
		}
		q.mu.Unlock()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *populateQueue) close() {
	if q == nil {
		return
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		q.wg.Wait()
		return
	}
	q.closed = true
	close(q.ch)
	q.mu.Unlock()
	q.wg.Wait()
}
