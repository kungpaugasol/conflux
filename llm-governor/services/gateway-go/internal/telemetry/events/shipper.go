package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// BatchInserter persists a batch of events idempotently.
type BatchInserter interface {
	InsertEvents(ctx context.Context, events []Event) error
}

// ShipperOptions configures the WAL -> Postgres shipper.
type ShipperOptions struct {
	WAL          *WAL
	Inserter     BatchInserter
	BatchSize    int
	PollInterval time.Duration
	RetryMin     time.Duration
	RetryMax     time.Duration
	Logger       *slog.Logger
}

// Shipper reads WAL records from the persisted ack offset and batch-inserts
// them, persisting ack offsets and deleting fully-acked segments.
type Shipper struct {
	wal          *WAL
	inserter     BatchInserter
	batchSize    int
	pollInterval time.Duration
	retryMin     time.Duration
	retryMax     time.Duration
	logger       *slog.Logger

	mu  sync.Mutex
	ack uint64
}

// NewShipper creates a shipper, loading the persisted ack offset.
func NewShipper(opts ShipperOptions) (*Shipper, error) {
	if opts.WAL == nil {
		return nil, fmt.Errorf("events: shipper WAL is required")
	}
	if opts.Inserter == nil {
		return nil, fmt.Errorf("events: shipper inserter is required")
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = 500
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 20 * time.Millisecond
	}
	if opts.RetryMin <= 0 {
		opts.RetryMin = 25 * time.Millisecond
	}
	if opts.RetryMax <= 0 {
		opts.RetryMax = 2 * time.Second
	}
	if opts.RetryMax < opts.RetryMin {
		opts.RetryMax = opts.RetryMin
	}
	ack, err := LoadAckOffset(opts.WAL.Dir())
	if err != nil {
		return nil, err
	}
	return &Shipper{
		wal:          opts.WAL,
		inserter:     opts.Inserter,
		batchSize:    opts.BatchSize,
		pollInterval: opts.PollInterval,
		retryMin:     opts.RetryMin,
		retryMax:     opts.RetryMax,
		logger:       opts.Logger,
		ack:          ack,
	}, nil
}

// AckOffset returns the last durably persisted ack offset.
func (s *Shipper) AckOffset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ack
}

// ShipOnce ships all currently available WAL records in batches.
func (s *Shipper) ShipOnce(ctx context.Context) (int, error) {
	if s == nil || s.wal == nil || s.inserter == nil {
		return 0, errors.New("events: shipper not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	ack := s.ack
	s.mu.Unlock()
	records, err := ReadWALRecords(s.wal.Dir(), ack)
	if err != nil {
		return 0, err
	}
	if len(records) == 0 {
		return 0, nil
	}
	shipped := 0
	batch := make([]Event, 0, s.batchSize)
	var lastOffset uint64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := s.inserter.InsertEvents(ctx, batch); err != nil {
			return err
		}
		shipped += len(batch)
		batch = batch[:0]
		if lastOffset == 0 {
			return nil
		}
		if err := SaveAckOffset(s.wal.Dir(), lastOffset); err != nil {
			return err
		}
		if err := s.wal.PruneBefore(lastOffset); err != nil {
			return err
		}
		s.mu.Lock()
		s.ack = lastOffset
		s.mu.Unlock()
		return nil
	}
	for _, rec := range records {
		lastOffset = rec.EndOffset
		if rec.Event.EventID == "" {
			continue
		}
		batch = append(batch, rec.Event)
		if len(batch) >= s.batchSize {
			if err := flush(); err != nil {
				return shipped, err
			}
		}
	}
	if err := flush(); err != nil {
		return shipped, err
	}
	return shipped, nil
}

// Run ships continuously with automatic exponential backoff on failures.
func (s *Shipper) Run(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	backoff := s.retryMin
	for {
		if ctx.Err() != nil {
			return
		}
		n, err := s.ShipOnce(ctx)
		if err != nil {
			if s.logger != nil && ctx.Err() == nil {
				s.logger.Warn("event shipper failed; retrying", "backoff", backoff, "err", err)
			}
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff *= 2
			if backoff > s.retryMax {
				backoff = s.retryMax
			}
			continue
		}
		backoff = s.retryMin
		if n > 0 {
			continue
		}
		if !sleepCtx(ctx, s.pollInterval) {
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
