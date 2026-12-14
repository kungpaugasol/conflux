package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
)

// FailureMode controls audit behavior when the event queue or WAL is full.
type FailureMode string

const (
	FailureDegrade    FailureMode = "degrade"
	FailureFailClosed FailureMode = "fail_closed"
)

// ErrAuditUnavailable is returned when fail_closed cannot accept audit events.
var ErrAuditUnavailable = errors.New("events: audit unavailable")

// SinkOptions configures the bounded non-blocking event sink.
type SinkOptions struct {
	WAL           *WAL
	QueueSize     int
	FailureMode   FailureMode
	FsyncInterval time.Duration
	WarnInterval  time.Duration
	Logger        *slog.Logger
	Metrics       metrics.Counter
	Now           func() time.Time
}

type queueItem struct {
	event *Event
	sync  chan error
}

// Sink buffers events in a bounded channel and appends them to the WAL.
type Sink struct {
	wal           *WAL
	queue         chan queueItem
	gapQueue      chan Event
	failureMode   FailureMode
	fsyncInterval time.Duration
	warnInterval  time.Duration
	logger        *slog.Logger
	metrics       metrics.Counter
	now           func() time.Time

	mu            sync.Mutex
	closed        bool
	lastWarn      time.Time
	windowDropped int64
	dropCounts    map[string]int64
	enqueued      int64

	pendingBytes atomic.Int64
	gapTotal     atomic.Int64
	wg           sync.WaitGroup
	stop         chan struct{}
}

// NewSink creates a sink and starts its writer goroutine.
func NewSink(opts SinkOptions) (*Sink, error) {
	if opts.WAL == nil {
		return nil, fmt.Errorf("events: WAL is required")
	}
	if opts.QueueSize <= 0 {
		opts.QueueSize = 4096
	}
	if opts.FailureMode == "" {
		opts.FailureMode = FailureDegrade
	}
	switch opts.FailureMode {
	case FailureDegrade, FailureFailClosed:
	default:
		return nil, fmt.Errorf("events: invalid failure mode %q", opts.FailureMode)
	}
	if opts.FsyncInterval <= 0 {
		opts.FsyncInterval = 50 * time.Millisecond
	}
	if opts.WarnInterval <= 0 {
		opts.WarnInterval = 10 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	s := &Sink{
		wal:           opts.WAL,
		queue:         make(chan queueItem, opts.QueueSize),
		gapQueue:      make(chan Event, 1024),
		failureMode:   opts.FailureMode,
		fsyncInterval: opts.FsyncInterval,
		warnInterval:  opts.WarnInterval,
		logger:        opts.Logger,
		metrics:       opts.Metrics,
		now:           opts.Now,
		dropCounts:    make(map[string]int64),
		stop:          make(chan struct{}),
	}
	s.wg.Add(1)
	go s.writer()
	return s, nil
}

// WAL returns the underlying WAL.
func (s *Sink) WAL() *WAL {
	if s == nil {
		return nil
	}
	return s.wal
}

// FailureMode returns the configured failure mode.
func (s *Sink) FailureMode() FailureMode {
	if s == nil {
		return FailureDegrade
	}
	return s.failureMode
}

// PreflightAudit checks whether an audit request can be admitted. In degrade
// mode it always succeeds.
func (s *Sink) PreflightAudit() error {
	if s == nil {
		return ErrAuditUnavailable
	}
	if s.failureMode != FailureFailClosed {
		return nil
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return ErrAuditUnavailable
	}
	if len(s.queue) >= cap(s.queue) {
		return ErrAuditUnavailable
	}
	if s.wal == nil {
		return ErrAuditUnavailable
	}
	if s.wal.Bytes()+s.pendingBytes.Load() >= s.wal.MaxBytes() {
		return ErrAuditUnavailable
	}
	return nil
}

// Enqueue validates and enqueues an event without blocking.
func (s *Sink) Enqueue(ev Event) error {
	if s == nil {
		return ErrAuditUnavailable
	}
	normalized, err := NewEvent(ev)
	if err != nil {
		return err
	}
	return s.enqueueNormalized(normalized)
}

func (s *Sink) enqueueNormalized(ev Event) error {
	audit := IsAudit(ev.EventType)
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		s.drop(ev.EventType, "closed")
		if audit && s.failureMode == FailureFailClosed {
			return ErrAuditUnavailable
		}
		return nil
	}
	if audit && s.failureMode == FailureFailClosed && s.wal != nil {
		if s.wal.Bytes()+s.pendingBytes.Load() >= s.wal.MaxBytes() {
			s.drop(ev.EventType, "wal_full")
			return ErrAuditUnavailable
		}
	}
	item := queueItem{event: &ev}
	select {
	case s.queue <- item:
		s.pendingBytes.Add(approximateEventBytes(&ev))
		s.mu.Lock()
		s.enqueued++
		s.mu.Unlock()
		return nil
	default:
		s.drop(ev.EventType, "queue_full")
		if audit && s.failureMode == FailureFailClosed {
			return ErrAuditUnavailable
		}
		return nil
	}
}

func approximateEventBytes(ev *Event) int64 {
	if ev == nil {
		return 0
	}
	return int64(len(ev.EventID) + len(ev.EventType) + len(ev.TenantID) + len(ev.RequestID) + 256)
}

func (s *Sink) writer() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.fsyncInterval)
	defer ticker.Stop()
	dirty := false
	for {
		select {
		case item := <-s.queue:
			if item.event != nil {
				s.pendingBytes.Add(-approximateEventBytes(item.event))
				if err := s.appendEvent(*item.event); err != nil {
					reason := "wal_error"
					if errors.Is(err, ErrWALFull) {
						reason = "wal_full"
					}
					s.drop(item.event.EventType, reason)
				} else {
					dirty = true
				}
			}
			if item.sync != nil {
				item.sync <- s.syncNow(dirty)
				dirty = false
			}
		case ev := <-s.gapQueue:
			if err := s.appendEvent(ev); err == nil {
				dirty = true
			}
		case <-ticker.C:
			if dirty {
				if err := s.wal.Sync(); err != nil {
					s.drop("internal.wal", "fsync_error")
				}
				dirty = false
			}
		case <-s.stop:
			for {
				select {
				case item := <-s.queue:
					if item.event != nil {
						s.pendingBytes.Add(-approximateEventBytes(item.event))
						_ = s.appendEvent(*item.event)
					}
					if item.sync != nil {
						item.sync <- s.syncNow(true)
					}
				default:
					for {
						select {
						case ev := <-s.gapQueue:
							_ = s.appendEvent(ev)
						default:
							_ = s.syncNow(true)
							return
						}
					}
				}
			}
		}
	}
}

func (s *Sink) syncNow(dirty bool) error {
	if dirty || s.wal != nil {
		if err := s.wal.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Sink) appendEvent(ev Event) error {
	if s.wal == nil {
		return errors.New("events: nil wal")
	}
	_, err := s.wal.AppendEvent(ev)
	return err
}

// Sync flushes all previously enqueued events and fsyncs the WAL.
func (s *Sink) Sync(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan error, 1)
	item := queueItem{sync: done}
	select {
	case s.queue <- item:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close drains queued events, fsyncs the WAL, and stops the writer.
func (s *Sink) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	close(s.stop)
	s.wg.Wait()
	if s.wal != nil {
		return s.wal.Close()
	}
	return nil
}

// RecordAuditGap increments audit_gap_total and attempts a marker event.
func (s *Sink) RecordAuditGap(requestID, tenantID string) {
	if s == nil {
		return
	}
	s.gapTotal.Add(1)
	if s.metrics != nil {
		s.metrics.Add("audit_gap_total", metrics.Labels{}, 1)
	}
	ev, err := NewEvent(Event{
		EventSchemaVersion: EventSchemaVersion,
		EventType:          EventTypeAuditGap,
		RequestID:          requestID,
		TenantID:           tenantID,
		Timestamp:          s.now().UTC(),
	})
	if err != nil {
		return
	}
	select {
	case s.gapQueue <- ev:
	default:
		s.drop(EventTypeAuditGap, "gap_queue_full")
	}
}

func (s *Sink) drop(eventType, reason string) {
	s.mu.Lock()
	s.dropCounts[reason]++
	s.windowDropped++
	total := int64(0)
	for _, v := range s.dropCounts {
		total += v
	}
	now := s.now()
	shouldLog := s.logger != nil && (s.lastWarn.IsZero() || now.Sub(s.lastWarn) >= s.warnInterval)
	var windowDropped int64
	if shouldLog {
		windowDropped = s.windowDropped
		s.lastWarn = now
		s.windowDropped = 0
	}
	s.mu.Unlock()
	if s.metrics != nil {
		s.metrics.Add("audit_events_dropped_total", metrics.Labels{"reason": reason}, 1)
	}
	if shouldLog {
		_ = eventType
		s.logger.Warn("audit events dropped",
			"reason", reason,
			"dropped_total", total,
			"window_dropped", windowDropped,
		)
	}
}

// Dropped returns the number of events dropped for a reason.
func (s *Sink) Dropped(reason string) int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dropCounts[reason]
}

// TotalDropped returns the total dropped event count.
func (s *Sink) TotalDropped() int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var total int64
	for _, v := range s.dropCounts {
		total += v
	}
	return total
}

// Enqueued returns the number of accepted events.
func (s *Sink) Enqueued() int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enqueued
}

// AuditGapTotal returns the number of recorded audit gaps.
func (s *Sink) AuditGapTotal() int64 {
	if s == nil {
		return 0
	}
	return s.gapTotal.Load()
}
