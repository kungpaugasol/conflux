package persistence

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/config"
)

// PartitionManagerOptions configures monthly partition and retention work.
type PartitionManagerOptions struct {
	Interval           time.Duration
	EventRetentionDays int
	AuditRetentionDays int
	Actor              string
	Logger             *slog.Logger
	Now                func() time.Time
}

// PartitionManager creates upcoming execution_events partitions and drops
// fully-expired partitions while emitting admin.retention events.
type PartitionManager struct {
	pool               *pgxpool.Pool
	interval           time.Duration
	eventRetentionDays int
	auditRetentionDays int
	actor              string
	logger             *slog.Logger
	now                func() time.Time
}

// NewPartitionManager builds a partition manager.
func NewPartitionManager(pool *pgxpool.Pool, opts PartitionManagerOptions) (*PartitionManager, error) {
	if pool == nil {
		return nil, fmt.Errorf("audit: partition manager pool is required")
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Hour
	}
	if opts.EventRetentionDays <= 0 {
		opts.EventRetentionDays = config.DefaultExecutionEventRetentionDays
	}
	if opts.AuditRetentionDays <= 0 {
		opts.AuditRetentionDays = config.DefaultAuditRetentionDays
	}
	if opts.Actor == "" {
		opts.Actor = "system"
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &PartitionManager{
		pool:               pool,
		interval:           opts.Interval,
		eventRetentionDays: opts.EventRetentionDays,
		auditRetentionDays: opts.AuditRetentionDays,
		actor:              opts.Actor,
		logger:             opts.Logger,
		now:                opts.Now,
	}, nil
}

// MonthStart truncates t to the first day of its UTC month.
func MonthStart(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// NextMonthStart returns the first day of the month after t.
func NextMonthStart(t time.Time) time.Time {
	return MonthStart(t).AddDate(0, 1, 0)
}

// PartitionName returns the deterministic partition table name for a month.
func PartitionName(month time.Time) string {
	start := MonthStart(month)
	return fmt.Sprintf("execution_events_%04d_%02d", start.Year(), int(start.Month()))
}

// IsFullyExpired reports whether a partition ending at monthEnd (exclusive,
// first day of the next month) is fully older than the retention window.
func IsFullyExpired(monthEnd, now time.Time, retentionDays int) bool {
	if retentionDays < 0 {
		retentionDays = 0
	}
	today := time.Date(now.UTC().Year(), now.UTC().Month(), now.UTC().Day(), 0, 0, 0, 0, time.UTC)
	cutoff := today.AddDate(0, 0, -retentionDays)
	end := time.Date(monthEnd.UTC().Year(), monthEnd.UTC().Month(), monthEnd.UTC().Day(), 0, 0, 0, 0, time.UTC)
	return !end.After(cutoff)
}

// EnsureUpcoming creates the current and next month partitions ahead of time.
func (m *PartitionManager) EnsureUpcoming(ctx context.Context, now time.Time) error {
	if m == nil || m.pool == nil {
		return fmt.Errorf("audit: partition manager not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := m.pool.Exec(ctx, `SELECT create_execution_event_partition($1::date)`, MonthStart(now)); err != nil {
		return fmt.Errorf("audit: create current partition: %w", err)
	}
	if _, err := m.pool.Exec(ctx, `SELECT create_execution_event_partition($1::date)`, NextMonthStart(now)); err != nil {
		return fmt.Errorf("audit: create next partition: %w", err)
	}
	return nil
}

// DropExpired calls the SQL retention function which drops only fully-expired
// partitions and emits an admin.retention audit event.
func (m *PartitionManager) DropExpired(ctx context.Context) (int64, error) {
	if m == nil || m.pool == nil {
		return 0, fmt.Errorf("audit: partition manager not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var dropped int64
	if err := m.pool.QueryRow(ctx, `SELECT drop_expired_event_partitions($1, $2, $3)`,
		m.eventRetentionDays, m.auditRetentionDays, m.actor,
	).Scan(&dropped); err != nil {
		return 0, fmt.Errorf("audit: drop expired partitions: %w", err)
	}
	return dropped, nil
}

// Run periodically ensures upcoming partitions and applies retention.
func (m *PartitionManager) Run(ctx context.Context) {
	if m == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	m.runOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.runOnce(ctx)
		}
	}
}

func (m *PartitionManager) runOnce(ctx context.Context) {
	now := m.now()
	if err := m.EnsureUpcoming(ctx, now); err != nil && m.logger != nil {
		m.logger.Warn("partition manager ensure failed", "err", err)
	}
	if dropped, err := m.DropExpired(ctx); err != nil {
		if m.logger != nil {
			m.logger.Warn("partition retention failed", "err", err)
		}
	} else if dropped > 0 && m.logger != nil {
		m.logger.Info("expired event partitions dropped", "rows_dropped", dropped)
	}
}
