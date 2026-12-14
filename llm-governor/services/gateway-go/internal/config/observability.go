package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultEventQueueSize bounds the non-blocking event queue.
	DefaultEventQueueSize = 4096
	// DefaultEventWALMaxBytes bounds total local WAL size.
	DefaultEventWALMaxBytes int64 = 256 << 20
	// DefaultEventFsyncInterval is the WAL group-commit fsync interval.
	DefaultEventFsyncInterval = 50 * time.Millisecond
	// DefaultAuditFailureMode degrades rather than rejecting requests.
	DefaultAuditFailureMode = "degrade"
	// DefaultAuditWALDir is the local WAL directory inside the container.
	DefaultAuditWALDir = "/var/lib/conflux/audit-wal"
	// DefaultExecutionEventRetentionDays is the default event retention.
	DefaultExecutionEventRetentionDays = 90
	// DefaultAuditRetentionDays is the default audit retention.
	DefaultAuditRetentionDays = 365
	// DefaultCheckpointEveryEntries is the default per-tenant checkpoint trigger.
	DefaultCheckpointEveryEntries int64 = 1000
	// DefaultCheckpointInterval is the default per-tenant checkpoint time trigger.
	DefaultCheckpointInterval = 60 * time.Second
	// DefaultAnchorInterval is the default external anchor interval.
	DefaultAnchorInterval = 60 * time.Second
)

// ObservabilityConfig holds Phase 7 events/audit configuration.
type ObservabilityConfig struct {
	QueueSize              int
	WALMaxBytes            int64
	FsyncInterval          time.Duration
	FailureMode            string
	WALDir                 string
	PostgresDSN            string
	EventRetentionDays     int
	AuditRetentionDays     int
	GatewayBuild           string
	SigningKeyPath         string
	KeyringPath            string
	CheckpointEveryEntries int64
	CheckpointInterval     time.Duration
	AnchorInterval         time.Duration
	AnchorSink             string
	AnchorFilePath         string
}

// LoadObservability reads Phase 7 event/audit environment variables.
func LoadObservability() (ObservabilityConfig, error) {
	queueSize, err := positiveIntEnv("EVENT_QUEUE_SIZE", DefaultEventQueueSize)
	if err != nil {
		return ObservabilityConfig{}, err
	}
	walMaxRaw := strings.TrimSpace(getenv("EVENT_WAL_MAX_BYTES", strconv.FormatInt(DefaultEventWALMaxBytes, 10)))
	walMax, err := strconv.ParseInt(walMaxRaw, 10, 64)
	if err != nil {
		return ObservabilityConfig{}, fmt.Errorf("invalid EVENT_WAL_MAX_BYTES %q: %w", walMaxRaw, err)
	}
	if walMax <= 0 {
		return ObservabilityConfig{}, fmt.Errorf("invalid EVENT_WAL_MAX_BYTES %d: must be positive", walMax)
	}
	fsyncInterval, err := durationEnv("EVENT_FSYNC_INTERVAL", DefaultEventFsyncInterval)
	if err != nil {
		return ObservabilityConfig{}, err
	}
	failureMode := strings.ToLower(strings.TrimSpace(getenv("AUDIT_FAILURE_MODE", DefaultAuditFailureMode)))
	switch failureMode {
	case "degrade", "fail_closed":
	default:
		return ObservabilityConfig{}, fmt.Errorf("invalid AUDIT_FAILURE_MODE %q: must be degrade or fail_closed", failureMode)
	}
	walDir := strings.TrimSpace(getenv("AUDIT_WAL_DIR", DefaultAuditWALDir))
	if walDir == "" {
		return ObservabilityConfig{}, fmt.Errorf("invalid AUDIT_WAL_DIR: must not be empty")
	}
	dsn := strings.TrimSpace(getenv("AUDIT_POSTGRES_DSN", ""))
	if dsn == "" {
		dsn = strings.TrimSpace(getenv("SEMANTIC_POSTGRES_DSN", ""))
	}
	eventRetention, err := positiveIntEnv("EXECUTION_EVENT_RETENTION_DAYS", DefaultExecutionEventRetentionDays)
	if err != nil {
		return ObservabilityConfig{}, err
	}
	auditRetention, err := positiveIntEnv("AUDIT_RETENTION_DAYS", DefaultAuditRetentionDays)
	if err != nil {
		return ObservabilityConfig{}, err
	}
	build := strings.TrimSpace(getenv("GATEWAY_BUILD", "dev"))
	if build == "" {
		build = "dev"
	}
	checkpointEveryRaw := strings.TrimSpace(getenv("AUDIT_CHECKPOINT_EVERY_ENTRIES", strconv.FormatInt(DefaultCheckpointEveryEntries, 10)))
	checkpointEvery, err := strconv.ParseInt(checkpointEveryRaw, 10, 64)
	if err != nil || checkpointEvery <= 0 {
		return ObservabilityConfig{}, fmt.Errorf("invalid AUDIT_CHECKPOINT_EVERY_ENTRIES %q: must be positive", checkpointEveryRaw)
	}
	checkpointInterval, err := durationEnv("AUDIT_CHECKPOINT_INTERVAL", DefaultCheckpointInterval)
	if err != nil {
		return ObservabilityConfig{}, err
	}
	anchorInterval, err := durationEnv("ANCHOR_INTERVAL", DefaultAnchorInterval)
	if err != nil {
		return ObservabilityConfig{}, err
	}
	anchorSink := strings.ToLower(strings.TrimSpace(getenv("ANCHOR_SINK", "")))
	anchorFilePath := strings.TrimSpace(getenv("ANCHOR_FILE_PATH", ""))
	if anchorSink == "" {
		if anchorFilePath != "" {
			anchorSink = "file"
		} else {
			anchorSink = "stdout"
		}
	}
	switch anchorSink {
	case "file":
		if anchorFilePath == "" {
			return ObservabilityConfig{}, fmt.Errorf("invalid ANCHOR_FILE_PATH: required when ANCHOR_SINK=file")
		}
	case "stdout":
	default:
		return ObservabilityConfig{}, fmt.Errorf("invalid ANCHOR_SINK %q: must be file or stdout", anchorSink)
	}
	return ObservabilityConfig{
		QueueSize:              queueSize,
		WALMaxBytes:            walMax,
		FsyncInterval:          fsyncInterval,
		FailureMode:            failureMode,
		WALDir:                 walDir,
		PostgresDSN:            dsn,
		EventRetentionDays:     eventRetention,
		AuditRetentionDays:     auditRetention,
		GatewayBuild:           build,
		SigningKeyPath:         strings.TrimSpace(getenv("AUDIT_SIGNING_KEY_PATH", "")),
		KeyringPath:            strings.TrimSpace(getenv("AUDIT_KEYRING_PATH", "")),
		CheckpointEveryEntries: checkpointEvery,
		CheckpointInterval:     checkpointInterval,
		AnchorInterval:         anchorInterval,
		AnchorSink:             anchorSink,
		AnchorFilePath:         anchorFilePath,
	}, nil
}
