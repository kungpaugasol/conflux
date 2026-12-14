package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadObservabilityDefaults(t *testing.T) {
	for _, key := range []string{
		"EVENT_QUEUE_SIZE", "EVENT_WAL_MAX_BYTES", "EVENT_FSYNC_INTERVAL",
		"AUDIT_FAILURE_MODE", "AUDIT_WAL_DIR", "AUDIT_POSTGRES_DSN",
		"EXECUTION_EVENT_RETENTION_DAYS", "AUDIT_RETENTION_DAYS", "GATEWAY_BUILD",
		"SEMANTIC_POSTGRES_DSN", "AUDIT_SIGNING_KEY_PATH", "AUDIT_KEYRING_PATH",
		"AUDIT_CHECKPOINT_EVERY_ENTRIES", "AUDIT_CHECKPOINT_INTERVAL",
		"ANCHOR_INTERVAL", "ANCHOR_SINK", "ANCHOR_FILE_PATH",
	} {
		t.Setenv(key, "")
	}
	cfg, err := LoadObservability()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.QueueSize != 4096 {
		t.Fatalf("QueueSize = %d", cfg.QueueSize)
	}
	if cfg.WALMaxBytes != 256<<20 {
		t.Fatalf("WALMaxBytes = %d", cfg.WALMaxBytes)
	}
	if cfg.FsyncInterval != 50*time.Millisecond {
		t.Fatalf("FsyncInterval = %s", cfg.FsyncInterval)
	}
	if cfg.FailureMode != "degrade" {
		t.Fatalf("FailureMode = %q", cfg.FailureMode)
	}
	if cfg.EventRetentionDays != 90 || cfg.AuditRetentionDays != 365 {
		t.Fatalf("retention = %d/%d", cfg.EventRetentionDays, cfg.AuditRetentionDays)
	}
	if cfg.WALDir == "" {
		t.Fatal("WALDir empty")
	}
	if cfg.CheckpointEveryEntries != 1000 || cfg.CheckpointInterval != 60*time.Second || cfg.AnchorInterval != 60*time.Second {
		t.Fatalf("ledger defaults = %+v", cfg)
	}
	if cfg.AnchorSink != "stdout" {
		t.Fatalf("AnchorSink = %q", cfg.AnchorSink)
	}
}

func TestLoadObservabilityOverridesAndDSNFallback(t *testing.T) {
	t.Setenv("EVENT_QUEUE_SIZE", "128")
	t.Setenv("EVENT_WAL_MAX_BYTES", "4096")
	t.Setenv("EVENT_FSYNC_INTERVAL", "5ms")
	t.Setenv("AUDIT_FAILURE_MODE", "FAIL_CLOSED")
	t.Setenv("AUDIT_WAL_DIR", "/tmp/wal")
	t.Setenv("AUDIT_POSTGRES_DSN", "")
	t.Setenv("SEMANTIC_POSTGRES_DSN", "postgres://u:p@h:5432/db")
	t.Setenv("EXECUTION_EVENT_RETENTION_DAYS", "30")
	t.Setenv("AUDIT_RETENTION_DAYS", "730")
	t.Setenv("GATEWAY_BUILD", "build-abc")
	cfg, err := LoadObservability()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.QueueSize != 128 || cfg.WALMaxBytes != 4096 || cfg.FsyncInterval != 5*time.Millisecond {
		t.Fatalf("bounds = %+v", cfg)
	}
	if cfg.FailureMode != "fail_closed" {
		t.Fatalf("FailureMode = %q", cfg.FailureMode)
	}
	if cfg.WALDir != "/tmp/wal" {
		t.Fatalf("WALDir = %q", cfg.WALDir)
	}
	if cfg.PostgresDSN != "postgres://u:p@h:5432/db" {
		t.Fatalf("PostgresDSN fallback = %q", cfg.PostgresDSN)
	}
	if cfg.EventRetentionDays != 30 || cfg.AuditRetentionDays != 730 {
		t.Fatalf("retention = %d/%d", cfg.EventRetentionDays, cfg.AuditRetentionDays)
	}
	if cfg.GatewayBuild != "build-abc" {
		t.Fatalf("build = %q", cfg.GatewayBuild)
	}
}

func TestLoadObservabilityInvalidValues(t *testing.T) {
	cases := []struct{ key, val string }{
		{"EVENT_QUEUE_SIZE", "0"},
		{"EVENT_WAL_MAX_BYTES", "-1"},
		{"EVENT_FSYNC_INTERVAL", "0s"},
		{"AUDIT_FAILURE_MODE", "panic"},
		{"EXECUTION_EVENT_RETENTION_DAYS", "0"},
		{"AUDIT_RETENTION_DAYS", "-5"},
	}
	for _, tc := range cases {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			t.Setenv(tc.key, tc.val)
			if _, err := LoadObservability(); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("expected error mentioning %s, got %v", tc.key, err)
			}
		})
	}
}
