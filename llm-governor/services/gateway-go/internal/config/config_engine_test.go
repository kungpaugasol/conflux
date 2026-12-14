package config

import (
	"testing"
	"time"
)

func TestLoadExecutionDefaults(t *testing.T) {
	clearEnv(t)
	unsetProviderEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.RequestTimeout != 30*time.Second {
		t.Errorf("RequestTimeout = %s, want 30s", cfg.RequestTimeout)
	}
	if cfg.MaxInflight != 256 {
		t.Errorf("MaxInflight = %d, want 256", cfg.MaxInflight)
	}
	if cfg.QueueWaitTimeout != 250*time.Millisecond {
		t.Errorf("QueueWaitTimeout = %s, want 250ms", cfg.QueueWaitTimeout)
	}
}

func TestLoadExecutionOverrides(t *testing.T) {
	clearEnv(t)
	unsetProviderEnv(t)
	t.Setenv("GATEWAY_REQUEST_TIMEOUT", "5s")
	t.Setenv("GATEWAY_MAX_INFLIGHT", "12")
	t.Setenv("GATEWAY_QUEUE_WAIT_TIMEOUT", "75ms")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.RequestTimeout != 5*time.Second || cfg.MaxInflight != 12 || cfg.QueueWaitTimeout != 75*time.Millisecond {
		t.Fatalf("unexpected execution config: %+v", cfg)
	}
}

func TestLoadExecutionInvalidValues(t *testing.T) {
	tests := []struct {
		name string
		key  string
		val  string
	}{
		{"zero request timeout", "GATEWAY_REQUEST_TIMEOUT", "0s"},
		{"negative request timeout", "GATEWAY_REQUEST_TIMEOUT", "-1s"},
		{"invalid request timeout", "GATEWAY_REQUEST_TIMEOUT", "soon"},
		{"zero max inflight", "GATEWAY_MAX_INFLIGHT", "0"},
		{"negative max inflight", "GATEWAY_MAX_INFLIGHT", "-4"},
		{"non-numeric max inflight", "GATEWAY_MAX_INFLIGHT", "many"},
		{"zero queue wait timeout", "GATEWAY_QUEUE_WAIT_TIMEOUT", "0s"},
		{"negative queue wait timeout", "GATEWAY_QUEUE_WAIT_TIMEOUT", "-5ms"},
		{"invalid queue wait timeout", "GATEWAY_QUEUE_WAIT_TIMEOUT", "later"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			unsetProviderEnv(t)
			t.Setenv(tc.key, tc.val)
			if _, err := Load(); err == nil {
				t.Fatalf("Load() expected error for %s=%q", tc.key, tc.val)
			}
		})
	}
}
