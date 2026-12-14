package config

import (
	"testing"
	"time"
)

func clearSemanticEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"SEMANTIC_ENABLED",
		"SEMANTIC_POSTGRES_DSN",
		"SEMANTIC_THRESHOLD",
		"SEMANTIC_EMBED_TIMEOUT",
		"SEMANTIC_SEARCH_TIMEOUT",
		"SEMANTIC_POPULATE_QUEUE",
		"SEMANTIC_POPULATE_WORKERS",
		"SEMANTIC_POOL_SIZE",
	} {
		t.Setenv(key, "")
	}
}

func TestLoadSemanticDefaults(t *testing.T) {
	clearSemanticEnv(t)
	cfg, err := LoadSemantic()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Enabled || cfg.PostgresDSN != "" {
		t.Fatalf("semantic should default disabled: %+v", cfg)
	}
	if cfg.Threshold != 0.95 {
		t.Fatalf("threshold = %v, want 0.95", cfg.Threshold)
	}
	if cfg.EmbedTimeout != 23*time.Millisecond {
		t.Fatalf("embed timeout = %s, want 23ms", cfg.EmbedTimeout)
	}
	if cfg.SearchTimeout != 50*time.Millisecond || cfg.PopulateQueueCapacity != 256 ||
		cfg.PopulateWorkers != 2 || cfg.PoolSize != 8 {
		t.Fatalf("unexpected semantic defaults: %+v", cfg)
	}
}

func TestLoadSemanticOverridesAndInvalid(t *testing.T) {
	clearSemanticEnv(t)
	t.Setenv("SEMANTIC_ENABLED", "true")
	t.Setenv("SEMANTIC_POSTGRES_DSN", "postgres://u:p@h:5432/d")
	t.Setenv("SEMANTIC_THRESHOLD", "0.9")
	t.Setenv("SEMANTIC_EMBED_TIMEOUT", "7ms")
	t.Setenv("SEMANTIC_SEARCH_TIMEOUT", "9ms")
	t.Setenv("SEMANTIC_POPULATE_QUEUE", "12")
	t.Setenv("SEMANTIC_POPULATE_WORKERS", "3")
	t.Setenv("SEMANTIC_POOL_SIZE", "5")
	cfg, err := LoadSemantic()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Enabled || cfg.PostgresDSN != "postgres://u:p@h:5432/d" || cfg.Threshold != 0.9 ||
		cfg.EmbedTimeout != 7*time.Millisecond || cfg.SearchTimeout != 9*time.Millisecond ||
		cfg.PopulateQueueCapacity != 12 || cfg.PopulateWorkers != 3 || cfg.PoolSize != 5 {
		t.Fatalf("unexpected overrides: %+v", cfg)
	}

	cases := []struct{ key, val string }{
		{"SEMANTIC_ENABLED", "maybe"},
		{"SEMANTIC_ENABLED", "true"},
		{"SEMANTIC_THRESHOLD", "0"},
		{"SEMANTIC_THRESHOLD", "1.1"},
		{"SEMANTIC_THRESHOLD", "NaN"},
		{"SEMANTIC_EMBED_TIMEOUT", "0s"},
		{"SEMANTIC_SEARCH_TIMEOUT", "-1ms"},
		{"SEMANTIC_POPULATE_QUEUE", "0"},
		{"SEMANTIC_POPULATE_WORKERS", "0"},
		{"SEMANTIC_POOL_SIZE", "x"},
	}
	for _, tc := range cases {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			clearSemanticEnv(t)
			if tc.key == "SEMANTIC_ENABLED" && tc.val == "maybe" {
				t.Setenv(tc.key, tc.val)
				if _, err := LoadSemantic(); err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if tc.key == "SEMANTIC_ENABLED" && tc.val == "true" {
				t.Setenv(tc.key, tc.val)
				if _, err := LoadSemantic(); err == nil {
					t.Fatal("expected error for enabled without DSN")
				}
				return
			}
			t.Setenv(tc.key, tc.val)
			if _, err := LoadSemantic(); err == nil {
				t.Fatalf("expected error for %s=%q", tc.key, tc.val)
			}
		})
	}
}
