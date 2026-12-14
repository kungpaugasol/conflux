package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func unsetProviderEnv(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(key, providerEnvPrefix) && key != "GATEWAY_MODEL_MAP" {
			continue
		}
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("unset %s: %v", key, err)
		}
		k, v := key, value
		t.Cleanup(func() { _ = os.Setenv(k, v) })
	}
}

func TestLoadProviderEnvNormalization(t *testing.T) {
	clearEnv(t)
	unsetProviderEnv(t)

	t.Setenv("GATEWAY_PROVIDER_AZURE_OPENAI_BASE_URL", "https://example.test/v1/")
	t.Setenv("GATEWAY_PROVIDER_AZURE_OPENAI_API_KEY", "super-secret-key")
	t.Setenv("GATEWAY_PROVIDER_AZURE_OPENAI_TIMEOUT", "5s")
	t.Setenv("GATEWAY_MODEL_MAP", `{"gpt-test":"azure_openai","mock-model":"MOCK"}`)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	provider, ok := cfg.Providers["azure_openai"]
	if !ok {
		t.Fatalf("providers = %+v, missing azure_openai", cfg.Providers)
	}
	if provider.BaseURL != "https://example.test/v1/" {
		t.Errorf("BaseURL = %q", provider.BaseURL)
	}
	if provider.APIKey != "super-secret-key" {
		t.Errorf("APIKey mismatch")
	}
	if provider.Timeout != 5*time.Second {
		t.Errorf("Timeout = %s", provider.Timeout)
	}
	if cfg.ModelMap["gpt-test"] != "azure_openai" {
		t.Errorf("ModelMap[gpt-test] = %q", cfg.ModelMap["gpt-test"])
	}
	if cfg.ModelMap["mock-model"] != "mock" {
		t.Errorf("ModelMap[mock-model] = %q", cfg.ModelMap["mock-model"])
	}
}

func TestLoadProviderDefaultTimeout(t *testing.T) {
	clearEnv(t)
	unsetProviderEnv(t)
	t.Setenv("GATEWAY_PROVIDER_OPENAI_BASE_URL", "http://localhost:1234")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Providers["openai"].Timeout != defaultProviderTimeout {
		t.Errorf("Timeout = %s, want %s", cfg.Providers["openai"].Timeout, defaultProviderTimeout)
	}
}

func TestLoadProviderInvalidConfig(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "empty provider name",
			env:  map[string]string{"GATEWAY_PROVIDER__BASE_URL": "http://example.test"},
			want: "empty provider name",
		},
		{
			name: "empty segment",
			env:  map[string]string{"GATEWAY_PROVIDER_OPENAI__BASE_URL": "http://example.test"},
			want: "invalid provider name",
		},
		{
			name: "unknown field suffix",
			env:  map[string]string{"GATEWAY_PROVIDER_OPENAI_BOGUS": "value"},
			want: "unknown field",
		},
		{
			name: "missing base url",
			env:  map[string]string{"GATEWAY_PROVIDER_OPENAI_API_KEY": "secret-key-value"},
			want: "base URL must not be empty",
		},
		{
			name: "empty base url",
			env:  map[string]string{"GATEWAY_PROVIDER_OPENAI_BASE_URL": ""},
			want: "base URL must not be empty",
		},
		{
			name: "relative base url",
			env:  map[string]string{"GATEWAY_PROVIDER_OPENAI_BASE_URL": "/v1"},
			want: "invalid base URL",
		},
		{
			name: "non-http scheme",
			env:  map[string]string{"GATEWAY_PROVIDER_OPENAI_BASE_URL": "ftp://example.test"},
			want: "invalid base URL",
		},
		{
			name: "bad timeout",
			env: map[string]string{
				"GATEWAY_PROVIDER_OPENAI_BASE_URL": "http://example.test",
				"GATEWAY_PROVIDER_OPENAI_TIMEOUT":  "soon",
			},
			want: "invalid provider \"openai\" timeout",
		},
		{
			name: "zero timeout",
			env: map[string]string{
				"GATEWAY_PROVIDER_OPENAI_BASE_URL": "http://example.test",
				"GATEWAY_PROVIDER_OPENAI_TIMEOUT":  "0s",
			},
			want: "must be positive",
		},
		{
			name: "invalid model map json",
			env:  map[string]string{"GATEWAY_MODEL_MAP": `{`},
			want: "invalid GATEWAY_MODEL_MAP",
		},
		{
			name: "empty model key",
			env: map[string]string{
				"GATEWAY_PROVIDER_OPENAI_BASE_URL": "http://example.test",
				"GATEWAY_MODEL_MAP":                `{"":"openai"}`,
			},
			want: "model name must not be empty",
		},
		{
			name: "unconfigured target",
			env:  map[string]string{"GATEWAY_MODEL_MAP": `{"m":"missing"}`},
			want: "is not configured",
		},
		{
			name: "empty target",
			env:  map[string]string{"GATEWAY_MODEL_MAP": `{"m":""}`},
			want: "provider name must not be empty",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			unsetProviderEnv(t)
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.want)
			}
			if strings.Contains(err.Error(), "secret-key-value") {
				t.Fatalf("error leaked API key: %q", err.Error())
			}
		})
	}
}

func TestLoadProviderEmptyEnvValueStillRejected(t *testing.T) {
	clearEnv(t)
	unsetProviderEnv(t)
	t.Setenv("GATEWAY_PROVIDER__BASE_URL", "")
	if _, err := Load(); err == nil {
		t.Fatal("Load() expected error for GATEWAY_PROVIDER__BASE_URL=\"\"")
	}
}

func TestLoadModelMapTargetCannotHaveEmptyBaseURL(t *testing.T) {
	clearEnv(t)
	unsetProviderEnv(t)
	t.Setenv("GATEWAY_PROVIDER_MOCK_BASE_URL", "http://example.test")
	t.Setenv("GATEWAY_MODEL_MAP", `{"m":"openai"}`)
	if _, err := Load(); err == nil {
		t.Fatal("Load() expected unconfigured target error")
	}
}
