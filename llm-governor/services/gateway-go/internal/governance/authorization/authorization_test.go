package authorization

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func hashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

func writeTenantFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tenants.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func tenantJSON(t *testing.T, key string) string {
	t.Helper()
	return `{
		"version": "tenants-v1",
		"tenants": [
			{
				"id": "tenant-a",
				"keys": [
					{"id": "key-a1", "sha256": "` + hashKey(key) + `"},
					{"id": "key-a2", "sha256": "` + hashKey("secret-key-a2") + `"}
				],
				"allowed_models": ["mock-gpt-4o", "mock-gpt-4o-mini"],
				"rate_limit": {"requests_per_second": 5, "burst": 10, "tokens_per_minute": 1000},
				"budget": {"daily_microdollars": 1000000, "monthly_microdollars": 10000000, "per_request_microdollars": 10000}
			},
			{
				"id": "tenant-b",
				"key_sha256": "` + hashKey("secret-key-b") + `",
				"allowed_models": ["*"],
				"rate_limit": {"requests_per_second": 1, "burst": 1, "tokens_per_minute": 100},
				"budget": {"daily_microdollars": 0, "monthly_microdollars": 0, "per_request_microdollars": 0}
			}
		]
	}`
}

func TestAuthenticateMatrix(t *testing.T) {
	store, err := Parse([]byte(tenantJSON(t, "secret-key-a1")))
	if err != nil {
		t.Fatal(err)
	}
	if store.Version() != "tenants-v1" {
		t.Fatalf("unexpected version %q", store.Version())
	}
	tests := []struct {
		name     string
		apiKey   string
		wantOK   bool
		wantCode string
		status   int
	}{
		{name: "valid key a1", apiKey: "secret-key-a1", wantOK: true},
		{name: "valid key a2", apiKey: "secret-key-a2", wantOK: true},
		{name: "valid key b", apiKey: "secret-key-b", wantOK: true},
		{name: "wrong key", apiKey: "wrong", wantCode: "invalid_api_key", status: http.StatusUnauthorized},
		{name: "empty key", apiKey: "", wantCode: "invalid_api_key", status: http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, err := store.Authenticate(context.Background(), tt.apiKey)
			if tt.wantOK {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if id.TenantID == "" || id.KeyID == "" {
					t.Fatalf("missing identity fields: %+v", id)
				}
				return
			}
			if err == nil {
				t.Fatal("expected error")
			}
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("expected APIError, got %T", err)
			}
			if apiErr.ErrorCode != tt.wantCode || apiErr.HTTPStatus() != tt.status {
				t.Fatalf("got code=%q status=%d", apiErr.ErrorCode, apiErr.HTTPStatus())
			}
		})
	}
}

func TestKeyIdentityAndIsolation(t *testing.T) {
	store, err := Parse([]byte(tenantJSON(t, "secret-key-a1")))
	if err != nil {
		t.Fatal(err)
	}
	id1, err := store.Authenticate(context.Background(), "secret-key-a1")
	if err != nil {
		t.Fatal(err)
	}
	id2, err := store.Authenticate(context.Background(), "secret-key-a2")
	if err != nil {
		t.Fatal(err)
	}
	if id1.TenantID != "tenant-a" || id2.TenantID != "tenant-a" {
		t.Fatalf("unexpected tenants: %q %q", id1.TenantID, id2.TenantID)
	}
	if id1.KeyID != "key-a1" || id2.KeyID != "key-a2" {
		t.Fatalf("unexpected key ids: %q %q", id1.KeyID, id2.KeyID)
	}
}

func TestAuthorizeMatrix(t *testing.T) {
	store, err := Parse([]byte(tenantJSON(t, "secret-key-a1")))
	if err != nil {
		t.Fatal(err)
	}
	tenantA, err := store.Authenticate(context.Background(), "secret-key-a1")
	if err != nil {
		t.Fatal(err)
	}
	tenantB, err := store.Authenticate(context.Background(), "secret-key-b")
	if err != nil {
		t.Fatal(err)
	}
	if err := AuthorizeModel(tenantA, "mock-gpt-4o"); err != nil {
		t.Fatalf("allowed model rejected: %v", err)
	}
	err = AuthorizeModel(tenantA, "gpt-4o")
	if err == nil {
		t.Fatal("expected disallowed model error")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.HTTPStatus() != http.StatusForbidden || apiErr.ErrorCode != "model_not_allowed" {
		t.Fatalf("unexpected error: %#v", err)
	}
	if err := AuthorizeModel(tenantB, "any-model"); err != nil {
		t.Fatalf("wildcard tenant rejected: %v", err)
	}
}

func TestParseBearer(t *testing.T) {
	if got, err := ParseBearer("Bearer abc123"); err != nil || got != "abc123" {
		t.Fatalf("got %q err=%v", got, err)
	}
	for _, h := range []string{"", "abc123", "Basic abc", "Bearer ", "Bearer    "} {
		if _, err := ParseBearer(h); err == nil {
			t.Fatalf("expected error for %q", h)
		}
	}
}

func TestKeyNeverAppearsInLogs(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	store, err := Parse([]byte(tenantJSON(t, "secret-key-a1")), WithLogger(logger))
	if err != nil {
		t.Fatal(err)
	}
	const rawKey = "super-secret-key-value-12345"
	if _, err := store.Authenticate(context.Background(), rawKey); err == nil {
		t.Fatal("expected auth failure")
	}
	if _, err := store.Authenticate(context.Background(), "secret-key-a1"); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), rawKey) || strings.Contains(buf.String(), "secret-key-a1") {
		t.Fatalf("api key leaked into logs: %s", buf.String())
	}
	if !strings.Contains(buf.String(), "invalid_api_key") {
		t.Fatalf("expected auth failure log, got: %s", buf.String())
	}
	// Ensure error messages also never contain the key.
	_, err = store.Authenticate(context.Background(), rawKey)
	if err != nil && strings.Contains(err.Error(), rawKey) {
		t.Fatalf("api key leaked into error: %v", err)
	}
}

func TestParseValidation(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "missing version", body: `{"tenants":[{"id":"t","key_sha256":"` + hashKey("k") + `","allowed_models":["*"]}]}`},
		{name: "empty tenants", body: `{"version":"v1","tenants":[]}`},
		{name: "missing key", body: `{"version":"v1","tenants":[{"id":"t","allowed_models":["*"]}]}`},
		{name: "bad hash", body: `{"version":"v1","tenants":[{"id":"t","key_sha256":"xyz","allowed_models":["*"]}]}`},
		{name: "duplicate hash", body: `{"version":"v1","tenants":[{"id":"t1","key_sha256":"` + hashKey("k") + `","allowed_models":["*"]},{"id":"t2","key_sha256":"` + hashKey("k") + `","allowed_models":["*"]}]}`},
		{name: "no allowed models", body: `{"version":"v1","tenants":[{"id":"t","key_sha256":"` + hashKey("k") + `","allowed_models":[]}]}`},
		{name: "negative budget", body: `{"version":"v1","tenants":[{"id":"t","key_sha256":"` + hashKey("k") + `","allowed_models":["*"],"budget":{"daily_microdollars":-1}}]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTenantFile(t, tt.body)
			if _, err := LoadFile(path); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestLoadFromEnv(t *testing.T) {
	path := writeTenantFile(t, tenantJSON(t, "k"))
	t.Setenv(EnvTenantsPath, path)
	store, err := LoadFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Authenticate(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvTenantsPath, "")
	if _, err := LoadFromEnv(); err == nil {
		t.Fatal("expected error when env path missing")
	}
}
