package middleware

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
)

// AdminKeyHeader is an alternative header for admin-scope credentials.
const AdminKeyHeader = "X-Admin-Key"

// AdminAuthenticator verifies admin-scope credentials independently from
// tenant API keys.
type AdminAuthenticator struct {
	digests [][32]byte
}

// NewAdminAuthenticator builds an authenticator from SHA-256 key digests.
func NewAdminAuthenticator(digests [][32]byte) *AdminAuthenticator {
	copied := make([][32]byte, len(digests))
	copy(copied, digests)
	return &AdminAuthenticator{digests: copied}
}

// Enabled reports whether at least one admin key is configured.
func (a *AdminAuthenticator) Enabled() bool {
	return a != nil && len(a.digests) > 0
}

// Authorize reports whether r carries a valid admin-scope key.
func (a *AdminAuthenticator) Authorize(r *http.Request) bool {
	if !a.Enabled() || r == nil {
		return false
	}
	key := adminKeyFromRequest(r)
	if key == "" {
		return false
	}
	digest := sha256.Sum256([]byte(key))
	matched := false
	for i := range a.digests {
		if subtle.ConstantTimeCompare(a.digests[i][:], digest[:]) == 1 {
			matched = true
		}
	}
	return matched
}

func adminKeyFromRequest(r *http.Request) string {
	if raw := strings.TrimSpace(r.Header.Get("Authorization")); raw != "" {
		const prefix = "Bearer "
		if len(raw) > len(prefix) && strings.EqualFold(raw[:len(prefix)], prefix) {
			return strings.TrimSpace(raw[len(prefix):])
		}
	}
	return strings.TrimSpace(r.Header.Get(AdminKeyHeader))
}

// Middleware rejects requests without a valid admin-scope key.
func (a *AdminAuthenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !a.Enabled() {
			apierror.Write(w, http.StatusForbidden, "admin api is disabled", "invalid_request_error", "admin_disabled")
			return
		}
		if !a.Authorize(r) {
			apierror.Write(w, http.StatusUnauthorized, "invalid admin api key", "invalid_request_error", "invalid_api_key")
			return
		}
		next.ServeHTTP(w, r)
	})
}
