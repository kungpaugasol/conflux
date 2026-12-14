package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
)

// CacheAdmin is the admin-scope surface for cache invalidation and metadata.
type CacheAdmin interface {
	InvalidateCache(ctx context.Context, tenantID string, scope invalidation.Scope, target string) (string, error)
	CacheStats(tenantID string) metrics.CacheStats
}

// CacheInvalidateRequest is the POST /admin/cache/invalidate body.
type CacheInvalidateRequest struct {
	Tenant        string `json:"tenant"`
	Scope         string `json:"scope"`
	Target        string `json:"target,omitempty"`
	Model         string `json:"model,omitempty"`
	PolicyVersion string `json:"policy_version,omitempty"`
}

// CacheInvalidateResponse is returned after a successful epoch bump.
type CacheInvalidateResponse struct {
	Tenant string `json:"tenant"`
	Scope  string `json:"scope"`
	Target string `json:"target,omitempty"`
	Epoch  string `json:"epoch"`
}

// CacheInvalidate bumps a tenant cache epoch for the requested scope.
func CacheInvalidate(admin CacheAdmin) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if admin == nil {
			apierror.NotFound(w)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				apierror.PayloadTooLarge(w)
				return
			}
			apierror.BadRequest(w, "failed to read request body", "invalid_body")
			return
		}
		var req CacheInvalidateRequest
		if err := json.Unmarshal(body, &req); err != nil {
			apierror.BadRequest(w, "invalid JSON body", "invalid_json")
			return
		}
		req.Tenant = strings.TrimSpace(req.Tenant)
		if req.Tenant == "" {
			apierror.BadRequest(w, "tenant is required", "invalid_request")
			return
		}
		scope, err := invalidation.ParseScope(req.Scope)
		if err != nil {
			apierror.BadRequest(w, "scope must be one of all, model, policy_version", "invalid_request")
			return
		}
		target := strings.TrimSpace(req.Target)
		if target == "" {
			switch scope {
			case invalidation.ScopeModel:
				target = strings.TrimSpace(req.Model)
			case invalidation.ScopePolicyVersion:
				target = strings.TrimSpace(req.PolicyVersion)
			}
		}
		if scope == invalidation.ScopeModel && target == "" {
			apierror.BadRequest(w, "model is required for scope=model", "invalid_request")
			return
		}
		epoch, err := admin.InvalidateCache(r.Context(), req.Tenant, scope, target)
		if err != nil {
			if errors.Is(err, invalidation.ErrTenantRequired) || errors.Is(err, invalidation.ErrUnknownScope) || errors.Is(err, invalidation.ErrTargetRequired) {
				apierror.BadRequest(w, err.Error(), "invalid_request")
				return
			}
			apierror.Write(w, http.StatusServiceUnavailable, "cache invalidation failed", "server_error", "cache_invalidation_failed")
			return
		}
		writeJSON(w, http.StatusOK, CacheInvalidateResponse{
			Tenant: req.Tenant, Scope: string(scope), Target: target, Epoch: epoch,
		})
	}
}

// CacheStats serves GET /admin/cache/stats?tenant=.
func CacheStats(admin CacheAdmin) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if admin == nil {
			apierror.NotFound(w)
			return
		}
		tenant := strings.TrimSpace(r.URL.Query().Get("tenant"))
		if tenant == "" {
			apierror.BadRequest(w, "tenant query parameter is required", "invalid_request")
			return
		}
		writeJSON(w, http.StatusOK, admin.CacheStats(tenant))
	}
}
