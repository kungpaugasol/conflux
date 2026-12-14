package handlers

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
)

// Checker reports whether a dependency is ready.
type Checker func(context.Context) error

// Healthz is the liveness handler and has no dependencies.
func Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Readyz returns a readiness handler that runs the supplied checkers.
func Readyz(checkers []Checker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for _, check := range checkers {
			if check == nil {
				continue
			}
			if err := check(r.Context()); err != nil {
				apierror.Write(w, http.StatusServiceUnavailable, "service not ready", "server_error", "not_ready")
				return
			}
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
