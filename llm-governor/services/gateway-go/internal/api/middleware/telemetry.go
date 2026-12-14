package middleware

import (
	"errors"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
)

var errHTTPErrorStatus = errors.New("http error status")

// Telemetry starts a root span per request, carries request-scoped metric
// state, and records request/overhead latency metrics. It adds no work on the
// hot path when both tracer and telemetry are nil.
func Telemetry(tracer *traces.Tracer, tel *metrics.Telemetry) func(http.Handler) http.Handler {
	if tracer == nil && tel == nil {
		return func(next http.Handler) http.Handler { return next }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			var rootSpan trace.Span
			if tracer != nil {
				requestID := RequestIDFromContext(ctx)
				ctx, rootSpan = tracer.StartRoot(ctx, "http.request",
					traces.AttrRequestID.String(requestID),
					attribute.String("http.method", r.Method),
					attribute.String("http.route", r.URL.Path),
				)
			}
			if tel != nil {
				ctx, _ = metrics.WithRequestState(ctx)
			}
			start := time.Now()
			rw := &statusWriter{ResponseWriter: w}
			next.ServeHTTP(rw, r.WithContext(ctx))
			duration := time.Since(start)
			status := rw.statusCode()
			if tel != nil {
				tel.RecordRequest(ctx, status, duration)
			}
			if rootSpan != nil {
				rootSpan.SetAttributes(attribute.Int("http.response.status_code", status))
				if status >= 400 {
					traces.End(rootSpan, errHTTPErrorStatus)
				} else {
					traces.End(rootSpan, nil)
				}
			}
		})
	}
}
