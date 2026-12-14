package handlers

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

const statusClientClosedRequest = 499

// WriteProviderError maps a provider or governance failure to an OpenAI error
// envelope.
func WriteProviderError(w http.ResponseWriter, err error, logger *slog.Logger) {
	var governanceErr interface {
		HTTPStatus() int
		Type() string
		Code() string
	}
	if errors.As(err, &governanceErr) {
		status := governanceErr.HTTPStatus()
		if status == 0 {
			status = http.StatusInternalServerError
		}
		var retryAfter interface{ RetryAfterSeconds() int }
		if errors.As(err, &retryAfter) {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter.RetryAfterSeconds()))
		}
		if logger != nil {
			logger.Warn("governance request rejected", "status", status, "code", governanceErr.Code())
		}
		apierror.Write(w, status, err.Error(), governanceErr.Type(), governanceErr.Code())
		return
	}
	if errors.Is(err, engine.ErrQueueTimeout) {
		if logger != nil {
			logger.Warn("request rejected: queue wait timeout exceeded", "status", http.StatusTooManyRequests)
		}
		apierror.Write(w, http.StatusTooManyRequests, "queue wait timeout exceeded", "rate_limit_error", "queue_timeout")
		return
	}
	pe := interfaces.NormalizeError(nil, err)
	status, message, errType, code := providerErrorDetails(pe)
	if logger != nil {
		logger.Warn("provider request failed",
			"kind", pe.Kind,
			"status", status,
			"retryable", pe.Retryable,
			"message", message,
		)
	}
	apierror.Write(w, status, message, errType, code)
}

func providerErrorDetails(err error) (status int, message, errType, code string) {
	if errors.Is(err, engine.ErrQueueTimeout) {
		return http.StatusTooManyRequests, "queue wait timeout exceeded", "rate_limit_error", "queue_timeout"
	}
	var pe *interfaces.ProviderError
	if errors.As(err, &pe) && pe != nil {
		switch pe.Kind {
		case interfaces.ErrorTimeout:
			return http.StatusGatewayTimeout, fallbackMessage(pe.Message, "upstream request timed out"), "server_error", "upstream_timeout"
		case interfaces.ErrorCanceled:
			return statusClientClosedRequest, fallbackMessage(pe.Message, "request canceled"), "server_error", "request_canceled"
		case interfaces.ErrorUpstream4xx:
			status := pe.Status
			if status < 400 || status >= 500 {
				status = http.StatusBadRequest
			}
			return status, fallbackMessage(pe.Message, "upstream rejected request"), "invalid_request_error", "upstream_error"
		case interfaces.ErrorUpstream5xx:
			return http.StatusBadGateway, fallbackMessage(pe.Message, "upstream request failed"), "server_error", "upstream_error"
		case interfaces.ErrorRateLimited:
			return http.StatusTooManyRequests, fallbackMessage(pe.Message, "upstream rate limit exceeded"), "rate_limit_error", "rate_limit_exceeded"
		case interfaces.ErrorNetwork:
			return http.StatusBadGateway, fallbackMessage(pe.Message, "upstream network error"), "server_error", "upstream_network_error"
		default:
			return http.StatusBadGateway, fallbackMessage(pe.Message, "upstream request failed"), "server_error", "upstream_error"
		}
	}
	msg := "upstream request failed"
	if err != nil && err.Error() != "" {
		msg = err.Error()
	}
	return http.StatusBadGateway, msg, "server_error", "upstream_error"
}

func fallbackMessage(message, fallback string) string {
	if message == "" {
		return fallback
	}
	return message
}
