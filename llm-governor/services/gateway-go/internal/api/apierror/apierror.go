// Package apierror writes OpenAI-compatible JSON error envelopes.
package apierror

import (
	"encoding/json"
	"net/http"
)

// Envelope is the OpenAI-format error response body.
type Envelope struct {
	Error Body `json:"error"`
}

// Body describes an API error.
type Body struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
}

// Write writes an OpenAI-format error response.
func Write(w http.ResponseWriter, status int, message, errType, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(Envelope{
		Error: Body{
			Message: message,
			Type:    errType,
			Code:    code,
		},
	})
}

func BadRequest(w http.ResponseWriter, message, code string) {
	Write(w, http.StatusBadRequest, message, "invalid_request_error", code)
}

func NotFound(w http.ResponseWriter) {
	Write(w, http.StatusNotFound, "route not found", "invalid_request_error", "not_found")
}

func MethodNotAllowed(w http.ResponseWriter) {
	Write(w, http.StatusMethodNotAllowed, "method not allowed", "invalid_request_error", "method_not_allowed")
}

func PayloadTooLarge(w http.ResponseWriter) {
	Write(w, http.StatusRequestEntityTooLarge, "request body too large", "invalid_request_error", "payload_too_large")
}

func Internal(w http.ResponseWriter) {
	Write(w, http.StatusInternalServerError, "internal server error", "server_error", "internal_error")
}

func NotImplemented(w http.ResponseWriter, message string) {
	Write(w, http.StatusNotImplemented, message, "server_error", "not_implemented")
}
