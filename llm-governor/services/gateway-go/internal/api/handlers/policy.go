package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
)

// PolicyEvaluate returns a handler for the authenticated policy dry-run
// endpoint. It returns routing decisions and cost estimates without calling a
// provider or reserving budget.
func PolicyEvaluate(pipe *pipeline.Pipeline) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if pipe == nil {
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
		var req ChatCompletionRequest
		if err := json.Unmarshal(body, &req); err != nil {
			apierror.BadRequest(w, "invalid JSON body", "invalid_json")
			return
		}
		if err := validateChatRequest(&req); err != nil {
			apierror.BadRequest(w, err.Error(), "invalid_request")
			return
		}
		facts := metadata.RequestFacts{
			Model:        req.Model,
			Stream:       req.Stream,
			MaxTokens:    req.MaxTokens,
			MessageCount: len(req.Messages),
		}
		ctx := pipeline.WithRequestContext(r.Context(), r, facts)
		evaluation, err := pipe.Evaluate(ctx, toProviderRequest(&req))
		if err != nil {
			WriteProviderError(w, err, nil)
			return
		}
		writeJSON(w, http.StatusOK, evaluation)
	}
}
