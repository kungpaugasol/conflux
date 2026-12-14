package handlers

import (
	"net/http"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
)

// Model is one entry in the OpenAI-compatible models list.
type Model struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
}

// ModelsResponse is the OpenAI-compatible model list envelope.
type ModelsResponse struct {
	Object string  `json:"object"`
	Data   []Model `json:"data"`
}

var mockModels = []Model{
	{ID: "mock-gpt-4o", Object: "model", Created: 1700000000, OwnedBy: "llm-governor"},
	{ID: "mock-gpt-4o-mini", Object: "model", Created: 1700000000, OwnedBy: "llm-governor"},
}

// Models returns the static mock model list.
func Models(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, ModelsResponse{Object: "list", Data: mockModels})
}

// ModelsWithRegistry returns the model list derived from the model-to-provider map.
func ModelsWithRegistry(reg *registry.Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if reg == nil {
			Models(w, nil)
			return
		}
		names := reg.Models()
		models := make([]Model, 0, len(names))
		for _, name := range names {
			models = append(models, Model{ID: name, Object: "model", Created: 1700000000, OwnedBy: "llm-governor"})
		}
		writeJSON(w, http.StatusOK, ModelsResponse{Object: "list", Data: models})
	}
}
