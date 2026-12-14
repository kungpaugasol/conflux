package handlers

import "net/http"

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
