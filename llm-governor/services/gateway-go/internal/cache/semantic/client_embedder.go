package semantic

import (
	"context"
	"errors"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/client"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
)

// ClientEmbedder adapts the advisory intelligence gRPC Embed call.
type ClientEmbedder struct {
	Client  *client.Client
	Timeout time.Duration
}

// Embed sends the final user text to Python over the advisory path. The text is
// never logged or stored.
func (e ClientEmbedder) Embed(ctx context.Context, text string) (Embedding, error) {
	if e.Client == nil || !e.Client.Enabled() {
		return Embedding{}, errors.New("semantic: intelligence client unavailable")
	}
	resp, err := e.Client.EmbedWithTimeout(ctx, &intelligencev1.EmbedRequest{
		Texts:     []string{text},
		Normalize: true,
	}, e.Timeout)
	if err != nil {
		return Embedding{}, err
	}
	if len(resp.GetVectors()) != 1 {
		return Embedding{}, errors.New("semantic: embed response vector count mismatch")
	}
	version := resp.GetModelVersion()
	if version == nil {
		return Embedding{}, errors.New("semantic: embed response missing model version")
	}
	return Embedding{
		Values:       append([]float32(nil), resp.GetVectors()[0].GetValues()...),
		ModelName:    version.GetName(),
		ModelVersion: version.GetVersion(),
	}, nil
}
