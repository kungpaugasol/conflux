package engine

import (
	"context"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// Attempt is one governed execution target selected by a GovernanceHook.
type Attempt interface {
	Model() string
	// Next records a pre-commit failure and returns the next fallback attempt
	// when retry is permitted. When ok is true the previous attempt has been
	// finalized and next is already reserved.
	Next(ctx context.Context, err error) (next Attempt, ok bool, retryErr error)
	// Settle finalizes the attempt with actual or reserved usage. It is
	// idempotent and called exactly once on normal paths.
	Settle(usage interfaces.Usage, err error, clientClosed bool)
	// Release frees resources if execution never settled. It is idempotent.
	Release()
}

// GovernanceHook is an optional pre-execute extension used by the governance
// pipeline for routing, reservation, settlement, and pre-commit retry.
type GovernanceHook interface {
	Begin(ctx context.Context, req *interfaces.Request) (Attempt, error)
}
