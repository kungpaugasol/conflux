package securitytest_test

import (
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/securitytest"
)

func TestSecuritySuite(t *testing.T) {
	for _, tc := range securitytest.Cases() {
		tc := tc
		t.Run(tc.Name, func(t *testing.T) {
			tc.Run(t)
		})
	}
}
