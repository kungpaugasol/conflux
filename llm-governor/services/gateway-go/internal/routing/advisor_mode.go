package routing

import (
	"fmt"
	"os"
	"strings"
)

// EnvAdvisorMode names the environment variable controlling advisory routing.
const EnvAdvisorMode = "ADVISOR_MODE"

// AdvisorMode controls whether the advisory model may affect served routing.
type AdvisorMode string

const (
	AdvisorModeOff    AdvisorMode = "off"
	AdvisorModeShadow AdvisorMode = "shadow"
	AdvisorModeActive AdvisorMode = "active"
)

// ParseAdvisorMode validates an advisor mode string; empty defaults to off.
func ParseAdvisorMode(raw string) (AdvisorMode, error) {
	mode := AdvisorMode(strings.ToLower(strings.TrimSpace(raw)))
	if mode == "" {
		return AdvisorModeOff, nil
	}
	switch mode {
	case AdvisorModeOff, AdvisorModeShadow, AdvisorModeActive:
		return mode, nil
	default:
		return "", fmt.Errorf("routing: invalid %s %q: must be off, shadow, or active", EnvAdvisorMode, raw)
	}
}

// AdvisorModeFromEnv loads ADVISOR_MODE, defaulting to off.
func AdvisorModeFromEnv() (AdvisorMode, error) {
	mode, ok := os.LookupEnv(EnvAdvisorMode)
	if !ok {
		return AdvisorModeOff, nil
	}
	return ParseAdvisorMode(mode)
}
