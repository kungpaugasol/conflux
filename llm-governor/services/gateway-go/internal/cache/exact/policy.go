package exact

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// CacheHeader is the per-request cache control header.
const CacheHeader = "X-Governor-Cache"

// LookupMode is the normalized cache header directive.
type LookupMode string

const (
	ModeNormal  LookupMode = ""
	ModeBypass  LookupMode = "bypass"
	ModeRefresh LookupMode = "refresh"
)

// TenantPolicy is the per-tenant cacheability configuration.
type TenantPolicy struct {
	Enabled          bool
	NonDeterministic bool
	AllowTools       bool
	TTL              time.Duration
}

// Decision is the result of evaluating cacheability for one request.
type Decision struct {
	Cacheable bool
	Lookup    bool
	Populate  bool
	Bypass    bool
	Refresh   bool
	TTL       time.Duration
	Reason    string
}

// ParseHeader parses X-Governor-Cache. Unknown values behave as normal.
func ParseHeader(raw string) LookupMode {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "bypass":
		return ModeBypass
	case "refresh":
		return ModeRefresh
	default:
		return ModeNormal
	}
}

// Evaluate applies the cacheability policy for a request.
func Evaluate(req *interfaces.Request, tenant TenantPolicy, header string, defaultTTL time.Duration, maxEntryBytes int) Decision {
	if !tenant.Enabled {
		return Decision{Reason: "tenant_cache_disabled"}
	}
	mode := ParseHeader(header)
	if mode == ModeBypass {
		return Decision{Bypass: true, Reason: "header_bypass"}
	}
	temperature, hasTemperature, ok := effectiveTemperature(req)
	if !ok {
		return Decision{Reason: "invalid_temperature"}
	}
	if !(hasTemperature && temperature == 0) && !tenant.NonDeterministic {
		return Decision{Reason: "nondeterministic"}
	}
	if HasToolsOrFunctions(req) && !tenant.AllowTools {
		return Decision{Reason: "tools_present"}
	}
	if exceededN(req) {
		return Decision{Reason: "n_gt_1"}
	}
	ttl := defaultTTL
	if tenant.TTL > 0 {
		ttl = tenant.TTL
	}
	if ttl <= 0 {
		return Decision{Reason: "invalid_ttl"}
	}
	if maxEntryBytes == 0 {
		return Decision{Reason: "invalid_max_entry_bytes"}
	}
	if mode == ModeRefresh {
		return Decision{Cacheable: true, Lookup: false, Populate: true, Refresh: true, TTL: ttl, Reason: "header_refresh"}
	}
	return Decision{Cacheable: true, Lookup: true, Populate: true, TTL: ttl, Reason: "cacheable"}
}

// CacheableFinish reports whether a completion finish reason is cacheable.
// Errors, truncation and content filtering are never cached.
func CacheableFinish(finishReason string) bool {
	switch strings.ToLower(strings.TrimSpace(finishReason)) {
	case "length", "max_tokens", "content_filter", "error", "cancelled", "canceled":
		return false
	default:
		return true
	}
}

// HasToolsOrFunctions reports whether the request carries tools or function
// calls. Empty arrays/objects/null are treated as absent.
func HasToolsOrFunctions(req *interfaces.Request) bool {
	if req == nil {
		return false
	}
	for _, key := range []string{"tools", "functions", "tool_choice", "function_call", "tool_calls"} {
		if raw, ok := req.Raw[key]; ok && hasNonEmptyJSON(raw) {
			return true
		}
	}
	for _, message := range req.Messages {
		if message.Role == "tool" {
			return true
		}
		for _, key := range []string{"tool_calls", "function_call", "tool_call_id"} {
			if raw, ok := message.Extra[key]; ok && hasNonEmptyJSON(raw) {
				return true
			}
		}
	}
	return false
}

func effectiveTemperature(req *interfaces.Request) (float64, bool, bool) {
	if req == nil {
		return 0, false, true
	}
	if req.Params.Temperature != nil {
		return *req.Params.Temperature, true, true
	}
	raw, ok := req.Raw["temperature"]
	if !ok || len(raw) == 0 {
		return 0, false, true
	}
	value, err := decodeJSONStrict(raw)
	if err != nil {
		return 0, false, false
	}
	switch typed := value.(type) {
	case json.Number:
		parsed, err := typed.Float64()
		if err != nil {
			return 0, false, false
		}
		return parsed, true, true
	case float64:
		return typed, true, true
	case nil:
		return 0, false, true
	default:
		return 0, false, false
	}
}

func exceededN(req *interfaces.Request) bool {
	if req == nil {
		return false
	}
	raw, ok := req.Raw["n"]
	if !ok || len(raw) == 0 {
		return false
	}
	value, err := decodeJSONStrict(raw)
	if err != nil {
		return true
	}
	switch typed := value.(type) {
	case nil:
		return false
	case json.Number:
		parsed, err := typed.Float64()
		if err != nil {
			return true
		}
		return parsed > 1
	case float64:
		return typed > 1
	default:
		return true
	}
}

func hasNonEmptyJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	if bytes.Equal(trimmed, []byte("[]")) || bytes.Equal(trimmed, []byte("{}")) {
		return false
	}
	value, err := decodeJSONStrict(trimmed)
	if err != nil {
		return true
	}
	switch typed := value.(type) {
	case nil:
		return false
	case []any:
		return len(typed) > 0
	case map[string]any:
		return len(typed) > 0
	case string:
		return strings.TrimSpace(typed) != ""
	default:
		return true
	}
}
