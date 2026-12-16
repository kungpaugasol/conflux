// Package authorization authenticates API keys and authorizes model access
// against a static, file-backed tenant registry.
package authorization

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
)

// EnvTenantsPath names the environment variable holding the tenant config path.
const EnvTenantsPath = "CONFIG_TENANTS_PATH"

// RateLimits describes request and token rate limits for a tenant.
type RateLimits struct {
	RequestsPerSecond float64 `json:"requests_per_second"`
	Burst             int     `json:"burst"`
	TokensPerMinute   int     `json:"tokens_per_minute"`
}

// BudgetLimits describes monetary limits in integer micro-dollars.
type BudgetLimits struct {
	DailyMicros      int64 `json:"daily_microdollars"`
	MonthlyMicros    int64 `json:"monthly_microdollars"`
	PerRequestMicros int64 `json:"per_request_microdollars"`
}

// CacheSettings is the per-tenant cacheability configuration.
type CacheSettings struct {
	Configured        bool
	Enabled           bool
	NonDeterministic  bool
	AllowTools        bool
	TTLSeconds        int
	SemanticEnabled   bool
	SemanticThreshold float64
}

// Tenant is the validated policy record for a tenant.
type Tenant struct {
	ID            string
	AllowedModels []string
	RateLimit     RateLimits
	Budget        BudgetLimits
	Cache         CacheSettings
}

// Identity is the authenticated caller context.
type Identity struct {
	TenantID string
	KeyID    string
	Tenant   Tenant
	Scopes   []string
}

// HasScope reports whether the identity may perform an operation. Keys without
// configured scopes retain legacy wildcard access.
func HasScope(identity Identity, scope string) bool {
	if len(identity.Scopes) == 0 {
		return true
	}
	for _, granted := range identity.Scopes {
		if granted == "*" || granted == scope {
			return true
		}
		if strings.HasSuffix(granted, ":*") && strings.HasPrefix(scope, strings.TrimSuffix(granted, "*")) {
			return true
		}
	}
	return false
}

// ScopeError returns an OpenAI-envelope forbidden error for missing scope.
func ScopeError(scope string) *APIError {
	return &APIError{
		Status:    http.StatusForbidden,
		ErrType:   "invalid_request_error",
		ErrorCode: "insufficient_scope",
		Message:   fmt.Sprintf("api key lacks required scope %q", scope),
	}
}

// APIError is a typed authorization failure mapped to an OpenAI envelope.
type APIError struct {
	Status    int
	ErrType   string
	ErrorCode string
	Message   string
	Err       error
}

func (e *APIError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return e.Message
}

func (e *APIError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// HTTPStatus returns the HTTP status code for the error.
func (e *APIError) HTTPStatus() int {
	if e == nil || e.Status == 0 {
		return http.StatusInternalServerError
	}
	return e.Status
}

// Code returns the OpenAI error code.
func (e *APIError) Code() string {
	if e == nil {
		return ""
	}
	return e.ErrorCode
}

// Type returns the OpenAI error type.
func (e *APIError) Type() string {
	if e == nil {
		return ""
	}
	return e.ErrType
}

var (
	// ErrInvalidAPIKey indicates a missing or unknown API key.
	ErrInvalidAPIKey = errors.New("invalid api key")
	// ErrModelNotAllowed indicates the key is valid but the model is forbidden.
	ErrModelNotAllowed = errors.New("model not allowed")
)

// TenantStore authenticates callers and resolves tenant policy.
type TenantStore interface {
	Authenticate(ctx context.Context, apiKey string) (Identity, error)
}

// AuthorizeModel enforces the tenant model allow-list.
func AuthorizeModel(identity Identity, model string) error {
	for _, allowed := range identity.Tenant.AllowedModels {
		if allowed == "*" || allowed == model {
			return nil
		}
	}
	return &APIError{
		Status:    http.StatusForbidden,
		ErrType:   "invalid_request_error",
		ErrorCode: "model_not_allowed",
		Message:   fmt.Sprintf("model %q is not allowed for this key", model),
		Err:       ErrModelNotAllowed,
	}
}

// ParseBearer extracts the API key from an Authorization header.
func ParseBearer(header string) (string, error) {
	const prefix = "Bearer "
	header = strings.TrimSpace(header)
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", invalidAPIKeyError()
	}
	key := strings.TrimSpace(header[len(prefix):])
	if key == "" {
		return "", invalidAPIKeyError()
	}
	return key, nil
}

func invalidAPIKeyError() *APIError {
	return &APIError{
		Status:    http.StatusUnauthorized,
		ErrType:   "invalid_request_error",
		ErrorCode: "invalid_api_key",
		Message:   "invalid api key",
		Err:       ErrInvalidAPIKey,
	}
}

type keyEntry struct {
	id     string
	digest [32]byte
	tenant *Tenant
	scopes []string
}

type fileConfig struct {
	Version string       `json:"version"`
	Tenants []fileTenant `json:"tenants"`
}

type fileTenant struct {
	ID                     string        `json:"id"`
	KeySHA256              string        `json:"key_sha256"`
	Keys                   []fileKey     `json:"keys"`
	AllowedModels          []string      `json:"allowed_models"`
	RateLimit              RateLimits    `json:"rate_limit"`
	Budget                 BudgetLimits  `json:"budget"`
	Cache                  *fileCache    `json:"cache"`
	CacheEnabled           *bool         `json:"cache_enabled"`
	CacheNonDeterministic  *bool         `json:"cache_nondeterministic"`
	CacheTools             *bool         `json:"cache_tools"`
	CacheAllowTools        *bool         `json:"cache_allow_tools"`
	CacheTTLSeconds        *int          `json:"cache_ttl_seconds"`
	CacheSemanticEnabled   *bool         `json:"cache_semantic_enabled"`
	CacheSemanticThreshold *float64      `json:"cache_semantic_threshold"`
	SemanticCache          *fileSemantic `json:"semantic_cache"`
	SemanticCacheEnabled   *bool         `json:"semantic_cache_enabled"`
	SemanticCacheThreshold *float64      `json:"semantic_cache_threshold"`
}

type fileCache struct {
	Enabled          *bool         `json:"enabled"`
	NonDeterministic *bool         `json:"nondeterministic"`
	AllowTools       *bool         `json:"allow_tools"`
	Tools            *bool         `json:"tools"`
	TTLSeconds       *int          `json:"ttl_seconds"`
	Semantic         *fileSemantic `json:"semantic"`
	SemanticCache    *fileSemantic `json:"semantic_cache"`
}

type fileSemantic struct {
	Enabled   *bool    `json:"enabled"`
	Threshold *float64 `json:"threshold"`
}

type fileKey struct {
	ID     string   `json:"id"`
	SHA256 string   `json:"sha256"`
	Scopes []string `json:"scopes"`
}

type options struct {
	logger *slog.Logger
}

// Option configures LoadFile and LoadFromEnv.
type Option func(*options)

// WithLogger sets the logger used for authentication failure events.
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) { o.logger = logger }
}

// StaticStore is an in-memory tenant registry backed by a JSON file.
type StaticStore struct {
	entries []keyEntry
	tenants map[string]Tenant
	version string
	logger  *slog.Logger
}

// Version returns the tenant policy version string.
func (s *StaticStore) Version() string {
	if s == nil {
		return ""
	}
	return s.version
}

// Authenticate verifies an API key by scanning all stored SHA-256 digests with
// constant-time comparison. Only key hashes are retained in memory.
func (s *StaticStore) Authenticate(_ context.Context, apiKey string) (Identity, error) {
	if s == nil || apiKey == "" {
		s.logAuthFailure("missing_api_key")
		return Identity{}, invalidAPIKeyError()
	}
	digest := sha256.Sum256([]byte(apiKey))
	var matched *keyEntry
	for i := range s.entries {
		if subtle.ConstantTimeCompare(s.entries[i].digest[:], digest[:]) == 1 {
			matched = &s.entries[i]
		}
	}
	if matched == nil {
		s.logAuthFailure("invalid_api_key")
		return Identity{}, invalidAPIKeyError()
	}
	tenant := *matched.tenant
	tenant.AllowedModels = append([]string(nil), tenant.AllowedModels...)
	return Identity{
		TenantID: tenant.ID,
		KeyID:    matched.id,
		Tenant:   tenant,
		Scopes:   append([]string(nil), matched.scopes...),
	}, nil
}

// Tenants returns all tenants sorted by ID with copied model lists.
func (s *StaticStore) Tenants() []Tenant {
	if s == nil {
		return nil
	}
	tenants := make([]Tenant, 0, len(s.tenants))
	for _, tenant := range s.tenants {
		copyTenant := tenant
		copyTenant.AllowedModels = append([]string(nil), tenant.AllowedModels...)
		tenants = append(tenants, copyTenant)
	}
	sort.Slice(tenants, func(i, j int) bool { return tenants[i].ID < tenants[j].ID })
	return tenants
}

// GetTenant returns the tenant policy by ID.
func (s *StaticStore) GetTenant(tenantID string) (Tenant, bool) {
	if s == nil {
		return Tenant{}, false
	}
	tenant, ok := s.tenants[tenantID]
	if !ok {
		return Tenant{}, false
	}
	tenant.AllowedModels = append([]string(nil), tenant.AllowedModels...)
	return tenant, true
}

func (s *StaticStore) logAuthFailure(reason string) {
	if s == nil || s.logger == nil {
		return
	}
	s.logger.Warn("request authentication failed", "reason", reason)
}

// LoadFromEnv loads the tenant registry from CONFIG_TENANTS_PATH.
func LoadFromEnv(opts ...Option) (*StaticStore, error) {
	path := strings.TrimSpace(os.Getenv(EnvTenantsPath))
	if path == "" {
		return nil, fmt.Errorf("authorization: %s is not set", EnvTenantsPath)
	}
	return LoadFile(path, opts...)
}

// LoadFile loads and validates the tenant registry from a JSON file.
func LoadFile(path string, opts ...Option) (*StaticStore, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("authorization: read tenant config: %w", err)
	}
	return Parse(data, opts...)
}

// Parse decodes and validates a tenant registry JSON document.
func Parse(data []byte, opts ...Option) (*StaticStore, error) {
	var cfg options
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	var decoded fileConfig
	if err := json.Unmarshal(data, &decoded); err != nil {
		return nil, fmt.Errorf("authorization: parse tenant config: %w", err)
	}
	if strings.TrimSpace(decoded.Version) == "" {
		return nil, fmt.Errorf("authorization: tenant config version must not be empty")
	}
	if len(decoded.Tenants) == 0 {
		return nil, fmt.Errorf("authorization: at least one tenant is required")
	}

	store := &StaticStore{
		tenants: make(map[string]Tenant, len(decoded.Tenants)),
		version: strings.TrimSpace(decoded.Version),
		logger:  cfg.logger,
	}
	seenKeys := make(map[[32]byte]struct{})
	seenKeyIDs := make(map[string]struct{})
	for i, ft := range decoded.Tenants {
		tenant, err := validateTenant(i, ft)
		if err != nil {
			return nil, err
		}
		if _, exists := store.tenants[tenant.ID]; exists {
			return nil, fmt.Errorf("authorization: duplicate tenant id %q", tenant.ID)
		}
		store.tenants[tenant.ID] = tenant

		keys := make([]fileKey, 0, len(ft.Keys)+1)
		if strings.TrimSpace(ft.KeySHA256) != "" {
			keys = append(keys, fileKey{SHA256: ft.KeySHA256})
		}
		keys = append(keys, ft.Keys...)
		if len(keys) == 0 {
			return nil, fmt.Errorf("authorization: tenant %q must define at least one key hash", tenant.ID)
		}
		for _, fk := range keys {
			digest, hexHash, err := parseKeyHash(fk.SHA256)
			if err != nil {
				return nil, fmt.Errorf("authorization: tenant %q: %w", tenant.ID, err)
			}
			if _, exists := seenKeys[digest]; exists {
				return nil, fmt.Errorf("authorization: duplicate key hash for tenant %q", tenant.ID)
			}
			seenKeys[digest] = struct{}{}
			keyID := strings.TrimSpace(fk.ID)
			if keyID == "" {
				keyID = hexHash[:12]
			}
			if _, exists := seenKeyIDs[keyID]; exists {
				return nil, fmt.Errorf("authorization: duplicate key id %q", keyID)
			}
			seenKeyIDs[keyID] = struct{}{}
			tenantCopy := tenant
			tenantCopy.AllowedModels = append([]string(nil), tenant.AllowedModels...)
			scopes := make([]string, 0, len(fk.Scopes))
			for _, scope := range fk.Scopes {
				scope = strings.TrimSpace(scope)
				if scope != "" {
					scopes = append(scopes, scope)
				}
			}
			store.entries = append(store.entries, keyEntry{
				id:     keyID,
				digest: digest,
				tenant: &tenantCopy,
				scopes: scopes,
			})
		}
	}
	return store, nil
}

func validateTenant(index int, ft fileTenant) (Tenant, error) {
	id := strings.TrimSpace(ft.ID)
	if id == "" {
		return Tenant{}, fmt.Errorf("authorization: tenants[%d] id must not be empty", index)
	}
	if len(ft.AllowedModels) == 0 {
		return Tenant{}, fmt.Errorf("authorization: tenant %q must allow at least one model", id)
	}
	allowed := make([]string, 0, len(ft.AllowedModels))
	seen := make(map[string]struct{}, len(ft.AllowedModels))
	for _, model := range ft.AllowedModels {
		model = strings.TrimSpace(model)
		if model == "" {
			return Tenant{}, fmt.Errorf("authorization: tenant %q has an empty allowed model", id)
		}
		if _, ok := seen[model]; ok {
			continue
		}
		seen[model] = struct{}{}
		allowed = append(allowed, model)
	}
	if ft.RateLimit.RequestsPerSecond < 0 {
		return Tenant{}, fmt.Errorf("authorization: tenant %q requests_per_second must be non-negative", id)
	}
	if ft.RateLimit.Burst < 0 {
		return Tenant{}, fmt.Errorf("authorization: tenant %q burst must be non-negative", id)
	}
	if ft.RateLimit.TokensPerMinute < 0 {
		return Tenant{}, fmt.Errorf("authorization: tenant %q tokens_per_minute must be non-negative", id)
	}
	if ft.Budget.DailyMicros < 0 || ft.Budget.MonthlyMicros < 0 || ft.Budget.PerRequestMicros < 0 {
		return Tenant{}, fmt.Errorf("authorization: tenant %q budget limits must be non-negative", id)
	}
	cacheCfg, err := resolveCacheSettings(ft)
	if err != nil {
		return Tenant{}, fmt.Errorf("authorization: tenant %q: %w", id, err)
	}
	return Tenant{
		ID:            id,
		AllowedModels: allowed,
		RateLimit:     ft.RateLimit,
		Budget:        ft.Budget,
		Cache:         cacheCfg,
	}, nil
}

func parseKeyHash(raw string) ([32]byte, string, error) {
	var digest [32]byte
	hexHash := strings.ToLower(strings.TrimSpace(raw))
	if hexHash == "" {
		return digest, "", fmt.Errorf("key hash must not be empty")
	}
	decoded, err := hex.DecodeString(hexHash)
	if err != nil || len(decoded) != sha256.Size {
		return digest, "", fmt.Errorf("key hash must be a 64-character hex SHA-256 digest")
	}
	copy(digest[:], decoded)
	return digest, hexHash, nil
}

func resolveCacheSettings(ft fileTenant) (CacheSettings, error) {
	settings := CacheSettings{Configured: true, Enabled: true}
	nested := ft.Cache
	if nested == nil {
		nested = &fileCache{}
	}
	semantic := nested.Semantic
	if semantic == nil {
		semantic = &fileSemantic{}
	}
	if value := firstBoolPtr(ft.CacheEnabled, nested.Enabled); value != nil {
		settings.Enabled = *value
	}
	if value := firstBoolPtr(ft.CacheNonDeterministic, nested.NonDeterministic); value != nil {
		settings.NonDeterministic = *value
	}
	if value := firstBoolPtr(ft.CacheTools, ft.CacheAllowTools, nested.AllowTools, nested.Tools); value != nil {
		settings.AllowTools = *value
	}
	ttl := firstIntPtr(ft.CacheTTLSeconds, nested.TTLSeconds)
	if ttl != nil {
		if *ttl < 0 {
			return CacheSettings{}, fmt.Errorf("cache_ttl_seconds must be non-negative")
		}
		settings.TTLSeconds = *ttl
	}
	topSemantic := ft.SemanticCache
	if topSemantic == nil {
		topSemantic = &fileSemantic{}
	}
	nestedSemantic := nested.SemanticCache
	if nestedSemantic == nil {
		nestedSemantic = &fileSemantic{}
	}
	if value := firstBoolPtr(
		ft.CacheSemanticEnabled, ft.SemanticCacheEnabled,
		semantic.Enabled, topSemantic.Enabled,
		nestedSemantic.Enabled,
	); value != nil {
		settings.SemanticEnabled = *value
	}
	if value := firstFloatPtr(
		ft.CacheSemanticThreshold, ft.SemanticCacheThreshold,
		semantic.Threshold, topSemantic.Threshold,
		nestedSemantic.Threshold,
	); value != nil {
		if *value <= 0 || *value > 1 || math.IsNaN(*value) || math.IsInf(*value, 0) {
			return CacheSettings{}, fmt.Errorf("semantic threshold must be in (0,1]")
		}
		settings.SemanticThreshold = *value
	}
	return settings, nil
}

func firstBoolPtr(values ...*bool) *bool {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func firstIntPtr(values ...*int) *int {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func firstFloatPtr(values ...*float64) *float64 {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}
