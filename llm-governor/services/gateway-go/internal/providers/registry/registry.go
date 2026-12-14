// Package registry stores providers and maps model names to providers.
package registry

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// ErrUnknownModel is returned when no provider is mapped for a model.
var ErrUnknownModel = errors.New("unknown model")

// Registry is a concurrency-safe provider and model-map registry.
type Registry struct {
	mu        sync.RWMutex
	providers map[string]interfaces.Provider
	models    map[string]string
}

// New builds a Registry, validating provider names and model targets.
func New(providers map[string]interfaces.Provider, modelMap map[string]string) (*Registry, error) {
	r := &Registry{
		providers: make(map[string]interfaces.Provider, len(providers)),
		models:    make(map[string]string, len(modelMap)),
	}
	for name, provider := range providers {
		if err := r.Register(name, provider); err != nil {
			return nil, err
		}
	}
	for model, target := range modelMap {
		modelName := strings.TrimSpace(model)
		if modelName == "" {
			return nil, fmt.Errorf("model map: model name must not be empty")
		}
		providerName := normalizeName(target)
		if providerName == "" {
			return nil, fmt.Errorf("model map: model %q has an empty provider target", modelName)
		}
		if _, ok := r.providers[providerName]; !ok {
			return nil, fmt.Errorf("model map: model %q targets unconfigured provider %q", modelName, providerName)
		}
		r.models[modelName] = providerName
	}
	return r, nil
}

// Register adds a provider. Empty names, nil providers, and duplicates are rejected.
func (r *Registry) Register(name string, provider interfaces.Provider) error {
	normalized := normalizeName(name)
	if normalized == "" {
		return fmt.Errorf("provider name must not be empty")
	}
	if provider == nil {
		return fmt.Errorf("provider %q must not be nil", normalized)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.providers == nil {
		r.providers = make(map[string]interfaces.Provider)
	}
	if _, exists := r.providers[normalized]; exists {
		return fmt.Errorf("provider %q already registered", normalized)
	}
	r.providers[normalized] = provider
	return nil
}

// Get returns the provider registered under name.
func (r *Registry) Get(name string) (interfaces.Provider, bool) {
	normalized := normalizeName(name)
	r.mu.RLock()
	defer r.mu.RUnlock()
	provider, ok := r.providers[normalized]
	return provider, ok
}

// SetModelMap replaces the model-to-provider mapping.
func (r *Registry) SetModelMap(modelMap map[string]string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := make(map[string]string, len(modelMap))
	for model, target := range modelMap {
		modelName := strings.TrimSpace(model)
		if modelName == "" {
			return fmt.Errorf("model map: model name must not be empty")
		}
		providerName := normalizeName(target)
		if providerName == "" {
			return fmt.Errorf("model map: model %q has an empty provider target", modelName)
		}
		if _, ok := r.providers[providerName]; !ok {
			return fmt.Errorf("model map: model %q targets unconfigured provider %q", modelName, providerName)
		}
		next[modelName] = providerName
	}
	r.models = next
	return nil
}

// ProviderForModel resolves the provider mapped to model.
func (r *Registry) ProviderForModel(model string) (interfaces.Provider, error) {
	r.mu.RLock()
	providerName, ok := r.models[model]
	if !ok {
		r.mu.RUnlock()
		return nil, fmt.Errorf("%w: %s", ErrUnknownModel, model)
	}
	provider := r.providers[providerName]
	r.mu.RUnlock()
	if provider == nil {
		return nil, fmt.Errorf("%w: %s", ErrUnknownModel, model)
	}
	return provider, nil
}

// Models returns the sorted model names in the model map.
func (r *Registry) Models() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	models := make([]string, 0, len(r.models))
	for model := range r.models {
		models = append(models, model)
	}
	sort.Strings(models)
	return models
}

// Names returns the sorted registered provider names.
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.providers))
	for name := range r.providers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func normalizeName(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}
