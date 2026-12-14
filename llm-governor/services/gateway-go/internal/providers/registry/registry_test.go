package registry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

type stubProvider struct{ name string }

func (s stubProvider) Name() string { return s.name }
func (s stubProvider) Execute(context.Context, *interfaces.Request) (*interfaces.Response, error) {
	return &interfaces.Response{Content: s.name}, nil
}
func (s stubProvider) Stream(context.Context, *interfaces.Request) (interfaces.StreamReader, error) {
	return nil, errors.New("not implemented")
}

func TestRegistryRegisterGet(t *testing.T) {
	r, err := New(nil, nil)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	p := stubProvider{name: "mock"}
	if err := r.Register("MOCK", p); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if err := r.Register("mock", p); err == nil {
		t.Fatal("duplicate Register() expected error")
	}
	if err := r.Register("", p); err == nil {
		t.Fatal("empty Register() expected error")
	}
	if err := r.Register("nilprov", nil); err == nil {
		t.Fatal("nil Register() expected error")
	}
	got, ok := r.Get("mock")
	if !ok || got.Name() != "mock" {
		t.Fatalf("Get(mock) = %v, %v", got, ok)
	}
	if _, ok := r.Get("missing"); ok {
		t.Fatal("Get(missing) unexpectedly found")
	}
}

func TestRegistryModelMap(t *testing.T) {
	providers := map[string]interfaces.Provider{"mock": stubProvider{name: "mock"}}
	r, err := New(providers, map[string]string{"m1": "mock"})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	p, err := r.ProviderForModel("m1")
	if err != nil || p.Name() != "mock" {
		t.Fatalf("ProviderForModel(m1) = %v, %v", p, err)
	}
	if _, err := r.ProviderForModel("unknown"); !errors.Is(err, ErrUnknownModel) {
		t.Fatalf("ProviderForModel(unknown) err = %v, want ErrUnknownModel", err)
	}
	if _, err := New(nil, map[string]string{"m": "missing"}); err == nil {
		t.Fatal("New() expected error for unconfigured target")
	}
	if _, err := New(nil, map[string]string{"": "mock"}); err == nil {
		t.Fatal("New() expected error for empty model")
	}
	if err := r.SetModelMap(map[string]string{"m2": "missing"}); err == nil {
		t.Fatal("SetModelMap() expected error for unconfigured target")
	}
	if err := r.SetModelMap(map[string]string{"m2": "mock"}); err != nil {
		t.Fatalf("SetModelMap() error = %v", err)
	}
	if models := r.Models(); len(models) != 1 || models[0] != "m2" {
		t.Fatalf("Models() = %v", models)
	}
}

func TestRegistryConcurrentAccess(t *testing.T) {
	r, err := New(nil, nil)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			name := fmt.Sprintf("provider_%d", i)
			if err := r.Register(name, stubProvider{name: name}); err != nil {
				t.Errorf("Register(%s) error = %v", name, err)
			}
			if got, ok := r.Get(name); !ok || got.Name() != name {
				t.Errorf("Get(%s) = %v, %v", name, got, ok)
			}
			_ = r.Names()
		}()
	}
	wg.Wait()
}
