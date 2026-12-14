package metrics_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
)

func requestContext(t *testing.T, tenant, provider, model, cache string) context.Context {
	t.Helper()
	ctx, _ := metrics.WithRequestState(context.Background())
	metrics.SetRequestTenant(ctx, tenant)
	metrics.SetRequestRoute(ctx, provider, model, "static")
	metrics.SetRequestCacheOutcome(ctx, cache)
	return ctx
}

func TestMetricLabelCardinalityBounded(t *testing.T) {
	t.Setenv(metrics.EnvTenantLabel, "")
	cfg, err := metrics.LoadConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TenantLabel {
		t.Fatal("METRICS_TENANT_LABEL must default false")
	}
	tel, err := metrics.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())

	for i := 0; i < 200; i++ {
		tenant := fmt.Sprintf("tenant-SENTINEL-%d", i)
		ctx := requestContext(t, tenant, "p1", "fast", "hit_exact")
		tel.RecordRequest(ctx, 200, time.Duration(i+1)*time.Microsecond)
		tel.Add("cache.hits", metrics.Labels{"tenant": tenant, "layer": fmt.Sprintf("layer-%d", i)}, 1)
		tel.Add("cache.misses", metrics.Labels{"tenant": tenant, "layer": "exact"}, 1)
		tel.Add("cache.skips", metrics.Labels{"tenant": tenant, "reason": fmt.Sprintf("reason-%d", i)}, 1)
		tel.AuditEventDropped(fmt.Sprintf("drop-%d", i))
		tel.AuditGap(1)
		tel.GovernanceRejection(fmt.Sprintf("code-%d", i))
		tel.IntelligenceCall("RecommendRoute", "ok", "timeout", 0.001)
		tel.SetBreakerState("p1", "fast", "closed")
		tel.BudgetReserved(10)
		tel.BudgetSettled(10)
		tel.AuditEventDropped("queue_full")
	}

	families, err := tel.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{
		"provider": true, "model": true, "outcome": true, "cache": true,
		"code": true, "layer": true, "reason": true, "method": true,
	}
	labelAllowlists := map[string]map[string]bool{
		"outcome": {"ok": true, "rejected": true, "client_error": true, "error": true, "canceled": true, "unknown": true},
		"cache":   {"hit_exact": true, "hit_semantic": true, "miss_exact": true, "miss_semantic": true, "miss": true, "hit": true, "skip": true, "bypass": true, "none": true, "other": true},
		"code":    {"401": true, "402": true, "403": true, "429": true, "503": true, "audit_unavailable": true, "other": true},
		"layer":   {"exact": true, "semantic": true, "all": true, "other": true},
		"reason":  {"queue_full": true, "closed": true, "write_error": true, "encode_error": true, "io_error": true, "wal_full": true, "wal_error": true, "fsync_error": true, "gap_queue_full": true, "timeout": true, "disk_full": true, "serialize_error": true, "unsupported": true, "other": true, "none": true},
		"method":  {"RecommendRoute": true, "Embed": true, "other": true},
	}
	seriesCount := 0
	for _, family := range families {
		if strings.HasPrefix(family.GetName(), "otel_scope") {
			continue
		}
		for _, metric := range family.GetMetric() {
			seriesCount++
			for _, label := range metric.GetLabel() {
				name := label.GetName()
				if !allowed[name] {
					t.Fatalf("unexpected label %q in metric %q", name, family.GetName())
				}
				value := label.GetValue()
				if strings.Contains(value, "SENTINEL") || strings.Contains(value, "reason-") || strings.Contains(value, "drop-") || strings.Contains(value, "code-") {
					t.Fatalf("unbounded label value %q=%q in metric %q", name, value, family.GetName())
				}
				if allow, ok := labelAllowlists[name]; ok && !allow[value] {
					t.Fatalf("label %q=%q not in bounded allowed set for %q", name, value, family.GetName())
				}
			}
		}
	}
	if seriesCount == 0 {
		t.Fatal("expected metric series")
	}
	if seriesCount > 100 {
		t.Fatalf("series count %d exceeds bounded limit", seriesCount)
	}
}

func TestMetricTenantLabelOptIn(t *testing.T) {
	t.Setenv(metrics.EnvTenantLabel, "true")
	cfg, err := metrics.LoadConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.TenantLabel {
		t.Fatal("expected tenant label enabled")
	}
	tel, err := metrics.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())
	ctx := requestContext(t, "tenant-a", "p1", "fast", "hit_exact")
	tel.RecordRequest(ctx, 200, time.Millisecond)
	families, err := tel.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, family := range families {
		if family.GetName() != "requests_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "tenant_id" && label.GetValue() == "tenant-a" {
					found = true
				}
			}
		}
	}
	if !found {
		t.Fatal("expected tenant_id label when opt-in enabled")
	}
	_ = dto.MetricFamily{}
}

func TestAuditCounterNamesMap(t *testing.T) {
	tel, err := metrics.New(metrics.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())
	tel.Add("audit_gap_total", metrics.Labels{}, 2)
	tel.Add("audit_events_dropped_total", metrics.Labels{"reason": "queue_full"}, 3)
	families, err := tel.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	seenGap := false
	seenDrop := false
	for _, family := range families {
		switch family.GetName() {
		case "audit_gap_total":
			seenGap = true
			if family.GetMetric()[0].GetCounter().GetValue() != 2 {
				t.Fatalf("audit_gap_total = %v", family.GetMetric()[0].GetCounter().GetValue())
			}
		case "audit_events_dropped_total":
			for _, m := range family.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "reason" && l.GetValue() == "queue_full" && m.GetCounter().GetValue() == 3 {
						seenDrop = true
					}
				}
			}
		}
	}
	if !seenGap || !seenDrop {
		t.Fatalf("audit metric mapping missing gap=%v drop=%v", seenGap, seenDrop)
	}
}
