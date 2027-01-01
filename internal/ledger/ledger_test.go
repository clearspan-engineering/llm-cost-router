package ledger

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/clearspan-engineering/llm-cost-router/internal/budget"
	"github.com/clearspan-engineering/llm-cost-router/internal/health"
)

func TestLedgerNDJSONFileModeAndAggregation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "focus-ledger.ndjson")

	ldg, err := New(path, 2) // small ring to test wrap-around
	if err != nil {
		t.Fatalf("New ledger failed: %v", err)
	}
	defer ldg.Close()

	events := []Record{
		{
			Timestamp:          "2026-12-12T12:00:00Z",
			RequestID:          "req-1",
			TenantID:           "tenant-a",
			CostCenter:         "CC-100",
			RequestedModel:     "enterprise-fast",
			RoutedBackend:      "vllm-local",
			RoutedModel:        "llama3",
			RouteReason:        "local_vllm_primary",
			PromptTokens:       1000,
			CompletionTokens:   500,
			EstimatedCostUSD:   0.00021,
			SavedVsFrontierUSD: 0.00729,
			LatencyMS:          45,
			StatusCode:         200,
			GenAISystem:        "vllm",
		},
		{
			Timestamp:          "2026-12-12T12:00:01Z",
			RequestID:          "req-2",
			TenantID:           "tenant-a",
			CostCenter:         "CC-100",
			RequestedModel:     "enterprise-fast",
			RoutedBackend:      "vllm-local",
			RoutedModel:        "llama3",
			RouteReason:        "cache_hit",
			PromptTokens:       1000,
			CompletionTokens:   500,
			EstimatedCostUSD:   0,
			SavedVsFrontierUSD: 0.00750,
			LatencyMS:          1,
			StatusCode:         200,
			CacheHit:           true,
		},
		{
			Timestamp:          "2026-12-12T12:00:02Z",
			RequestID:          "req-3",
			TenantID:           "tenant-b",
			CostCenter:         "CC-200",
			RequestedModel:     "enterprise-reasoning",
			RouteReason:        "budget_hard_block",
			PromptTokens:       200,
			StatusCode:         429,
		},
	}

	for _, ev := range events {
		if err := ldg.RecordEvent(ev); err != nil {
			t.Fatalf("RecordEvent failed: %v", err)
		}
	}

	// Verify strict 0600 file permissions.
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat ledger file: %v", err)
	}
	if mode := fi.Mode().Perm(); mode != 0o600 {
		t.Fatalf("expected ledger file permissions 0600, got %04o", mode)
	}

	// Verify NDJSON lines & FOCUS 1.1 semantic fields.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 NDJSON lines, got %d", len(lines))
	}
	var rec Record
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("unmarshal line 0: %v", err)
	}
	if rec.BillingCurrency != "USD" || rec.ChargeCategory != "Usage" || rec.ServiceName != "llm-cost-router" {
		t.Fatalf("missing FOCUS 1.1 defaults: %+v", rec)
	}

	// Ring capacity 2 should return req-2 and req-3 in chronological order.
	recent := ldg.Recent(10)
	if len(recent) != 2 || recent[0].RequestID != "req-2" || recent[1].RequestID != "req-3" {
		t.Fatalf("unexpected ring contents: %+v", recent)
	}

	sum := ldg.Summary()
	if sum.TotalRequests != 3 || sum.CacheHits != 1 || sum.BudgetBlockedRequests != 1 {
		t.Fatalf("unexpected summary counts: %+v", sum)
	}
	if sum.SavingsPct < 98.0 {
		t.Fatalf("expected high savings pct, got %.2f%%", sum.SavingsPct)
	}

	// Verify Prometheus exposition formatting.
	var promBuf bytes.Buffer
	ldg.WritePrometheusMetrics(&promBuf,
		map[string]health.BackendHealth{
			"vllm-local": {BackendID: "vllm-local", Type: "local_vllm", Healthy: true, KVCacheUsagePct: 42.5, WaitingQueue: 3},
		},
		[]budget.TenantSnapshot{
			{TenantID: "tenant-a", CostCenter: "CC-100", HourlySpendUSD: 0.00021},
		},
	)
	promText := promBuf.String()
	for _, want := range []string{
		"llm_router_requests_total 3",
		"llm_router_cache_hits_total 1",
		"llm_router_budget_blocks_total 1",
		`llm_router_backend_kv_cache_pct{backend="vllm-local",type="local_vllm"} 42.50`,
		`llm_router_tenant_hourly_spend_usd{tenant="tenant-a",cost_center="CC-100"}`,
	} {
		if !strings.Contains(promText, want) {
			t.Fatalf("prometheus output missing %q:\n%s", want, promText)
		}
	}
}
