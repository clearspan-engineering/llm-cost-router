// Package ledger writes OpenTelemetry GenAI & FinOps FOCUS 1.1 compatible
// NDJSON cost attribution records (mode 0600) and maintains an in-memory ring
// buffer and FinOps aggregator for /metrics and /admin/summary.
package ledger

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/clearspan-engineering/llm-cost-router/internal/budget"
	"github.com/clearspan-engineering/llm-cost-router/internal/health"
)

const defaultRingCapacity = 1000

// Record is one OpenTelemetry GenAI + FinOps FOCUS 1.1 compatible NDJSON event.
type Record struct {
	Timestamp          string  `json:"timestamp"`
	RequestID          string  `json:"request_id"`
	TenantID           string  `json:"tenant_id"`
	CostCenter         string  `json:"cost_center"`
	RequestedModel     string  `json:"requested_model"`
	RoutedBackend      string  `json:"routed_backend"`
	RoutedModel        string  `json:"routed_model"`
	RouteReason        string  `json:"route_reason"`
	Spillover          bool    `json:"spillover"`
	Downgraded         bool    `json:"downgraded"`
	PromptTokens       int64   `json:"prompt_tokens"`
	CompletionTokens   int64   `json:"completion_tokens"`
	TotalTokens        int64   `json:"total_tokens"`
	EstimatedCostUSD   float64 `json:"estimated_cost_usd"`
	SavedVsFrontierUSD float64 `json:"saved_vs_frontier_usd"`
	LatencyMS          int64   `json:"latency_ms"`
	StatusCode         int     `json:"status_code"`
	CacheHit           bool    `json:"cache_hit"`

	// FinOps FOCUS 1.1 & OpenTelemetry GenAI semantic conventions.
	BillingCurrency string `json:"billing_currency"`
	ChargeCategory  string `json:"charge_category"`
	ServiceCategory string `json:"service_category"`
	ServiceName     string `json:"service_name"`
	PricingUnit     string `json:"pricing_unit"`
	GenAISystem     string `json:"gen_ai_system,omitempty"`
}

// TenantSummary aggregates FinOps spend and routing metrics for one tenant.
type TenantSummary struct {
	TenantID           string  `json:"tenant_id"`
	CostCenter         string  `json:"cost_center"`
	Requests           int64   `json:"requests"`
	CacheHits          int64   `json:"cache_hits"`
	Spillovers         int64   `json:"spillovers"`
	Downgrades         int64   `json:"downgrades"`
	BudgetBlocks       int64   `json:"budget_blocks"`
	PromptTokens       int64   `json:"prompt_tokens"`
	CompletionTokens   int64   `json:"completion_tokens"`
	EstimatedCostUSD   float64 `json:"estimated_cost_usd"`
	SavedVsFrontierUSD float64 `json:"saved_vs_frontier_usd"`
}

// BackendSummary aggregates traffic and spend per inference backend.
type BackendSummary struct {
	BackendID        string  `json:"backend_id"`
	Requests         int64   `json:"requests"`
	SpilloversIn     int64   `json:"spillovers_in"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	EstimatedCostUSD float64 `json:"estimated_cost_usd"`
	AvgLatencyMS     float64 `json:"avg_latency_ms"`
}

// Summary is the aggregated FinOps and routing overview exposed via /admin/summary
// and rendered by --demo reports.
type Summary struct {
	TotalRequests          int64            `json:"total_requests"`
	SuccessfulRequests     int64            `json:"successful_requests"`
	ErrorRequests          int64            `json:"error_requests"`
	CacheHits              int64            `json:"cache_hits"`
	SpilloverRequests      int64            `json:"spillover_requests"`
	DowngradedRequests     int64            `json:"downgraded_requests"`
	BudgetBlockedRequests  int64            `json:"budget_blocked_requests"`
	TotalPromptTokens      int64            `json:"total_prompt_tokens"`
	TotalCompletionTokens  int64            `json:"total_completion_tokens"`
	TotalTokens            int64            `json:"total_tokens"`
	TotalEstimatedCostUSD  float64          `json:"total_estimated_cost_usd"`
	BaselineFrontierUSD    float64          `json:"baseline_frontier_usd"`
	TotalSavedVsFrontier   float64          `json:"total_saved_vs_frontier_usd"`
	SavingsPct             float64          `json:"savings_pct"`
	ByTenant               []TenantSummary  `json:"by_tenant"`
	ByBackend              []BackendSummary `json:"by_backend"`
}

type backendAccum struct {
	BackendSummary
	totalLatencyMS int64
}

// Ledger manages thread-safe NDJSON emission and live in-memory aggregation.
type Ledger struct {
	mu      sync.Mutex
	file    *os.File
	path    string
	ring    []Record
	ringCap int
	ringPos int
	ringLen int

	totalRequests         int64
	successfulRequests    int64
	errorRequests         int64
	cacheHits             int64
	spilloverRequests     int64
	downgradedRequests    int64
	budgetBlockedRequests int64
	totalPromptTokens     int64
	totalCompletionTokens int64
	totalCostUSD          float64
	totalSavedUSD         float64

	byTenant  map[string]*TenantSummary
	byBackend map[string]*backendAccum
}

// New creates a Ledger. If filePath is non-empty, the NDJSON file is created or
// appended with strict 0600 permissions.
func New(filePath string, ringCap int) (*Ledger, error) {
	if ringCap <= 0 {
		ringCap = defaultRingCapacity
	}
	l := &Ledger{
		path:      filePath,
		ring:      make([]Record, ringCap),
		ringCap:   ringCap,
		byTenant:  make(map[string]*TenantSummary),
		byBackend: make(map[string]*backendAccum),
	}
	if strings.TrimSpace(filePath) != "" {
		dir := filepath.Dir(filePath)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return nil, fmt.Errorf("create ledger dir %q: %w", dir, err)
			}
		}
		f, err := os.OpenFile(filePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open ledger file %q: %w", filePath, err)
		}
		// Enforce 0600 even if the file already existed with broader permissions.
		if err := os.Chmod(filePath, 0o600); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("chmod ledger file %q: %w", filePath, err)
		}
		l.file = f
	}
	return l, nil
}

// Close flushes and closes the underlying NDJSON file if open.
func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		err := l.file.Close()
		l.file = nil
		return err
	}
	return nil
}

// RecordEvent appends a structured FOCUS 1.1 / OTel GenAI record to memory and
// the NDJSON ledger file (if configured).
func (l *Ledger) RecordEvent(rec Record) error {
	if rec.BillingCurrency == "" {
		rec.BillingCurrency = "USD"
	}
	if rec.ChargeCategory == "" {
		rec.ChargeCategory = "Usage"
	}
	if rec.ServiceCategory == "" {
		rec.ServiceCategory = "AI and Machine Learning"
	}
	if rec.ServiceName == "" {
		rec.ServiceName = "llm-cost-router"
	}
	if rec.PricingUnit == "" {
		rec.PricingUnit = "1M Tokens"
	}
	if rec.TotalTokens == 0 {
		rec.TotalTokens = rec.PromptTokens + rec.CompletionTokens
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.ring[l.ringPos] = rec
	l.ringPos = (l.ringPos + 1) % l.ringCap
	if l.ringLen < l.ringCap {
		l.ringLen++
	}

	l.totalRequests++
	if rec.StatusCode >= 200 && rec.StatusCode < 300 {
		l.successfulRequests++
	} else {
		l.errorRequests++
	}
	if rec.CacheHit {
		l.cacheHits++
	}
	if rec.Spillover {
		l.spilloverRequests++
	}
	if rec.Downgraded {
		l.downgradedRequests++
	}
	if rec.StatusCode == 429 && strings.Contains(rec.RouteReason, "budget") {
		l.budgetBlockedRequests++
	}
	l.totalPromptTokens += rec.PromptTokens
	l.totalCompletionTokens += rec.CompletionTokens
	l.totalCostUSD += rec.EstimatedCostUSD
	l.totalSavedUSD += rec.SavedVsFrontierUSD

	tenantKey := rec.TenantID
	if tenantKey == "" {
		tenantKey = "default"
	}
	ts, ok := l.byTenant[tenantKey]
	if !ok {
		ts = &TenantSummary{
			TenantID:   tenantKey,
			CostCenter: rec.CostCenter,
		}
		l.byTenant[tenantKey] = ts
	}
	ts.Requests++
	if rec.CacheHit {
		ts.CacheHits++
	}
	if rec.Spillover {
		ts.Spillovers++
	}
	if rec.Downgraded {
		ts.Downgrades++
	}
	if rec.StatusCode == 429 && strings.Contains(rec.RouteReason, "budget") {
		ts.BudgetBlocks++
	}
	ts.PromptTokens += rec.PromptTokens
	ts.CompletionTokens += rec.CompletionTokens
	ts.EstimatedCostUSD += rec.EstimatedCostUSD
	ts.SavedVsFrontierUSD += rec.SavedVsFrontierUSD

	if rec.RoutedBackend != "" {
		bs, ok := l.byBackend[rec.RoutedBackend]
		if !ok {
			bs = &backendAccum{
				BackendSummary: BackendSummary{BackendID: rec.RoutedBackend},
			}
			l.byBackend[rec.RoutedBackend] = bs
		}
		bs.Requests++
		if rec.Spillover {
			bs.SpilloversIn++
		}
		bs.PromptTokens += rec.PromptTokens
		bs.CompletionTokens += rec.CompletionTokens
		bs.EstimatedCostUSD += rec.EstimatedCostUSD
		bs.totalLatencyMS += rec.LatencyMS
		if bs.Requests > 0 {
			bs.AvgLatencyMS = float64(bs.totalLatencyMS) / float64(bs.Requests)
		}
	}

	if l.file != nil {
		line, err := json.Marshal(rec)
		if err != nil {
			return fmt.Errorf("marshal ledger record: %w", err)
		}
		line = append(line, '\n')
		if _, err := l.file.Write(line); err != nil {
			return fmt.Errorf("write ledger record: %w", err)
		}
	}
	return nil
}

// Recent returns up to limit most recent records in chronological order.
func (l *Ledger) Recent(limit int) []Record {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.ringLen == 0 {
		return nil
	}
	n := l.ringLen
	if limit > 0 && limit < n {
		n = limit
	}
	out := make([]Record, n)
	start := (l.ringPos - n + l.ringCap) % l.ringCap
	for i := 0; i < n; i++ {
		out[i] = l.ring[(start+i)%l.ringCap]
	}
	return out
}

// Summary returns an aggregated FinOps & routing snapshot.
func (l *Ledger) Summary() Summary {
	l.mu.Lock()
	defer l.mu.Unlock()

	baseline := l.totalCostUSD + l.totalSavedUSD
	var savingsPct float64
	if baseline > 0 {
		savingsPct = (l.totalSavedUSD / baseline) * 100.0
	}

	tenants := make([]TenantSummary, 0, len(l.byTenant))
	for _, ts := range l.byTenant {
		tenants = append(tenants, *ts)
	}
	sort.Slice(tenants, func(i, j int) bool {
		return tenants[i].TenantID < tenants[j].TenantID
	})

	backends := make([]BackendSummary, 0, len(l.byBackend))
	for _, bs := range l.byBackend {
		backends = append(backends, bs.BackendSummary)
	}
	sort.Slice(backends, func(i, j int) bool {
		return backends[i].BackendID < backends[j].BackendID
	})

	return Summary{
		TotalRequests:         l.totalRequests,
		SuccessfulRequests:    l.successfulRequests,
		ErrorRequests:         l.errorRequests,
		CacheHits:             l.cacheHits,
		SpilloverRequests:     l.spilloverRequests,
		DowngradedRequests:    l.downgradedRequests,
		BudgetBlockedRequests: l.budgetBlockedRequests,
		TotalPromptTokens:     l.totalPromptTokens,
		TotalCompletionTokens: l.totalCompletionTokens,
		TotalTokens:           l.totalPromptTokens + l.totalCompletionTokens,
		TotalEstimatedCostUSD: l.totalCostUSD,
		BaselineFrontierUSD:   baseline,
		TotalSavedVsFrontier:  l.totalSavedUSD,
		SavingsPct:            savingsPct,
		ByTenant:              tenants,
		ByBackend:             backends,
	}
}

// WritePrometheusMetrics writes Prometheus exposition metrics combining ledger
// counters, backend saturation gauges, and tenant budget utilization.
func (l *Ledger) WritePrometheusMetrics(w io.Writer, healthSnap map[string]health.BackendHealth, budgetSnaps []budget.TenantSnapshot) {
	sum := l.Summary()

	fmt.Fprintln(w, "# HELP llm_router_requests_total Total inference requests handled by llm-cost-router.")
	fmt.Fprintln(w, "# TYPE llm_router_requests_total counter")
	fmt.Fprintf(w, "llm_router_requests_total %d\n", sum.TotalRequests)

	fmt.Fprintln(w, "# HELP llm_router_cache_hits_total Total deterministic prompt cache hits.")
	fmt.Fprintln(w, "# TYPE llm_router_cache_hits_total counter")
	fmt.Fprintf(w, "llm_router_cache_hits_total %d\n", sum.CacheHits)

	fmt.Fprintln(w, "# HELP llm_router_spillover_total Total requests spilled over from local vLLM to frontier backends.")
	fmt.Fprintln(w, "# TYPE llm_router_spillover_total counter")
	fmt.Fprintf(w, "llm_router_spillover_total %d\n", sum.SpilloverRequests)

	fmt.Fprintln(w, "# HELP llm_router_downgrades_total Total requests downgraded due to tenant soft budget thresholds.")
	fmt.Fprintln(w, "# TYPE llm_router_downgrades_total counter")
	fmt.Fprintf(w, "llm_router_downgrades_total %d\n", sum.DowngradedRequests)

	fmt.Fprintln(w, "# HELP llm_router_budget_blocks_total Total requests blocked with 429 due to tenant hard budget caps.")
	fmt.Fprintln(w, "# TYPE llm_router_budget_blocks_total counter")
	fmt.Fprintf(w, "llm_router_budget_blocks_total %d\n", sum.BudgetBlockedRequests)

	fmt.Fprintln(w, "# HELP llm_router_estimated_cost_usd_total Cumulative estimated inference spend in USD.")
	fmt.Fprintln(w, "# TYPE llm_router_estimated_cost_usd_total counter")
	fmt.Fprintf(w, "llm_router_estimated_cost_usd_total %.6f\n", sum.TotalEstimatedCostUSD)

	fmt.Fprintln(w, "# HELP llm_router_saved_vs_frontier_usd_total Cumulative FinOps savings versus frontier baseline in USD.")
	fmt.Fprintln(w, "# TYPE llm_router_saved_vs_frontier_usd_total counter")
	fmt.Fprintf(w, "llm_router_saved_vs_frontier_usd_total %.6f\n", sum.TotalSavedVsFrontier)

	if len(sum.ByBackend) > 0 {
		fmt.Fprintln(w, "# HELP llm_router_backend_requests_total Requests routed to each backend.")
		fmt.Fprintln(w, "# TYPE llm_router_backend_requests_total counter")
		for _, b := range sum.ByBackend {
			fmt.Fprintf(w, "llm_router_backend_requests_total{backend=%q} %d\n", b.BackendID, b.Requests)
		}
	}

	if len(healthSnap) > 0 {
		ids := make([]string, 0, len(healthSnap))
		for id := range healthSnap {
			ids = append(ids, id)
		}
		sort.Strings(ids)

		fmt.Fprintln(w, "# HELP llm_router_backend_kv_cache_pct Latest probed KV-cache utilization percentage (0-100).")
		fmt.Fprintln(w, "# TYPE llm_router_backend_kv_cache_pct gauge")
		for _, id := range ids {
			h := healthSnap[id]
			fmt.Fprintf(w, "llm_router_backend_kv_cache_pct{backend=%q,type=%q} %.2f\n", h.BackendID, h.Type, h.KVCacheUsagePct)
		}

		fmt.Fprintln(w, "# HELP llm_router_backend_waiting_queue Latest probed waiting request queue depth.")
		fmt.Fprintln(w, "# TYPE llm_router_backend_waiting_queue gauge")
		for _, id := range ids {
			h := healthSnap[id]
			fmt.Fprintf(w, "llm_router_backend_waiting_queue{backend=%q,type=%q} %d\n", h.BackendID, h.Type, h.WaitingQueue)
		}

		fmt.Fprintln(w, "# HELP llm_router_backend_healthy Backend health indicator (1=healthy, 0=unhealthy/circuit-open).")
		fmt.Fprintln(w, "# TYPE llm_router_backend_healthy gauge")
		for _, id := range ids {
			h := healthSnap[id]
			val := 0
			if h.Healthy && !h.CircuitOpen {
				val = 1
			}
			fmt.Fprintf(w, "llm_router_backend_healthy{backend=%q,type=%q} %d\n", h.BackendID, h.Type, val)
		}
	}

	if len(budgetSnaps) > 0 {
		fmt.Fprintln(w, "# HELP llm_router_tenant_hourly_spend_usd Rolling 1-hour tenant spend in USD.")
		fmt.Fprintln(w, "# TYPE llm_router_tenant_hourly_spend_usd gauge")
		for _, b := range budgetSnaps {
			fmt.Fprintf(w, "llm_router_tenant_hourly_spend_usd{tenant=%q,cost_center=%q} %.6f\n", b.TenantID, b.CostCenter, b.HourlySpendUSD)
		}
	}
}
