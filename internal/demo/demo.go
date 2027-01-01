// Package demo executes a completely offline, self-contained hybrid routing
// simulation using in-process mock vLLM and frontier API servers on ephemeral
// loopback ports, and renders an Executive Routing & FinOps Savings Report.
package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/budget"
	"github.com/clearspan-engineering/llm-cost-router/internal/config"
	"github.com/clearspan-engineering/llm-cost-router/internal/health"
	"github.com/clearspan-engineering/llm-cost-router/internal/ledger"
	"github.com/clearspan-engineering/llm-cost-router/internal/proxy"
)

// ScenarioEvent records the observable outcome of one demo workload step.
type ScenarioEvent struct {
	Step               int     `json:"step"`
	Scenario           string  `json:"scenario"`
	TenantID           string  `json:"tenant_id"`
	RequestedModel     string  `json:"requested_model"`
	Stream             bool    `json:"stream"`
	StatusCode         int     `json:"status_code"`
	RoutedBackend      string  `json:"routed_backend"`
	RoutedModel        string  `json:"routed_model"`
	RouteReason        string  `json:"route_reason"`
	Spillover          bool    `json:"spillover"`
	Downgraded         bool    `json:"downgraded"`
	CacheHit           bool    `json:"cache_hit"`
	PromptTokens       int64   `json:"prompt_tokens"`
	CompletionTokens   int64   `json:"completion_tokens"`
	EstimatedCostUSD   float64 `json:"estimated_cost_usd"`
	SavedVsFrontierUSD float64 `json:"saved_vs_frontier_usd"`
}

// Report is the structured Executive Routing & FinOps Savings Report produced by Run.
type Report struct {
	SchemaVersion string                  `json:"schemaVersion"`
	GeneratedAt   string                  `json:"generatedAt"`
	Mode          string                  `json:"mode"`
	Events        []ScenarioEvent         `json:"events"`
	Summary       ledger.Summary          `json:"summary"`
	Budgets       []budget.TenantSnapshot `json:"budgets"`
}

type mockVLLMState struct {
	kvCacheMilli atomic.Int64 // stored as ratio * 1000 (e.g. 340 => 0.340 = 34.0%)
	waitingQueue atomic.Int64
	force503     atomic.Bool
}

// Run executes the end-to-end offline demo against live in-process HTTP servers
// and returns the structured Report. If ledgerPath is non-empty, FOCUS 1.1
// NDJSON records are also written to that file (mode 0600).
func Run(ctx context.Context, ledgerPath string) (*Report, error) {
	vllmState := &mockVLLMState{}
	vllmState.kvCacheMilli.Store(340) // 34.0% healthy
	vllmState.waitingQueue.Store(3)

	vllmServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			kvRatio := float64(vllmState.kvCacheMilli.Load()) / 1000.0
			waiting := vllmState.waitingQueue.Load()
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			fmt.Fprintf(w, "# HELP vllm:kv_cache_usage_perc KV-cache usage\n")
			fmt.Fprintf(w, "# TYPE vllm:kv_cache_usage_perc gauge\n")
			fmt.Fprintf(w, "vllm:kv_cache_usage_perc{model_name=\"meta-llama/Llama-3.1-8B-Instruct\"} %.3f\n", kvRatio)
			fmt.Fprintf(w, "# HELP vllm:num_requests_waiting Number of requests waiting in queue\n")
			fmt.Fprintf(w, "# TYPE vllm:num_requests_waiting gauge\n")
			fmt.Fprintf(w, "vllm:num_requests_waiting{model_name=\"meta-llama/Llama-3.1-8B-Instruct\"} %d\n", waiting)
		case "/v1/chat/completions":
			if vllmState.force503.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"vLLM worker reloading weights","type":"server_error"}}`))
				return
			}
			serveMockCompletion(w, r, "meta-llama/Llama-3.1-8B-Instruct", 1400, 420)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer vllmServer.Close()

	frontierServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		serveMockCompletion(w, r, "frontier-pro-2.5", 2200, 900)
	}))
	defer frontierServer.Close()

	onlyZero := true
	cfg := &config.Config{
		Version:                "1.0",
		ListenAddr:             "127.0.0.1:0",
		DefaultFrontierBackend: "frontier-api",
		Cache: config.CacheConfig{
			Enabled:      true,
			TTLSeconds:   300,
			MaxEntries:   256,
			OnlyZeroTemp: &onlyZero,
		},
		HealthCheck: config.HealthCheckConfig{
			IntervalSeconds:  60,
			TimeoutSeconds:   2,
			CooldownSeconds:  30,
			FailureThreshold: 1,
		},
		Backends: []config.BackendConfig{
			{
				ID:              "vllm-local",
				Type:            config.BackendTypeLocalVLLM,
				Provider:        "vllm",
				BaseURL:         vllmServer.URL,
				MetricsURL:      vllmServer.URL + "/metrics",
				Model:           "meta-llama/Llama-3.1-8B-Instruct",
				InputCostPer1M:  0.12, // amortized self-hosted GPU cost per 1M tokens
				OutputCostPer1M: 0.18,
				Priority:        10,
				TimeoutSeconds:  5,
				MaxKVCachePct:   85.0,
				MaxWaitingQueue: 16,
			},
			{
				ID:              "frontier-api",
				Type:            config.BackendTypeFrontier,
				Provider:        "frontier",
				BaseURL:         frontierServer.URL,
				Model:           "frontier-pro-2.5",
				InputCostPer1M:  2.50,
				OutputCostPer1M: 10.00,
				Priority:        100,
				TimeoutSeconds:  5,
			},
		},
		Routes: []config.RouteRule{
			{
				Name:             "fast-hybrid",
				ModelAlias:       "enterprise-fast",
				PrimaryBackend:   "vllm-local",
				FallbackBackends: []string{"frontier-api"},
				EnableSpillover:  true,
			},
			{
				Name:             "reasoning-frontier",
				ModelAlias:       "enterprise-reasoning",
				PrimaryBackend:   "frontier-api",
				FallbackBackends: []string{"vllm-local"},
				EnableSpillover:  false,
			},
		},
		Tenants: []config.TenantConfig{
			{
				ID:               "tenant-platform",
				Name:             "Platform Engineering",
				CostCenter:       "CC-4100-PLATFORM",
				APIKey:           "demo-platform-key",
				HourlyBudgetUSD:  5.00,
				DailyBudgetUSD:   50.00,
				SoftThresholdPct: 80.0,
				DowngradeTo:      "vllm-local",
			},
			{
				ID:               "tenant-analytics",
				Name:             "FinOps Analytics",
				CostCenter:       "CC-4200-ANALYTICS",
				APIKey:           "demo-analytics-key",
				HourlyBudgetUSD:  0.0155, // calibrated so 1 frontier reasoning call crosses 80% soft cap, and 1 more small + next crosses hard cap
				DailyBudgetUSD:   1.00,
				SoftThresholdPct: 80.0,
				DowngradeTo:      "vllm-local",
			},
		},
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate demo config: %w", err)
	}

	budgets := budget.NewTracker(cfg.Tenants)
	monitor := health.NewMonitor(cfg)
	ldg, err := ledger.New(ledgerPath, 200)
	if err != nil {
		return nil, fmt.Errorf("init demo ledger: %w", err)
	}
	defer ldg.Close()

	// Initial healthy probe of vLLM.
	monitor.ProbeAll(ctx)

	gw := proxy.NewGateway(cfg, budgets, monitor, ldg)
	gwServer := httptest.NewServer(gw)
	defer gwServer.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	var events []ScenarioEvent

	fire := func(step int, scenario, apiKey, model, tier, prompt string, temp float64, stream bool) error {
		payload := map[string]any{
			"model": model,
			"messages": []map[string]string{
				{"role": "user", "content": prompt},
			},
			"temperature": temp,
			"stream":      stream,
		}
		raw, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, gwServer.URL+"/v1/chat/completions", bytes.NewReader(raw))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiKey)
		if tier != "" {
			req.Header.Set("X-LLM-Tier", tier)
		}

		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		recent := ldg.Recent(1)
		var rec ledger.Record
		if len(recent) > 0 {
			rec = recent[0]
		}
		events = append(events, ScenarioEvent{
			Step:               step,
			Scenario:           scenario,
			TenantID:           rec.TenantID,
			RequestedModel:     model,
			Stream:             stream,
			StatusCode:         resp.StatusCode,
			RoutedBackend:      rec.RoutedBackend,
			RoutedModel:        rec.RoutedModel,
			RouteReason:        rec.RouteReason,
			Spillover:          rec.Spillover,
			Downgraded:         rec.Downgraded,
			CacheHit:           rec.CacheHit,
			PromptTokens:       rec.PromptTokens,
			CompletionTokens:   rec.CompletionTokens,
			EstimatedCostUSD:   rec.EstimatedCostUSD,
			SavedVsFrontierUSD: rec.SavedVsFrontierUSD,
		})
		return nil
	}

	// Step 1: Local vLLM fast path (healthy: 34% KV cache, 3 waiting)
	if err := fire(1, "Local vLLM Fast Path (KV 34%, Queue 3)", "demo-platform-key", "enterprise-fast", "fast",
		"Classify incident ticket #4812 into P1/P2/P3 based on runbook policy.", 0, false); err != nil {
		return nil, err
	}

	// Step 2: Deterministic exact-match cache hit (temperature=0 repeat)
	if err := fire(2, "Exact-Match Cache Hit (temp=0 repeat)", "demo-platform-key", "enterprise-fast", "fast",
		"Classify incident ticket #4812 into P1/P2/P3 based on runbook policy.", 0, false); err != nil {
		return nil, err
	}

	// Step 3: SSE Streaming on Local vLLM
	if err := fire(3, "SSE Streaming Passthrough (vLLM Local)", "demo-platform-key", "enterprise-fast", "fast",
		"Stream a 3-bullet Kubernetes PodDisruptionBudget checklist.", 0.2, true); err != nil {
		return nil, err
	}

	// Step 4: KV-Cache saturation spike -> proactive spillover to Frontier API
	vllmState.kvCacheMilli.Store(920) // 92.0% >= 85.0% threshold
	vllmState.waitingQueue.Store(28)  // 28 >= 16 threshold
	monitor.ProbeAll(ctx)
	if err := fire(4, "KV-Cache Spillover (KV 92% -> Frontier)", "demo-platform-key", "enterprise-fast", "fast",
		"Summarize GKE ingress timeout logs for checkout-api.", 0.2, false); err != nil {
		return nil, err
	}

	// Step 5: vLLM recovers -> traffic returns to self-hosted cluster
	vllmState.kvCacheMilli.Store(410) // 41.0% healthy again
	vllmState.waitingQueue.Store(2)
	monitor.ProbeAll(ctx)
	if err := fire(5, "vLLM Recovery (KV 41% -> Back to Local)", "demo-platform-key", "enterprise-fast", "fast",
		"Draft a concise SQL index recommendation for billing_events.", 0.1, false); err != nil {
		return nil, err
	}

	// Step 6: Tenant Analytics executes expensive reasoning request (~$0.0145, crosses 80% of $0.0155 hourly cap)
	if err := fire(6, "Frontier Reasoning Baseline (Analytics)", "demo-analytics-key", "enterprise-reasoning", "reasoning",
		"Perform root-cause correlation across multi-region FinOps anomalies.", 0.2, false); err != nil {
		return nil, err
	}

	// Step 7: Soft-budget threshold crossed (>80%) -> automatic forced downgrade to vllm-local!
	if err := fire(7, "Soft-Budget Auto-Downgrade (>80% -> vLLM)", "demo-analytics-key", "enterprise-reasoning", "reasoning",
		"Summarize Q4 reserved instance utilization variance.", 0.2, false); err != nil {
		return nil, err
	}

	// Step 8: Push Analytics past 100% hard cap -> next request blocked with 429 Budget Exceeded!
	budgets.Record("tenant-analytics", 0.002, 500)
	if err := fire(8, "Hard-Budget Circuit Breaker (429 Blocked)", "demo-analytics-key", "enterprise-reasoning", "reasoning",
		"Generate exhaustive multi-year GPU amortization forecast.", 0.2, false); err != nil {
		return nil, err
	}

	// Step 9: Upstream 503 failover (vLLM fails mid-request -> transparent failover to Frontier)
	vllmState.force503.Store(true)
	if err := fire(9, "Upstream 503 Failover (vLLM -> Frontier)", "demo-platform-key", "enterprise-fast", "fast",
		"Validate Terraform state lock remediation steps.", 0.2, false); err != nil {
		return nil, err
	}

	return &Report{
		SchemaVersion: "1.0",
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
		Mode:          "offline-hybrid-demo",
		Events:        events,
		Summary:       ldg.Summary(),
		Budgets:       budgets.AllSnapshots(),
	}, nil
}

func serveMockCompletion(w http.ResponseWriter, r *http.Request, model string, promptTokens, completionTokens int64) {
	bodyBytes, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req struct {
		Stream bool `json:"stream"`
	}
	_ = json.Unmarshal(bodyBytes, &req)

	if req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)

		chunks := []string{
			fmt.Sprintf(`{"id":"chatcmpl-demo-sse","object":"chat.completion.chunk","model":%q,"choices":[{"index":0,"delta":{"role":"assistant","content":"1. Set minAvailable on critical deployments.\n"}}]}`, model),
			fmt.Sprintf(`{"id":"chatcmpl-demo-sse","object":"chat.completion.chunk","model":%q,"choices":[{"index":0,"delta":{"content":"2. Pair PDBs with anti-affinity across zones.\n3. Verify drain safety before node upgrades."}}]}`, model),
			fmt.Sprintf(`{"id":"chatcmpl-demo-sse","object":"chat.completion.chunk","model":%q,"choices":[],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}`, model, promptTokens, completionTokens, promptTokens+completionTokens),
		}
		for _, ch := range chunks {
			fmt.Fprintf(w, "data: %s\n\n", ch)
			if flusher != nil {
				flusher.Flush()
			}
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	resp := map[string]any{
		"id":      "chatcmpl-demo",
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{
			{
				"index": 0,
				"message": map[string]string{
					"role":    "assistant",
					"content": fmt.Sprintf("Completed via %s under Clearspan hybrid routing policy.", model),
				},
				"finish_reason": "stop",
			},
		},
		"usage": map[string]int64{
			"prompt_tokens":     promptTokens,
			"completion_tokens": completionTokens,
			"total_tokens":      promptTokens + completionTokens,
		},
	}
	_ = json.NewEncoder(w).Encode(resp)
}

// RenderTerminal formats the Executive Routing & FinOps Savings Report for CLI output.
func RenderTerminal(rep *Report, useColor bool) string {
	var b strings.Builder
	bold, dim, green, yellow, red, cyan, reset := "", "", "", "", "", "", ""
	if useColor {
		bold = "\033[1m"
		dim = "\033[2m"
		green = "\033[32m"
		yellow = "\033[33m"
		red = "\033[31m"
		cyan = "\033[36m"
		reset = "\033[0m"
	}

	fmt.Fprintf(&b, "%s%sllm-cost-router — Executive Hybrid Routing & FinOps Report%s\n", bold, cyan, reset)
	fmt.Fprintf(&b, "%sOffline Demo | Generated %s | Zero External Network Calls%s\n\n", dim, rep.GeneratedAt, reset)

	fmt.Fprintf(&b, "%sWORKLOAD ROUTING TRACE%s\n", bold, reset)
	fmt.Fprintf(&b, "%-2s %-44s %-16s %-6s %-13s %-22s %10s %10s\n",
		"#", "SCENARIO", "TENANT", "HTTP", "BACKEND", "REASON", "COST", "SAVED")
	fmt.Fprintln(&b, strings.Repeat("-", 128))

	for _, ev := range rep.Events {
		backend := ev.RoutedBackend
		if backend == "" {
			backend = "-"
		}
		statusColor := green
		if ev.StatusCode == 429 {
			statusColor = red
		} else if ev.Spillover || ev.Downgraded {
			statusColor = yellow
		}
		fmt.Fprintf(&b, "%-2d %-44s %-16s %s%-6d%s %-13s %-22s $%9.5f $%9.5f\n",
			ev.Step,
			truncate(ev.Scenario, 44),
			truncate(ev.TenantID, 16),
			statusColor, ev.StatusCode, reset,
			truncate(backend, 13),
			truncate(ev.RouteReason, 22),
			ev.EstimatedCostUSD,
			ev.SavedVsFrontierUSD,
		)
	}

	s := rep.Summary
	fmt.Fprintf(&b, "\n%sFINOPS EXECUTIVE SUMMARY%s\n", bold, reset)
	fmt.Fprintln(&b, strings.Repeat("-", 72))
	fmt.Fprintf(&b, "  Total Requests        : %d (2xx: %d | 429 Budget Blocked: %d)\n",
		s.TotalRequests, s.SuccessfulRequests, s.BudgetBlockedRequests)
	fmt.Fprintf(&b, "  Hybrid Controls       : Cache Hits: %d | Spillovers: %d | Soft Downgrades: %d\n",
		s.CacheHits, s.SpilloverRequests, s.DowngradedRequests)
	fmt.Fprintf(&b, "  Total Tokens          : %d (Prompt: %d | Completion: %d)\n",
		s.TotalTokens, s.TotalPromptTokens, s.TotalCompletionTokens)
	fmt.Fprintf(&b, "  All-Frontier Baseline : $%.5f\n", s.BaselineFrontierUSD)
	fmt.Fprintf(&b, "  Actual Routed Spend   : $%.5f\n", s.TotalEstimatedCostUSD)
	fmt.Fprintf(&b, "  %sNet FinOps Savings    : $%.5f (%.1f%% reduction)%s\n",
		green+bold, s.TotalSavedVsFrontier, s.SavingsPct, reset)

	if len(rep.Budgets) > 0 {
		fmt.Fprintf(&b, "\n%sTENANT BUDGET STATUS (ROLLING 1H WINDOW)%s\n", bold, reset)
		fmt.Fprintln(&b, strings.Repeat("-", 88))
		fmt.Fprintf(&b, "%-18s %-18s %12s %12s %8s %-16s\n",
			"TENANT", "COST CENTER", "SPEND (1H)", "CAP (1H)", "USED %", "STATE")
		for _, tb := range rep.Budgets {
			state := "HEALTHY"
			if tb.HardExceeded {
				state = "HARD BLOCKED"
			} else if tb.SoftTriggered {
				state = "SOFT DOWNGRADE"
			}
			fmt.Fprintf(&b, "%-18s %-18s $%11.5f $%11.5f %7.1f%% %-16s\n",
				tb.TenantID, tb.CostCenter, tb.HourlySpendUSD, tb.HourlyBudgetUSD, tb.HourlyUSDPct, state)
		}
	}

	return b.String()
}

// RenderMarkdown formats the demo report as GitHub-flavored Markdown.
func RenderMarkdown(rep *Report) string {
	var b strings.Builder
	s := rep.Summary

	fmt.Fprintln(&b, "# llm-cost-router — Executive Hybrid Routing & FinOps Report")
	fmt.Fprintln(&b)
	fmt.Fprintf(&b, "_Generated: `%s` | Mode: `%s`_\n\n", rep.GeneratedAt, rep.Mode)

	fmt.Fprintln(&b, "## FinOps Savings Summary")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "| Metric | Value |")
	fmt.Fprintln(&b, "|---|---:|")
	fmt.Fprintf(&b, "| Total Requests | %d |\n", s.TotalRequests)
	fmt.Fprintf(&b, "| Cache Hits | %d |\n", s.CacheHits)
	fmt.Fprintf(&b, "| Queue/5xx Spillovers | %d |\n", s.SpilloverRequests)
	fmt.Fprintf(&b, "| Soft-Budget Downgrades | %d |\n", s.DowngradedRequests)
	fmt.Fprintf(&b, "| Hard-Budget 429 Blocks | %d |\n", s.BudgetBlockedRequests)
	fmt.Fprintf(&b, "| Total Tokens | %d |\n", s.TotalTokens)
	fmt.Fprintf(&b, "| All-Frontier Baseline | $%.5f |\n", s.BaselineFrontierUSD)
	fmt.Fprintf(&b, "| Actual Routed Spend | $%.5f |\n", s.TotalEstimatedCostUSD)
	fmt.Fprintf(&b, "| **Net Savings vs. Frontier** | **$%.5f (%.1f%%)** |\n\n", s.TotalSavedVsFrontier, s.SavingsPct)

	fmt.Fprintln(&b, "## Workload Routing Trace")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "| # | Scenario | Tenant | HTTP | Backend | Reason | Cost (USD) | Saved (USD) |")
	fmt.Fprintln(&b, "|---:|---|---|---:|---|---|---:|---:|")
	for _, ev := range rep.Events {
		backend := ev.RoutedBackend
		if backend == "" {
			backend = "-"
		}
		fmt.Fprintf(&b, "| %d | %s | `%s` | `%d` | `%s` | `%s` | $%.5f | $%.5f |\n",
			ev.Step, ev.Scenario, ev.TenantID, ev.StatusCode, backend, ev.RouteReason, ev.EstimatedCostUSD, ev.SavedVsFrontierUSD)
	}
	return b.String()
}

// RenderJSON formats the demo report as indented JSON.
func RenderJSON(rep *Report) (string, error) {
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", err
	}
	return string(raw) + "\n", nil
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}
