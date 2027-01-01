package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/budget"
	"github.com/clearspan-engineering/llm-cost-router/internal/config"
	"github.com/clearspan-engineering/llm-cost-router/internal/health"
	"github.com/clearspan-engineering/llm-cost-router/internal/ledger"
)

type testHarness struct {
	gw            *Gateway
	server        *httptest.Server
	vllmServer    *httptest.Server
	frontierSrv   *httptest.Server
	monitor       *health.Monitor
	budgets       *budget.Tracker
	ledger        *ledger.Ledger
	ledgerPath    string
	vllmKVMilli   atomic.Int64
	vllmWaiting   atomic.Int64
	vllmForce503  atomic.Bool
	vllmHits      atomic.Int64
	frontierHits  atomic.Int64
	lastUpAuth    atomic.Value
	lastUpCookie  atomic.Value
	lastUpTenantH atomic.Value
	lastUpModel   atomic.Value
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	h := &testHarness{}
	h.vllmKVMilli.Store(300) // 30%
	h.vllmWaiting.Store(2)

	t.Setenv("TEST_FRONTIER_KEY", "upstream-secret-frontier-key")
	t.Setenv("TEST_TENANT_A_KEY", "client-secret-key-a")
	t.Setenv("TEST_TENANT_B_KEY", "client-secret-key-b")

	h.vllmServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			fmt.Fprintf(w, "vllm:kv_cache_usage_perc %.3f\nvllm:num_requests_waiting %d\n",
				float64(h.vllmKVMilli.Load())/1000.0, h.vllmWaiting.Load())
		case "/v1/chat/completions":
			h.vllmHits.Add(1)
			h.lastUpAuth.Store(r.Header.Get("Authorization"))
			h.lastUpCookie.Store(r.Header.Get("Cookie"))
			h.lastUpTenantH.Store(r.Header.Get("X-Tenant-ID"))
			if h.vllmForce503.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"vllm overloaded"}`))
				return
			}
			serveTestCompletion(w, r, &h.lastUpModel, "meta-llama/Llama-3.1-8B-Instruct", 500, 200, true)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	h.frontierSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.frontierHits.Add(1)
		h.lastUpAuth.Store(r.Header.Get("Authorization"))
		h.lastUpCookie.Store(r.Header.Get("Cookie"))
		h.lastUpTenantH.Store(r.Header.Get("X-Tenant-ID"))
		serveTestCompletion(w, r, &h.lastUpModel, "gpt-4o", 1000, 400, true)
	}))

	onlyZero := true
	h.ledgerPath = filepath.Join(t.TempDir(), "focus.ndjson")
	cfg := &config.Config{
		Version:                "1.0",
		DefaultFrontierBackend: "frontier-api",
		Cache: config.CacheConfig{
			Enabled:      true,
			TTLSeconds:   120,
			MaxEntries:   64,
			OnlyZeroTemp: &onlyZero,
		},
		HealthCheck: config.HealthCheckConfig{
			IntervalSeconds:  60,
			TimeoutSeconds:   2,
			CooldownSeconds:  30,
			FailureThreshold: 2,
		},
		Backends: []config.BackendConfig{
			{
				ID:              "vllm-local",
				Type:            config.BackendTypeLocalVLLM,
				Provider:        "vllm",
				BaseURL:         h.vllmServer.URL,
				MetricsURL:      h.vllmServer.URL + "/metrics",
				Model:           "meta-llama/Llama-3.1-8B-Instruct",
				InputCostPer1M:  0.10,
				OutputCostPer1M: 0.20,
				TimeoutSeconds:  5,
				MaxKVCachePct:   85.0,
				MaxWaitingQueue: 16,
			},
			{
				ID:              "frontier-api",
				Type:            config.BackendTypeFrontier,
				Provider:        "openai",
				BaseURL:         h.frontierSrv.URL,
				Model:           "gpt-4o",
				APIKeyEnv:       "TEST_FRONTIER_KEY",
				AuthHeader:      "Authorization",
				AuthPrefix:      "Bearer ",
				InputCostPer1M:  2.50,
				OutputCostPer1M: 10.00,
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
				Name:             "reasoning",
				ModelAlias:       "enterprise-reasoning",
				PrimaryBackend:   "frontier-api",
				FallbackBackends: []string{"vllm-local"},
				EnableSpillover:  false,
			},
		},
		Tenants: []config.TenantConfig{
			{
				ID:               "tenant-a",
				CostCenter:       "CC-100",
				APIKeyEnv:        "TEST_TENANT_A_KEY",
				HourlyBudgetUSD:  5.00,
				DailyBudgetUSD:   50.00,
				SoftThresholdPct: 80.0,
				DowngradeTo:      "vllm-local",
			},
			{
				ID:               "tenant-b",
				CostCenter:       "CC-200",
				APIKeyEnv:        "TEST_TENANT_B_KEY",
				HourlyBudgetUSD:  0.008, // 1 frontier reasoning call = $0.0065 (81.25% -> triggers soft downgrade!)
				DailyBudgetUSD:   1.00,
				SoftThresholdPct: 80.0,
				DowngradeTo:      "vllm-local",
			},
		},
	}

	var err error
	h.ledger, err = ledger.New(h.ledgerPath, 100)
	if err != nil {
		t.Fatalf("init ledger: %v", err)
	}
	h.budgets = budget.NewTracker(cfg.Tenants)
	h.monitor = health.NewMonitor(cfg)
	h.monitor.ProbeAll(context.Background())

	h.gw = NewGateway(cfg, h.budgets, h.monitor, h.ledger)
	h.server = httptest.NewServer(h.gw)

	t.Cleanup(func() {
		h.server.Close()
		h.vllmServer.Close()
		h.frontierSrv.Close()
		_ = h.ledger.Close()
	})
	return h
}

func serveTestCompletion(w http.ResponseWriter, r *http.Request, lastModel *atomic.Value, defaultModel string, pTok, cTok int64, includeStreamUsage bool) {
	raw, _ := io.ReadAll(r.Body)
	var req struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	_ = json.Unmarshal(raw, &req)
	lastModel.Store(req.Model)

	if req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		fmt.Fprintf(w, "data: {\"id\":\"cmpl-1\",\"choices\":[{\"delta\":{\"content\":\"Hello \"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		fmt.Fprintf(w, "data: {\"id\":\"cmpl-1\",\"choices\":[{\"delta\":{\"content\":\"world from stream!\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		if includeStreamUsage {
			fmt.Fprintf(w, "data: {\"id\":\"cmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d,\"total_tokens\":%d}}\n\n", pTok, cTok, pTok+cTok)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":    "cmpl-json",
		"model": defaultModel,
		"choices": []map[string]any{
			{"index": 0, "message": map[string]string{"role": "assistant", "content": "ok"}},
		},
		"usage": map[string]int64{
			"prompt_tokens":     pTok,
			"completion_tokens": cTok,
			"total_tokens":      pTok + cTok,
		},
	})
}

func (h *testHarness) postChat(t *testing.T, bearer, model string, temp float64, stream bool, prompt string, extraHeaders map[string]string) *http.Response {
	t.Helper()
	payload := map[string]any{
		"model":       model,
		"temperature": temp,
		"stream":      stream,
		"messages":    []map[string]string{{"role": "user", "content": prompt}},
	}
	raw, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPost, h.server.URL+"/v1/chat/completions", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http do: %v", err)
	}
	return resp
}

func TestGatewayAuthAndHeaderScrubbing(t *testing.T) {
	h := newTestHarness(t)

	// Missing / wrong key must return 401.
	resp := h.postChat(t, "wrong-key", "enterprise-fast", 0.2, false, "hi", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad key, got %d", resp.StatusCode)
	}

	// Valid client key routes to frontier, scrubs client Authorization/Cookie/X-Tenant-ID,
	// and injects upstream provider key from TEST_FRONTIER_KEY.
	resp = h.postChat(t, "client-secret-key-a", "enterprise-reasoning", 0.2, false, "explain quotas", map[string]string{
		"Cookie":      "session=top-secret",
		"X-Tenant-ID": "spoofed-tenant",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if got := h.lastUpAuth.Load(); got != "Bearer upstream-secret-frontier-key" {
		t.Fatalf("expected upstream provider key, got %q", got)
	}
	if got := h.lastUpCookie.Load(); got != "" {
		t.Fatalf("expected Cookie scrubbed before upstream, got %q", got)
	}
	if got := h.lastUpTenantH.Load(); got != "" {
		t.Fatalf("expected X-Tenant-ID scrubbed before upstream, got %q", got)
	}
	if got := h.lastUpModel.Load(); got != "gpt-4o" {
		t.Fatalf("expected upstream model rewritten to gpt-4o, got %q", got)
	}
}

func TestGatewayNonStreamCacheAndTenantIsolation(t *testing.T) {
	h := newTestHarness(t)

	// First deterministic (temp=0) request for tenant-a -> MISS, hits vllm-local.
	r1 := h.postChat(t, "client-secret-key-a", "enterprise-fast", 0, false, "deterministic prompt", nil)
	r1.Body.Close()
	if r1.StatusCode != http.StatusOK || r1.Header.Get("X-LLM-Router-Cache") != "MISS" {
		t.Fatalf("expected 200 cache MISS, got %d %s", r1.StatusCode, r1.Header.Get("X-LLM-Router-Cache"))
	}
	if h.vllmHits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit, got %d", h.vllmHits.Load())
	}

	// Repeat for tenant-a -> HIT, zero upstream calls.
	r2 := h.postChat(t, "client-secret-key-a", "enterprise-fast", 0, false, "deterministic prompt", nil)
	r2.Body.Close()
	if r2.StatusCode != http.StatusOK || r2.Header.Get("X-LLM-Router-Cache") != "HIT" {
		t.Fatalf("expected 200 cache HIT, got %d %s", r2.StatusCode, r2.Header.Get("X-LLM-Router-Cache"))
	}
	if h.vllmHits.Load() != 1 {
		t.Fatalf("expected still 1 upstream hit after cache hit, got %d", h.vllmHits.Load())
	}

	// Same exact prompt from tenant-b MUST NOT hit tenant-a's cache entry!
	r3 := h.postChat(t, "client-secret-key-b", "enterprise-fast", 0, false, "deterministic prompt", nil)
	r3.Body.Close()
	if r3.Header.Get("X-LLM-Router-Cache") != "MISS" {
		t.Fatalf("cross-tenant cache leak detected! got %s", r3.Header.Get("X-LLM-Router-Cache"))
	}
}

func TestGatewaySSEStreamingPassthrough(t *testing.T) {
	h := newTestHarness(t)

	resp := h.postChat(t, "client-secret-key-a", "enterprise-fast", 0.3, true, "stream test", nil)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 SSE, got %d", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %q", resp.Header.Get("Content-Type"))
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "Hello ") || !strings.Contains(string(body), "data: [DONE]") {
		t.Fatalf("unexpected SSE stream body: %s", string(body))
	}

	recent := h.ledger.Recent(1)
	if len(recent) != 1 || recent[0].PromptTokens != 500 || recent[0].CompletionTokens != 200 {
		t.Fatalf("expected SSE usage tokens 500/200 recorded in ledger, got %+v", recent)
	}
}

func TestGatewayKVCacheSpilloverAnd503Failover(t *testing.T) {
	h := newTestHarness(t)

	// 1. Spike vLLM KV cache to 92% -> proactive spillover to frontier-api.
	h.vllmKVMilli.Store(920)
	h.monitor.ProbeAll(context.Background())

	resp := h.postChat(t, "client-secret-key-a", "enterprise-fast", 0.2, false, "spillover test", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 via spillover, got %d", resp.StatusCode)
	}
	if resp.Header.Get("X-LLM-Router-Backend") != "frontier-api" || resp.Header.Get("X-LLM-Router-Reason") != "kv_cache_spillover" {
		t.Fatalf("expected kv_cache_spillover to frontier-api, got backend=%s reason=%s",
			resp.Header.Get("X-LLM-Router-Backend"), resp.Header.Get("X-LLM-Router-Reason"))
	}

	// 2. Recover vLLM KV cache to 25%, then force HTTP 503 -> transparent mid-request failover to frontier-api!
	h.vllmKVMilli.Store(250)
	h.monitor.ProbeAll(context.Background())
	h.vllmForce503.Store(true)

	resp2 := h.postChat(t, "client-secret-key-a", "enterprise-fast", 0.2, false, "failover test", nil)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 via 503 failover, got %d", resp2.StatusCode)
	}
	if resp2.Header.Get("X-LLM-Router-Backend") != "frontier-api" || resp2.Header.Get("X-LLM-Router-Reason") != "upstream_5xx_failover" {
		t.Fatalf("expected upstream_5xx_failover, got backend=%s reason=%s",
			resp2.Header.Get("X-LLM-Router-Backend"), resp2.Header.Get("X-LLM-Router-Reason"))
	}
}

func TestGatewaySoftBudgetDowngradeAndHardBudget429Block(t *testing.T) {
	h := newTestHarness(t)

	// Call 1 for tenant-b on enterprise-reasoning -> frontier-api ($0.0065 / $0.0080 = 81.25% > 80% soft cap).
	r1 := h.postChat(t, "client-secret-key-b", "enterprise-reasoning", 0.2, false, "step 1", nil)
	r1.Body.Close()
	if r1.StatusCode != http.StatusOK || r1.Header.Get("X-LLM-Router-Backend") != "frontier-api" {
		t.Fatalf("expected first reasoning call on frontier-api, got %d %s", r1.StatusCode, r1.Header.Get("X-LLM-Router-Backend"))
	}

	// Call 2 for tenant-b on enterprise-reasoning -> soft threshold crossed -> automatically downgraded to vllm-local!
	r2 := h.postChat(t, "client-secret-key-b", "enterprise-reasoning", 0.2, false, "step 2", nil)
	r2.Body.Close()
	if r2.StatusCode != http.StatusOK || r2.Header.Get("X-LLM-Router-Backend") != "vllm-local" {
		t.Fatalf("expected soft-budget downgrade to vllm-local, got %d backend=%s reason=%s",
			r2.StatusCode, r2.Header.Get("X-LLM-Router-Backend"), r2.Header.Get("X-LLM-Router-Reason"))
	}
	if r2.Header.Get("X-LLM-Router-Downgraded") != "true" {
		t.Fatalf("expected X-LLM-Router-Downgraded=true, got %q", r2.Header.Get("X-LLM-Router-Downgraded"))
	}

	// Push tenant-b past 100% hard cap -> Call 3 must be blocked with 429 before touching any upstream.
	h.budgets.Record("tenant-b", 0.003, 100)
	beforeVLLM := h.vllmHits.Load()
	beforeFrontier := h.frontierHits.Load()

	r3 := h.postChat(t, "client-secret-key-b", "enterprise-reasoning", 0.2, false, "step 3", nil)
	r3.Body.Close()
	if r3.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 hard budget block, got %d", r3.StatusCode)
	}
	if h.vllmHits.Load() != beforeVLLM || h.frontierHits.Load() != beforeFrontier {
		t.Fatal("hard-blocked request must not contact upstream backends")
	}
}

func TestGatewayAdminEndpointsFocusLedgerAndConcurrency(t *testing.T) {
	h := newTestHarness(t)

	// Run concurrent workload to validate race safety.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r := h.postChat(t, "client-secret-key-a", "enterprise-fast", 0.2, idx%2 == 0, fmt.Sprintf("concurrent-%d", idx), nil)
			_, _ = io.ReadAll(r.Body)
			_ = r.Body.Close()
		}(i)
	}
	wg.Wait()

	// Check /v1/models
	resp, err := http.Get(h.server.URL + "/v1/models")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/models failed: %v %+v", err, resp)
	}
	resp.Body.Close()

	// Check /healthz
	resp, err = http.Get(h.server.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz failed: %v %+v", err, resp)
	}
	resp.Body.Close()

	// Check /metrics
	resp, err = http.Get(h.server.URL + "/metrics")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics failed: %v %+v", err, resp)
	}
	metricsBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(metricsBody), "llm_router_requests_total 8") {
		t.Fatalf("expected 8 requests in /metrics, got:\n%s", string(metricsBody))
	}

	// Check /admin/summary
	resp, err = http.Get(h.server.URL + "/admin/summary")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /admin/summary failed: %v %+v", err, resp)
	}
	resp.Body.Close()

	// Check FOCUS 1.1 NDJSON ledger file exists with mode 0600 and 8 lines.
	fi, err := os.Stat(h.ledgerPath)
	if err != nil {
		t.Fatalf("stat ledger: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 ledger permissions, got %04o", fi.Mode().Perm())
	}
	raw, _ := os.ReadFile(h.ledgerPath)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 8 {
		t.Fatalf("expected 8 NDJSON records, got %d", len(lines))
	}
}

func TestCacheLRUEvictionAndTTLExpiry(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	c := NewResponseCacheWithClock(true, 10*time.Second, 2, true, func() time.Time { return now })

	c.Put("k1", CacheEntry{Body: []byte("v1"), ContentType: "application/json"})
	c.Put("k2", CacheEntry{Body: []byte("v2"), ContentType: "application/json"})
	// Touch k1 so k2 becomes LRU.
	if _, ok := c.Get("k1"); !ok {
		t.Fatal("expected k1 hit")
	}
	c.Put("k3", CacheEntry{Body: []byte("v3"), ContentType: "application/json"})
	if _, ok := c.Get("k2"); ok {
		t.Fatal("expected k2 evicted by LRU cap")
	}
	if _, ok := c.Get("k1"); !ok {
		t.Fatal("expected k1 retained")
	}

	// Expire TTL.
	now = now.Add(11 * time.Second)
	if _, ok := c.Get("k1"); ok {
		t.Fatal("expected k1 expired after TTL")
	}
}

func TestGatewayRedirectBlockedAndSSEFallbackTokenEstimation(t *testing.T) {
	// Upstream 1 attempts an SSRF redirect (302); Upstream 2 streams SSE without usage chunk.
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirectSrv.Close()

	var lastModel atomic.Value
	sseNoUsageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveTestCompletion(w, r, &lastModel, "fallback-model", 0, 0, false)
	}))
	defer sseNoUsageSrv.Close()

	cfg := &config.Config{
		Version: "1.0",
		HealthCheck: config.HealthCheckConfig{
			IntervalSeconds:  60,
			TimeoutSeconds:   2,
			CooldownSeconds:  30,
			FailureThreshold: 1,
		},
		Backends: []config.BackendConfig{
			{
				ID:             "bad-redirect",
				Type:           config.BackendTypeLocalVLLM,
				BaseURL:        redirectSrv.URL,
				Model:          "m1",
				TimeoutSeconds: 5,
			},
			{
				ID:              "sse-fallback",
				Type:            config.BackendTypeFrontier,
				BaseURL:         sseNoUsageSrv.URL,
				Model:           "fallback-model",
				InputCostPer1M:  1.0,
				OutputCostPer1M: 2.0,
				TimeoutSeconds:  5,
			},
		},
		Routes: []config.RouteRule{
			{
				Name:             "r1",
				ModelAlias:       "test-alias",
				PrimaryBackend:   "bad-redirect",
				FallbackBackends: []string{"sse-fallback"},
				EnableSpillover:  true,
			},
		},
	}

	ldg, _ := ledger.New("", 10)
	gw := NewGateway(cfg, budget.NewTracker(nil), health.NewMonitor(cfg), ldg)
	srv := httptest.NewServer(gw)
	defer srv.Close()

	payload := `{"model":"test-alias","stream":true,"messages":[{"role":"user","content":"hello streaming fallback"}]}`
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatalf("post failed: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected failover to sse-fallback with 200, got %d", resp.StatusCode)
	}
	if resp.Header.Get("X-LLM-Router-Backend") != "sse-fallback" {
		t.Fatalf("expected sse-fallback backend, got %q", resp.Header.Get("X-LLM-Router-Backend"))
	}
	recent := ldg.Recent(1)
	if len(recent) != 1 || recent[0].PromptTokens <= 0 || recent[0].CompletionTokens <= 0 {
		t.Fatalf("expected fallback token estimation > 0, got %+v", recent)
	}

	// Verify >10 MiB payload is rejected with 413 Request Entity Too Large.
	huge := bytes.Repeat([]byte("a"), MaxPayloadBytes+1024)
	respHuge, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", bytes.NewReader(huge))
	if err != nil {
		t.Fatalf("post huge failed: %v", err)
	}
	respHuge.Body.Close()
	if respHuge.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for >10 MiB body, got %d", respHuge.StatusCode)
	}
}
