// Package proxy implements the OpenAI-compatible HTTP AI Gateway with
// queue-aware hybrid spillover, tenant sliding-window budgets, deterministic
// response caching, SSE streaming passthrough, and strict security controls.
package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/budget"
	"github.com/clearspan-engineering/llm-cost-router/internal/config"
	"github.com/clearspan-engineering/llm-cost-router/internal/health"
	"github.com/clearspan-engineering/llm-cost-router/internal/ledger"
)

const (
	// MaxPayloadBytes bounds both incoming request bodies and upstream responses to 10 MiB.
	MaxPayloadBytes = 10 << 20 // 10 MiB
)

type tenantKeyEntry struct {
	tenant config.TenantConfig
	key    []byte
}

// Gateway is the HTTP handler implementing /v1/chat/completions, /v1/models,
// /healthz, /metrics, and /admin/summary.
type Gateway struct {
	cfg        *config.Config
	budgets    *budget.Tracker
	monitor    *health.Monitor
	ledger     *ledger.Ledger
	cache      *ResponseCache
	baseline   *config.BackendConfig
	httpClient *http.Client
	tenantKeys []tenantKeyEntry
	mux        *http.ServeMux
}

// NewGateway constructs a fully wired Gateway ready to serve traffic.
func NewGateway(cfg *config.Config, budgets *budget.Tracker, monitor *health.Monitor, ldg *ledger.Ledger) *Gateway {
	var cache *ResponseCache
	if cfg.Cache.Enabled {
		cache = NewResponseCache(
			true,
			time.Duration(cfg.Cache.TTLSeconds)*time.Second,
			cfg.Cache.MaxEntries,
			cfg.Cache.RequireZeroTemp(),
		)
	} else {
		cache = NewResponseCache(false, 0, 0, true)
	}

	var keys []tenantKeyEntry
	for _, t := range cfg.Tenants {
		if k := t.ResolveAPIKey(); k != "" {
			keys = append(keys, tenantKeyEntry{
				tenant: t,
				key:    []byte(k),
			})
		}
	}

	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// Strictly disable redirects on upstream inference calls (SSRF defense).
			return http.ErrUseLastResponse
		},
	}

	g := &Gateway{
		cfg:        cfg,
		budgets:    budgets,
		monitor:    monitor,
		ledger:     ldg,
		cache:      cache,
		baseline:   cfg.BaselineFrontierBackend(),
		httpClient: client,
		tenantKeys: keys,
		mux:        http.NewServeMux(),
	}

	g.mux.HandleFunc("/v1/chat/completions", g.handleChatCompletions)
	g.mux.HandleFunc("/v1/models", g.handleModels)
	g.mux.HandleFunc("/healthz", g.handleHealthz)
	g.mux.HandleFunc("/metrics", g.handleMetrics)
	g.mux.HandleFunc("/admin/summary", g.handleAdminSummary)
	return g
}

// ServeHTTP dispatches incoming HTTP requests to the gateway endpoints.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mux.ServeHTTP(w, r)
}

// Cache returns the gateway's response cache (for inspection/testing).
func (g *Gateway) Cache() *ResponseCache {
	return g.cache
}

type chatRequestMeta struct {
	Model       string          `json:"model"`
	Messages    json.RawMessage `json:"messages"`
	Stream      bool            `json:"stream"`
	Temperature *float64        `json:"temperature,omitempty"`
	MaxTokens   *int            `json:"max_tokens,omitempty"`
}

type usagePayload struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type nonStreamRespMeta struct {
	Usage   *usagePayload `json:"usage,omitempty"`
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices,omitempty"`
}

type sseChunkMeta struct {
	Usage   *usagePayload `json:"usage,omitempty"`
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices,omitempty"`
}

func (g *Gateway) authenticateTenant(r *http.Request) (tenantID, costCenter string, ok bool) {
	// If any tenants have API keys configured, enforce constant-time Bearer token auth.
	if len(g.tenantKeys) > 0 {
		authz := strings.TrimSpace(r.Header.Get("Authorization"))
		if !strings.HasPrefix(authz, "Bearer ") {
			return "", "", false
		}
		provided := []byte(strings.TrimSpace(strings.TrimPrefix(authz, "Bearer ")))
		if len(provided) == 0 {
			return "", "", false
		}

		// Compare against every configured key in constant time to avoid index timing leaks.
		matchedIdx := -1
		for i, tk := range g.tenantKeys {
			if subtle.ConstantTimeCompare(provided, tk.key) == 1 {
				matchedIdx = i
			}
		}
		if matchedIdx < 0 {
			return "", "", false
		}
		matched := g.tenantKeys[matchedIdx].tenant
		return matched.ID, matched.CostCenter, true
	}

	// Unauthenticated mode (no tenant API keys configured): map by X-Tenant-ID header.
	tid := strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
	if tid == "" {
		tid = "default"
	}
	if t, found := g.cfg.TenantByID(tid); found {
		return t.ID, t.CostCenter, true
	}
	return tid, "UNALLOCATED", true
}

func (g *Gateway) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeOpenAIError(w, http.StatusMethodNotAllowed, "invalid_request_error", "method_not_allowed", "only POST is supported on /v1/chat/completions")
		return
	}

	start := time.Now()
	reqID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	if reqID == "" {
		reqID = generateRequestID()
	}
	w.Header().Set("X-Request-ID", reqID)

	tenantID, costCenter, authed := g.authenticateTenant(r)
	if !authed {
		writeOpenAIError(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "missing or invalid Bearer API key")
		return
	}

	// Enforce strict 10 MiB request body cap.
	r.Body = http.MaxBytesReader(w, r.Body, MaxPayloadBytes)
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeOpenAIError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "payload_too_large", "request body exceeds 10 MiB limit")
			return
		}
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_body", "failed to read request body")
		return
	}

	var meta chatRequestMeta
	if err := json.Unmarshal(rawBody, &meta); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(meta.Model) == "" {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "missing_model", "field 'model' is required")
		return
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &rawMap); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "request body must be a JSON object")
		return
	}

	tier := strings.TrimSpace(r.Header.Get("X-LLM-Tier"))
	estPromptTokens := EstimatePromptTokens(meta.Messages)

	rule, matched := MatchRoute(g.cfg, meta.Model, tier, int(estPromptTokens))
	if !matched {
		writeOpenAIError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf("no routing rule matches model %q (tier=%q)", meta.Model, tier))
		return
	}

	// Estimate minimal cost for pre-flight budget check using primary backend.
	var estPreflightCost float64
	if primary, ok := g.cfg.BackendByID(rule.PrimaryBackend); ok {
		estPreflightCost = EstimateCostUSD(*primary, estPromptTokens, 0)
	}

	// 1. Evaluate tenant sliding-window budget.
	decision := g.budgets.Check(tenantID, estPreflightCost, estPromptTokens)
	if decision.HardBlocked {
		w.Header().Set("X-LLM-Router-Reason", "budget_hard_block")
		w.Header().Set("X-LLM-Router-Tenant", tenantID)
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "budget_exceeded", fmt.Sprintf("tenant %q exceeded budget cap: %s", tenantID, decision.Reason))
		_ = g.ledger.RecordEvent(ledger.Record{
			Timestamp:      time.Now().UTC().Format(time.RFC3339Nano),
			RequestID:      reqID,
			TenantID:       tenantID,
			CostCenter:     costCenter,
			RequestedModel: meta.Model,
			RouteReason:    "budget_hard_block",
			PromptTokens:   estPromptTokens,
			LatencyMS:      time.Since(start).Milliseconds(),
			StatusCode:     http.StatusTooManyRequests,
		})
		return
	}

	// 2. Check exact-match deterministic cache before hitting any upstream.
	cacheEligible := g.cache.Eligible(meta.Stream, meta.Temperature)
	var cacheKey string
	if cacheEligible {
		cacheKey = BuildCacheKey(tenantID, meta.Model, tier, meta.Messages, meta.Temperature, meta.MaxTokens)
		if entry, hit := g.cache.Get(cacheKey); hit {
			savedUSD := EstimateSavedUSD(g.baseline, 0, entry.PromptTokens, entry.CompletionTokens)
			w.Header().Set("Content-Type", entry.ContentType)
			w.Header().Set("X-LLM-Router-Backend", entry.RoutedBackend)
			w.Header().Set("X-LLM-Router-Model", entry.RoutedModel)
			w.Header().Set("X-LLM-Router-Reason", "cache_hit")
			w.Header().Set("X-LLM-Router-Spillover", "false")
			w.Header().Set("X-LLM-Router-Cache", "HIT")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(entry.Body)

			_ = g.ledger.RecordEvent(ledger.Record{
				Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
				RequestID:          reqID,
				TenantID:           tenantID,
				CostCenter:         costCenter,
				RequestedModel:     meta.Model,
				RoutedBackend:      entry.RoutedBackend,
				RoutedModel:        entry.RoutedModel,
				RouteReason:        "cache_hit",
				PromptTokens:       entry.PromptTokens,
				CompletionTokens:   entry.CompletionTokens,
				EstimatedCostUSD:   0,
				SavedVsFrontierUSD: savedUSD,
				LatencyMS:          time.Since(start).Milliseconds(),
				StatusCode:         http.StatusOK,
				CacheHit:           true,
			})
			return
		}
	}

	// 3. Build queue-aware / downgrade-aware candidate plan.
	downgradeTo := ""
	if decision.SoftTriggered && decision.DowngradeTo != "" {
		downgradeTo = decision.DowngradeTo
	}
	plan, err := BuildRoutePlan(g.cfg, g.monitor, rule, downgradeTo)
	if err != nil || len(plan.Candidates) == 0 {
		writeOpenAIError(w, http.StatusBadGateway, "server_error", "no_backend", fmt.Sprintf("unable to build route plan: %v", err))
		return
	}

	// 4. Execute upstream attempts with seamless failover on 429/5xx/network errors.
	routeReason := plan.InitialReason
	spillover := plan.Spillover
	downgraded := plan.Downgraded
	var lastErrMsg string
	lastStatus := http.StatusBadGateway

	for idx, backend := range plan.Candidates {
		if idx > 0 {
			spillover = true
		}

		resp, attemptErr := g.doUpstreamRequest(r.Context(), backend, rawMap, meta.Stream, reqID)
		if attemptErr != nil {
			g.monitor.RecordFailure(backend.ID, 0, attemptErr.Error())
			lastErrMsg = attemptErr.Error()
			lastStatus = http.StatusBadGateway
			routeReason = "upstream_error_failover"
			continue
		}

		// Fail over on 429 or 5xx when another candidate is available.
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			errPreview, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			g.monitor.RecordFailure(backend.ID, resp.StatusCode, strings.TrimSpace(string(errPreview)))
			lastStatus = resp.StatusCode
			lastErrMsg = fmt.Sprintf("backend %q returned HTTP %d", backend.ID, resp.StatusCode)
			if resp.StatusCode == http.StatusTooManyRequests {
				routeReason = "upstream_429_failover"
			} else {
				routeReason = "upstream_5xx_failover"
			}
			continue
		}

		// Non-2xx 4xx client error from upstream (do not retry/fail over; propagate safely).
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, MaxPayloadBytes))
			_ = resp.Body.Close()
			ct := resp.Header.Get("Content-Type")
			if ct == "" {
				ct = "application/json"
			}
			w.Header().Set("Content-Type", ct)
			w.Header().Set("X-LLM-Router-Backend", backend.ID)
			w.Header().Set("X-LLM-Router-Model", backend.Model)
			w.Header().Set("X-LLM-Router-Reason", routeReason)
			w.Header().Set("X-LLM-Router-Spillover", fmt.Sprintf("%t", spillover))
			w.Header().Set("X-LLM-Router-Cache", "MISS")
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(bodyBytes)

			_ = g.ledger.RecordEvent(ledger.Record{
				Timestamp:      time.Now().UTC().Format(time.RFC3339Nano),
				RequestID:      reqID,
				TenantID:       tenantID,
				CostCenter:     costCenter,
				RequestedModel: meta.Model,
				RoutedBackend:  backend.ID,
				RoutedModel:    backend.Model,
				RouteReason:    routeReason,
				Spillover:      spillover,
				Downgraded:     downgraded,
				PromptTokens:   estPromptTokens,
				LatencyMS:      time.Since(start).Milliseconds(),
				StatusCode:     resp.StatusCode,
				GenAISystem:    backend.Provider,
			})
			return
		}

		// Success (2xx)!
		g.monitor.RecordSuccess(backend.ID)
		w.Header().Set("X-LLM-Router-Backend", backend.ID)
		w.Header().Set("X-LLM-Router-Model", backend.Model)
		w.Header().Set("X-LLM-Router-Reason", routeReason)
		w.Header().Set("X-LLM-Router-Spillover", fmt.Sprintf("%t", spillover))
		w.Header().Set("X-LLM-Router-Downgraded", fmt.Sprintf("%t", downgraded))
		w.Header().Set("X-LLM-Router-Cache", "MISS")

		var promptToks, completionToks int64
		if meta.Stream {
			promptToks, completionToks = g.relaySSEStream(w, resp, estPromptTokens)
		} else {
			promptToks, completionToks = g.relayJSONResponse(w, resp, estPromptTokens, cacheEligible, cacheKey, backend)
		}

		actualCost := EstimateCostUSD(backend, promptToks, completionToks)
		savedUSD := EstimateSavedUSD(g.baseline, actualCost, promptToks, completionToks)
		g.budgets.Record(tenantID, actualCost, promptToks+completionToks)

		_ = g.ledger.RecordEvent(ledger.Record{
			Timestamp:          time.Now().UTC().Format(time.RFC3339Nano),
			RequestID:          reqID,
			TenantID:           tenantID,
			CostCenter:         costCenter,
			RequestedModel:     meta.Model,
			RoutedBackend:      backend.ID,
			RoutedModel:        backend.Model,
			RouteReason:        routeReason,
			Spillover:          spillover,
			Downgraded:         downgraded,
			PromptTokens:       promptToks,
			CompletionTokens:   completionToks,
			EstimatedCostUSD:   actualCost,
			SavedVsFrontierUSD: savedUSD,
			LatencyMS:          time.Since(start).Milliseconds(),
			StatusCode:         http.StatusOK,
			GenAISystem:        backend.Provider,
		})
		return
	}

	// All candidates exhausted.
	w.Header().Set("X-LLM-Router-Reason", "all_backends_failed")
	writeOpenAIError(w, lastStatus, "server_error", "upstream_unavailable", fmt.Sprintf("all candidate backends failed: %s", lastErrMsg))
	_ = g.ledger.RecordEvent(ledger.Record{
		Timestamp:      time.Now().UTC().Format(time.RFC3339Nano),
		RequestID:      reqID,
		TenantID:       tenantID,
		CostCenter:     costCenter,
		RequestedModel: meta.Model,
		RouteReason:    "all_backends_failed",
		Spillover:      spillover,
		Downgraded:     downgraded,
		PromptTokens:   estPromptTokens,
		LatencyMS:      time.Since(start).Milliseconds(),
		StatusCode:     lastStatus,
	})
}

func (g *Gateway) doUpstreamRequest(
	parentCtx context.Context,
	backend config.BackendConfig,
	rawMap map[string]json.RawMessage,
	stream bool,
	reqID string,
) (*http.Response, error) {
	allowClusterHTTP := backend.Type == config.BackendTypeLocalVLLM && backend.AllowInsecureHTTP
	targetURL := buildChatCompletionsURL(backend.BaseURL)
	if err := config.ValidateEndpointURL(targetURL, allowClusterHTTP); err != nil {
		return nil, fmt.Errorf("invalid upstream URL: %w", err)
	}

	// Copy map so rewriting model does not mutate across retries.
	outbound := make(map[string]json.RawMessage, len(rawMap)+1)
	for k, v := range rawMap {
		outbound[k] = v
	}
	modelBytes, err := json.Marshal(backend.Model)
	if err != nil {
		return nil, err
	}
	outbound["model"] = modelBytes
	if stream {
		if _, hasOpts := outbound["stream_options"]; !hasOpts {
			outbound["stream_options"] = json.RawMessage(`{"include_usage":true}`)
		}
	}

	bodyBytes, err := json.Marshal(outbound)
	if err != nil {
		return nil, err
	}

	timeout := time.Duration(backend.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = time.Duration(config.DefaultTimeoutSeconds) * time.Second
	}
	ctx, cancel := context.WithTimeout(parentCtx, timeout)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(bodyBytes))
	if err != nil {
		cancel()
		return nil, err
	}

	// Strict header sanitization: NEVER forward client Authorization, Cookie,
	// X-Api-Key, or arbitrary client headers to upstream providers.
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	req.Header.Set("X-Request-ID", reqID)

	if apiKey := backend.ResolveAPIKey(); apiKey != "" {
		headerName := backend.AuthHeader
		if headerName == "" {
			headerName = "Authorization"
		}
		req.Header.Set(headerName, backend.AuthPrefix+apiKey)
	}

	resp, err := g.httpClient.Do(req)
	if err != nil {
		cancel()
		return nil, err
	}
	// Reject 3xx redirects explicitly (CheckRedirect returns ErrUseLastResponse).
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		_ = resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("upstream returned disallowed redirect HTTP %d", resp.StatusCode)
	}
	// Wrap body so context cancel runs once body is closed.
	resp.Body = &cancelOnCloseReadCloser{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

func (g *Gateway) relayJSONResponse(
	w http.ResponseWriter,
	resp *http.Response,
	estPromptTokens int64,
	cacheEligible bool,
	cacheKey string,
	backend config.BackendConfig,
) (promptTokens, completionTokens int64) {
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, MaxPayloadBytes+1))
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, "server_error", "upstream_read_error", "failed reading upstream response")
		return estPromptTokens, 0
	}
	if len(bodyBytes) > MaxPayloadBytes {
		writeOpenAIError(w, http.StatusBadGateway, "server_error", "upstream_payload_too_large", "upstream response exceeded 10 MiB limit")
		return estPromptTokens, 0
	}

	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/json"
	}

	var parsed nonStreamRespMeta
	if err := json.Unmarshal(bodyBytes, &parsed); err == nil {
		if parsed.Usage != nil && (parsed.Usage.PromptTokens > 0 || parsed.Usage.CompletionTokens > 0) {
			promptTokens = parsed.Usage.PromptTokens
			completionTokens = parsed.Usage.CompletionTokens
		} else {
			promptTokens = estPromptTokens
			var sb strings.Builder
			for _, c := range parsed.Choices {
				sb.WriteString(c.Message.Content)
			}
			completionTokens = EstimateTextTokens(sb.String())
		}
	} else {
		promptTokens = estPromptTokens
		completionTokens = EstimateTextTokens(string(bodyBytes))
	}
	if promptTokens == 0 {
		promptTokens = estPromptTokens
	}

	if cacheEligible && cacheKey != "" {
		g.cache.Put(cacheKey, CacheEntry{
			Body:             bodyBytes,
			ContentType:      ct,
			RoutedBackend:    backend.ID,
			RoutedModel:      backend.Model,
			PromptTokens:     promptTokens,
			CompletionTokens: completionTokens,
		})
	}

	w.Header().Set("Content-Type", ct)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(bodyBytes)
	return promptTokens, completionTokens
}

func (g *Gateway) relaySSEStream(w http.ResponseWriter, resp *http.Response, estPromptTokens int64) (promptTokens, completionTokens int64) {
	defer resp.Body.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	flusher, canFlush := w.(http.Flusher)
	reader := bufio.NewReader(io.LimitReader(resp.Body, MaxPayloadBytes))

	var sawUsage bool
	var streamedText strings.Builder

	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			_, _ = w.Write(line)
			if canFlush {
				flusher.Flush()
			}
			trimmed := strings.TrimSpace(string(line))
			if strings.HasPrefix(trimmed, "data:") {
				payload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
				if payload != "" && payload != "[DONE]" {
					var chunk sseChunkMeta
					if json.Unmarshal([]byte(payload), &chunk) == nil {
						if chunk.Usage != nil && (chunk.Usage.PromptTokens > 0 || chunk.Usage.CompletionTokens > 0) {
							promptTokens = chunk.Usage.PromptTokens
							completionTokens = chunk.Usage.CompletionTokens
							sawUsage = true
						}
						for _, ch := range chunk.Choices {
							if ch.Delta.Content != "" {
								streamedText.WriteString(ch.Delta.Content)
							}
						}
					}
				}
			}
		}
		if err != nil {
			break
		}
	}

	if !sawUsage {
		promptTokens = estPromptTokens
		completionTokens = EstimateTextTokens(streamedText.String())
	}
	if promptTokens == 0 {
		promptTokens = estPromptTokens
	}
	return promptTokens, completionTokens
}

func (g *Gateway) handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeOpenAIError(w, http.StatusMethodNotAllowed, "invalid_request_error", "method_not_allowed", "only GET is supported on /v1/models")
		return
	}
	type modelObj struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		OwnedBy string `json:"owned_by"`
	}
	seen := make(map[string]struct{})
	var list []modelObj
	for _, route := range g.cfg.Routes {
		if route.ModelAlias == "*" {
			continue
		}
		if _, ok := seen[route.ModelAlias]; ok {
			continue
		}
		seen[route.ModelAlias] = struct{}{}
		list = append(list, modelObj{
			ID:      route.ModelAlias,
			Object:  "model",
			OwnedBy: "llm-cost-router",
		})
	}
	for _, b := range g.cfg.Backends {
		if _, ok := seen[b.Model]; ok {
			continue
		}
		seen[b.Model] = struct{}{}
		list = append(list, modelObj{
			ID:      b.Model,
			Object:  "model",
			OwnedBy: b.Provider,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   list,
	})
}

func (g *Gateway) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	snap := g.monitor.Snapshot()
	anyHealthy := false
	for _, h := range snap {
		if h.Healthy && !h.CircuitOpen {
			anyHealthy = true
			break
		}
	}
	status := "ok"
	code := http.StatusOK
	if !anyHealthy && len(snap) > 0 {
		status = "degraded"
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{
		"status":   status,
		"backends": snap,
	})
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	g.ledger.WritePrometheusMetrics(w, g.monitor.Snapshot(), g.budgets.AllSnapshots())
}

func (g *Gateway) handleAdminSummary(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"summary":       g.ledger.Summary(),
		"budgets":       g.budgets.AllSnapshots(),
		"backends":      g.monitor.Snapshot(),
		"cache_entries": g.cache.Len(),
		"recent":        g.ledger.Recent(25),
	})
}

func buildChatCompletionsURL(baseURL string) string {
	trimmed := strings.TrimRight(baseURL, "/")
	if strings.HasSuffix(trimmed, "/chat/completions") {
		return trimmed
	}
	if strings.HasSuffix(trimmed, "/v1") {
		return trimmed + "/chat/completions"
	}
	return trimmed + "/v1/chat/completions"
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeOpenAIError(w http.ResponseWriter, status int, errType, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    errType,
			"code":    code,
		},
	})
}

func generateRequestID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("req-%d", time.Now().UnixNano())
	}
	return "req-" + hex.EncodeToString(b[:])
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnCloseReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
