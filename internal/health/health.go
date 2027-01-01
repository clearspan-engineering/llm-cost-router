// Package health monitors self-hosted vLLM/SGLang inference cluster saturation
// (KV-cache utilization and waiting request queues) and maintains per-backend
// circuit breakers for upstream 429/5xx failures.
package health

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/config"
)

const maxMetricsBodyBytes = 2 << 20 // 2 MiB

// BackendHealth is a point-in-time health and saturation snapshot of a backend.
type BackendHealth struct {
	BackendID           string    `json:"backend_id"`
	Type                string    `json:"type"`
	Healthy             bool      `json:"healthy"`
	Saturated           bool      `json:"saturated"`
	SaturationReason    string    `json:"saturation_reason,omitempty"`
	CircuitOpen         bool      `json:"circuit_open"`
	CircuitOpenUntil    time.Time `json:"circuit_open_until,omitempty"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	KVCacheUsagePct     float64   `json:"kv_cache_usage_pct"`
	WaitingQueue        int       `json:"waiting_queue"`
	MaxKVCachePct       float64   `json:"max_kv_cache_pct,omitempty"`
	MaxWaitingQueue     int       `json:"max_waiting_queue,omitempty"`
	LastProbeAt         time.Time `json:"last_probe_at,omitempty"`
	LastError           string    `json:"last_error,omitempty"`
}

type backendState struct {
	cfg    config.BackendConfig
	status BackendHealth
}

// Monitor tracks live vLLM/SGLang Prometheus saturation metrics and per-backend
// circuit-breaker state.
type Monitor struct {
	mu               sync.RWMutex
	states           map[string]*backendState
	client           *http.Client
	interval         time.Duration
	cooldown         time.Duration
	failureThreshold int
	now              func() time.Time
}

// NewMonitor initializes a Monitor from a validated Config.
func NewMonitor(cfg *config.Config) *Monitor {
	return NewMonitorWithClock(cfg, time.Now)
}

// NewMonitorWithClock initializes a Monitor with an injectable clock for testing.
func NewMonitorWithClock(cfg *config.Config, nowFn func() time.Time) *Monitor {
	if nowFn == nil {
		nowFn = time.Now
	}
	timeout := time.Duration(cfg.HealthCheck.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	interval := time.Duration(cfg.HealthCheck.IntervalSeconds) * time.Second
	if interval <= 0 {
		interval = 10 * time.Second
	}
	cooldown := time.Duration(cfg.HealthCheck.CooldownSeconds) * time.Second
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	threshold := cfg.HealthCheck.FailureThreshold
	if threshold <= 0 {
		threshold = config.DefaultFailureThreshold
	}

	client := &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// Prevent SSRF via 3xx redirect chaining.
			return http.ErrUseLastResponse
		},
	}

	states := make(map[string]*backendState, len(cfg.Backends))
	for _, b := range cfg.Backends {
		bc := b
		states[bc.ID] = &backendState{
			cfg: bc,
			status: BackendHealth{
				BackendID:       bc.ID,
				Type:            string(bc.Type),
				Healthy:         true,
				MaxKVCachePct:   bc.MaxKVCachePct,
				MaxWaitingQueue: bc.MaxWaitingQueue,
			},
		}
	}

	return &Monitor{
		states:           states,
		client:           client,
		interval:         interval,
		cooldown:         cooldown,
		failureThreshold: threshold,
		now:              nowFn,
	}
}

// Start runs an immediate saturation probe followed by periodic background
// probes until ctx is canceled.
func (m *Monitor) Start(ctx context.Context) {
	m.ProbeAll(ctx)
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.ProbeAll(ctx)
		}
	}
}

// ProbeAll runs on-demand saturation probes for all backends that define a metricsUrl.
func (m *Monitor) ProbeAll(ctx context.Context) {
	m.mu.RLock()
	ids := make([]string, 0, len(m.states))
	for id, st := range m.states {
		if st.cfg.MetricsURL != "" {
			ids = append(ids, id)
		}
	}
	m.mu.RUnlock()

	for _, id := range ids {
		m.Probe(ctx, id)
	}
}

// Probe fetches and parses Prometheus saturation metrics for a single backend.
func (m *Monitor) Probe(ctx context.Context, backendID string) BackendHealth {
	m.mu.RLock()
	st, ok := m.states[backendID]
	if !ok {
		m.mu.RUnlock()
		return BackendHealth{BackendID: backendID, Healthy: false, LastError: "unknown backend"}
	}
	cfg := st.cfg
	m.mu.RUnlock()

	if cfg.MetricsURL == "" {
		return m.Status(backendID)
	}

	allowClusterHTTP := cfg.Type == config.BackendTypeLocalVLLM && cfg.AllowInsecureHTTP
	if err := config.ValidateEndpointURL(cfg.MetricsURL, allowClusterHTTP); err != nil {
		m.applyProbeError(backendID, fmt.Sprintf("invalid metrics URL: %v", err))
		return m.Status(backendID)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.MetricsURL, nil)
	if err != nil {
		m.applyProbeError(backendID, fmt.Sprintf("build probe request: %v", err))
		return m.Status(backendID)
	}
	req.Header.Set("Accept", "text/plain; version=0.0.4")

	resp, err := m.client.Do(req)
	if err != nil {
		m.applyProbeError(backendID, fmt.Sprintf("probe request failed: %v", err))
		return m.Status(backendID)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		m.applyProbeError(backendID, fmt.Sprintf("probe rejected redirect HTTP %d", resp.StatusCode))
		return m.Status(backendID)
	}
	if resp.StatusCode != http.StatusOK {
		m.applyProbeError(backendID, fmt.Sprintf("probe returned HTTP %d", resp.StatusCode))
		return m.Status(backendID)
	}

	kvPct, waiting, err := ParsePrometheusMetrics(io.LimitReader(resp.Body, maxMetricsBodyBytes))
	if err != nil {
		m.applyProbeError(backendID, fmt.Sprintf("parse metrics: %v", err))
		return m.Status(backendID)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	st = m.states[backendID]
	now := m.now().UTC()
	st.status.LastProbeAt = now
	st.status.LastError = ""
	st.status.Healthy = true
	st.status.KVCacheUsagePct = kvPct
	st.status.WaitingQueue = waiting
	st.status.Saturated, st.status.SaturationReason = evaluateSaturation(cfg, kvPct, waiting)
	return m.snapshotLocked(st, now)
}

func (m *Monitor) applyProbeError(backendID, errMsg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.states[backendID]
	if !ok {
		return
	}
	now := m.now().UTC()
	st.status.LastProbeAt = now
	st.status.LastError = errMsg
	st.status.Healthy = false
}

// ParsePrometheusMetrics extracts vLLM / SGLang KV-cache usage percentage (0..100)
// and waiting request queue depth from Prometheus text exposition format.
func ParsePrometheusMetrics(r io.Reader) (kvCachePct float64, waitingQueue int, err error) {
	scanner := bufio.NewScanner(r)
	// Allow moderately long metric lines with many labels, still bounded.
	scanner.Buffer(make([]byte, 0, 16*1024), 256*1024)

	var maxKV float64
	var sawKV bool
	var totalWaiting float64

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, val, ok := parsePrometheusSample(line)
		if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		switch name {
		case "vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc", "sglang:token_usage":
			pct := val
			// Standard vLLM reports kv_cache_usage_perc as a ratio [0.0, 1.0].
			if pct >= 0 && pct <= 1.0 {
				pct *= 100.0
			}
			if !sawKV || pct > maxKV {
				maxKV = pct
				sawKV = true
			}
		case "vllm:num_requests_waiting", "sglang:num_queue_reqs":
			if val > 0 {
				totalWaiting += val
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, 0, err
	}
	return maxKV, int(math.Round(totalWaiting)), nil
}

func parsePrometheusSample(line string) (metricName string, value float64, ok bool) {
	// Formats:
	//   metric_name 0.85
	//   metric_name{label="value"} 0.85 1700000000
	var rest string
	if braceIdx := strings.IndexByte(line, '{'); braceIdx != -1 {
		metricName = strings.TrimSpace(line[:braceIdx])
		closeIdx := strings.LastIndexByte(line, '}')
		if closeIdx <= braceIdx {
			return "", 0, false
		}
		rest = strings.TrimSpace(line[closeIdx+1:])
	} else {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return "", 0, false
		}
		metricName = fields[0]
		rest = fields[1]
	}

	fields := strings.Fields(rest)
	if len(fields) == 0 || metricName == "" {
		return "", 0, false
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return "", 0, false
	}
	return metricName, v, true
}

func evaluateSaturation(cfg config.BackendConfig, kvPct float64, waiting int) (bool, string) {
	if cfg.MaxKVCachePct > 0 && kvPct >= cfg.MaxKVCachePct {
		return true, fmt.Sprintf("kv_cache_spillover (%.1f%% >= %.1f%%)", kvPct, cfg.MaxKVCachePct)
	}
	if cfg.MaxWaitingQueue > 0 && waiting >= cfg.MaxWaitingQueue {
		return true, fmt.Sprintf("queue_spillover (%d >= %d waiting)", waiting, cfg.MaxWaitingQueue)
	}
	return false, ""
}

// RecordFailure tracks an upstream failure (network error, 429, or 5xx) and
// opens the backend's circuit breaker once consecutive failures reach threshold.
func (m *Monitor) RecordFailure(backendID string, statusCode int, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.states[backendID]
	if !ok {
		return
	}
	now := m.now().UTC()
	st.status.ConsecutiveFailures++
	if statusCode > 0 {
		st.status.LastError = fmt.Sprintf("upstream HTTP %d: %s", statusCode, reason)
	} else {
		st.status.LastError = reason
	}
	if st.status.ConsecutiveFailures >= m.failureThreshold {
		st.status.CircuitOpen = true
		st.status.CircuitOpenUntil = now.Add(m.cooldown)
		st.status.Healthy = false
	}
}

// RecordSuccess clears consecutive failures and closes any open circuit breaker.
func (m *Monitor) RecordSuccess(backendID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.states[backendID]
	if !ok {
		return
	}
	st.status.ConsecutiveFailures = 0
	st.status.CircuitOpen = false
	st.status.CircuitOpenUntil = time.Time{}
	st.status.Healthy = true
	st.status.LastError = ""
}

// IsAvailable reports whether a backend is eligible to receive primary traffic
// (circuit closed, probe healthy, and below saturation thresholds). If not, it
// returns a machine-readable spillover/routing reason.
func (m *Monitor) IsAvailable(backendID string) (bool, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.states[backendID]
	if !ok {
		return false, "unknown_backend"
	}
	now := m.now().UTC()
	snap := m.snapshotLocked(st, now)
	if snap.CircuitOpen {
		return false, "circuit_open_spillover"
	}
	if !snap.Healthy {
		return false, "unhealthy_backend_spillover"
	}
	if snap.Saturated {
		if strings.HasPrefix(snap.SaturationReason, "queue_spillover") {
			return false, "queue_spillover"
		}
		return false, "kv_cache_spillover"
	}
	return true, "healthy"
}

// Status returns the current health snapshot for one backend.
func (m *Monitor) Status(backendID string) BackendHealth {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.states[backendID]
	if !ok {
		return BackendHealth{BackendID: backendID, Healthy: false}
	}
	return m.snapshotLocked(st, m.now().UTC())
}

// Snapshot returns health snapshots for all configured backends.
func (m *Monitor) Snapshot() map[string]BackendHealth {
	m.mu.RLock()
	defer m.mu.RUnlock()
	now := m.now().UTC()
	out := make(map[string]BackendHealth, len(m.states))
	for id, st := range m.states {
		out[id] = m.snapshotLocked(st, now)
	}
	return out
}

func (m *Monitor) snapshotLocked(st *backendState, now time.Time) BackendHealth {
	snap := st.status
	// Half-open / auto-recover once cooldown window has elapsed.
	if snap.CircuitOpen && !snap.CircuitOpenUntil.IsZero() && !now.Before(snap.CircuitOpenUntil) {
		snap.CircuitOpen = false
		snap.Healthy = true
	}
	return snap
}
