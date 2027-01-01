package health

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/config"
)

func TestParsePrometheusMetrics(t *testing.T) {
	sample := `
# HELP vllm:kv_cache_usage_perc KV-cache usage.
# TYPE vllm:kv_cache_usage_perc gauge
vllm:kv_cache_usage_perc{engine="0",model_name="llama3"} 0.875
vllm:kv_cache_usage_perc{engine="1",model_name="llama3"} 0.620
# HELP vllm:num_requests_waiting Number of requests waiting
vllm:num_requests_waiting{engine="0"} 12
vllm:num_requests_waiting{engine="1"} 9
`
	kvPct, waiting, err := ParsePrometheusMetrics(strings.NewReader(sample))
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if kvPct < 87.4 || kvPct > 87.6 {
		t.Fatalf("expected max KV cache 87.5%%, got %.2f%%", kvPct)
	}
	if waiting != 21 {
		t.Fatalf("expected summed waiting queue 21, got %d", waiting)
	}
}

func TestProbeSaturationAndRedirectBlock(t *testing.T) {
	mode := "healthy"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode {
		case "healthy":
			fmt.Fprintln(w, "vllm:kv_cache_usage_perc 0.42")
			fmt.Fprintln(w, "vllm:num_requests_waiting 4")
		case "saturated":
			fmt.Fprintln(w, "vllm:kv_cache_usage_perc 0.91")
			fmt.Fprintln(w, "vllm:num_requests_waiting 22")
		case "redirect":
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		Version: "1.0",
		HealthCheck: config.HealthCheckConfig{
			IntervalSeconds:  10,
			TimeoutSeconds:   2,
			CooldownSeconds:  30,
			FailureThreshold: 2,
		},
		Backends: []config.BackendConfig{
			{
				ID:              "vllm-local",
				Type:            config.BackendTypeLocalVLLM,
				BaseURL:         srv.URL,
				MetricsURL:      srv.URL + "/metrics",
				Model:           "llama3",
				MaxKVCachePct:   85.0,
				MaxWaitingQueue: 16,
			},
		},
		Routes: []config.RouteRule{{Name: "r1", ModelAlias: "fast", PrimaryBackend: "vllm-local"}},
	}

	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	mon := NewMonitorWithClock(cfg, func() time.Time { return now })

	// 1. Healthy probe
	st := mon.Probe(context.Background(), "vllm-local")
	if !st.Healthy || st.Saturated {
		t.Fatalf("expected healthy & non-saturated, got %+v", st)
	}
	if avail, _ := mon.IsAvailable("vllm-local"); !avail {
		t.Fatal("expected vllm-local available")
	}

	// 2. Saturated probe
	mode = "saturated"
	st = mon.Probe(context.Background(), "vllm-local")
	if !st.Saturated || st.WaitingQueue != 22 {
		t.Fatalf("expected saturated with 22 waiting, got %+v", st)
	}
	avail, reason := mon.IsAvailable("vllm-local")
	if avail || reason != "kv_cache_spillover" {
		t.Fatalf("expected kv_cache_spillover, got avail=%t reason=%q", avail, reason)
	}

	// 3. Redirect must be rejected (SSRF protection)
	mode = "redirect"
	st = mon.Probe(context.Background(), "vllm-local")
	if st.Healthy || !strings.Contains(st.LastError, "redirect") {
		t.Fatalf("expected redirect rejection error, got %+v", st)
	}

	// 4. Circuit breaker opens after 2 consecutive failures and recovers after cooldown.
	mon.RecordSuccess("vllm-local")
	mon.RecordFailure("vllm-local", 503, "overload 1")
	if mon.Status("vllm-local").CircuitOpen {
		t.Fatal("circuit should remain closed after 1 failure when threshold is 2")
	}
	mon.RecordFailure("vllm-local", 503, "overload 2")
	if !mon.Status("vllm-local").CircuitOpen {
		t.Fatal("circuit should be open after 2 consecutive failures")
	}
	if avail, reason := mon.IsAvailable("vllm-local"); avail || reason != "circuit_open_spillover" {
		t.Fatalf("expected circuit_open_spillover, got avail=%t reason=%q", avail, reason)
	}

	// Advance past 30s cooldown -> half-open/auto-recovered.
	now = now.Add(31 * time.Second)
	if st := mon.Status("vllm-local"); st.CircuitOpen || !st.Healthy {
		t.Fatalf("expected circuit to recover after cooldown, got %+v", st)
	}
}
