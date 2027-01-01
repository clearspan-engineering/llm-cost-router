package demo

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDemoRunAllScenariosAndRenderers(t *testing.T) {
	ledgerPath := filepath.Join(t.TempDir(), "demo-focus.ndjson")
	rep, err := Run(context.Background(), ledgerPath)
	if err != nil {
		t.Fatalf("demo.Run failed: %v", err)
	}

	if rep.SchemaVersion != "1.0" {
		t.Fatalf("expected schemaVersion 1.0, got %q", rep.SchemaVersion)
	}
	if len(rep.Events) != 9 {
		t.Fatalf("expected 9 demo scenario events, got %d", len(rep.Events))
	}

	// Verify key capabilities fired as expected.
	if !rep.Events[1].CacheHit {
		t.Fatalf("expected step 2 cache hit, got %+v", rep.Events[1])
	}
	if !rep.Events[2].Stream || rep.Events[2].StatusCode != 200 {
		t.Fatalf("expected step 3 SSE stream 200, got %+v", rep.Events[2])
	}
	if !rep.Events[3].Spillover || rep.Events[3].RoutedBackend != "frontier-api" {
		t.Fatalf("expected step 4 KV-cache spillover to frontier-api, got %+v", rep.Events[3])
	}
	if rep.Events[4].RoutedBackend != "vllm-local" || rep.Events[4].Spillover {
		t.Fatalf("expected step 5 recovery back to vllm-local, got %+v", rep.Events[4])
	}
	if !rep.Events[6].Downgraded || rep.Events[6].RoutedBackend != "vllm-local" {
		t.Fatalf("expected step 7 soft-budget downgrade to vllm-local, got %+v", rep.Events[6])
	}
	if rep.Events[7].StatusCode != 429 {
		t.Fatalf("expected step 8 hard-budget 429 block, got %+v", rep.Events[7])
	}
	if rep.Events[8].StatusCode != 200 || rep.Events[8].RoutedBackend != "frontier-api" || rep.Events[8].RouteReason != "upstream_5xx_failover" {
		t.Fatalf("expected step 9 503 failover to frontier-api, got %+v", rep.Events[8])
	}
	if rep.Summary.TotalSavedVsFrontier <= 0 {
		t.Fatalf("expected positive FinOps savings, got %+v", rep.Summary)
	}

	// Verify renderers.
	term := RenderTerminal(rep, false)
	if !strings.Contains(term, "FINOPS EXECUTIVE SUMMARY") || !strings.Contains(term, "Net FinOps Savings") {
		t.Fatalf("unexpected terminal output:\n%s", term)
	}
	md := RenderMarkdown(rep)
	if !strings.Contains(md, "## FinOps Savings Summary") || !strings.Contains(md, "| # | Scenario |") {
		t.Fatalf("unexpected markdown output:\n%s", md)
	}
	js, err := RenderJSON(rep)
	if err != nil {
		t.Fatalf("RenderJSON failed: %v", err)
	}
	var decoded Report
	if err := json.Unmarshal([]byte(js), &decoded); err != nil {
		t.Fatalf("invalid JSON output: %v", err)
	}

	// Verify FOCUS 1.1 ledger file written with mode 0600.
	fi, err := os.Stat(ledgerPath)
	if err != nil {
		t.Fatalf("stat demo ledger: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 ledger permissions, got %04o", fi.Mode().Perm())
	}
}
