package config

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadExamplePolicy(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "hybrid-vllm-policy.json")
	cfg, err := LoadFile(path)
	if err != nil {
		t.Fatalf("expected example policy to validate, got: %v", err)
	}
	if len(cfg.Backends) < 2 {
		t.Fatalf("expected at least 2 backends, got %d", len(cfg.Backends))
	}
	if len(cfg.Routes) < 2 {
		t.Fatalf("expected at least 2 routes, got %d", len(cfg.Routes))
	}
	if len(cfg.Tenants) < 2 {
		t.Fatalf("expected at least 2 tenants, got %d", len(cfg.Tenants))
	}
	baseline := cfg.BaselineFrontierBackend()
	if baseline == nil || baseline.ID != "frontier-openai-gpt4o" {
		t.Fatalf("unexpected baseline frontier backend: %+v", baseline)
	}
}

func TestParseRejectsUnknownFields(t *testing.T) {
	raw := `{
		"version": "1.0",
		"unexpectedField": true,
		"backends": [{"id":"b1","type":"frontier","baseUrl":"https://api.example.com","model":"m1"}],
		"routes": [{"name":"r1","modelAlias":"fast","primaryBackend":"b1"}]
	}`
	if _, err := Parse(strings.NewReader(raw)); err == nil {
		t.Fatal("expected DisallowUnknownFields error, got nil")
	}
}

func TestParseRejectsTrailingJSON(t *testing.T) {
	raw := `{
		"version": "1.0",
		"backends": [{"id":"b1","type":"frontier","baseUrl":"https://api.example.com","model":"m1"}],
		"routes": [{"name":"r1","modelAlias":"fast","primaryBackend":"b1"}]
	} {"trailing": 1}`
	if _, err := Parse(strings.NewReader(raw)); err == nil {
		t.Fatal("expected trailing data error, got nil")
	}
}

func TestValidateSSRFAndSchemeGuards(t *testing.T) {
	tests := []struct {
		name      string
		url       string
		allowHTTP bool
		wantErr   bool
	}{
		{"https remote ok", "https://api.openai.com/v1", false, false},
		{"loopback http ok", "http://127.0.0.1:8000", false, false},
		{"localhost http ok", "http://localhost:8000", false, false},
		{"ipv6 loopback http ok", "http://[::1]:8000", false, false},
		{"remote http blocked", "http://api.openai.com/v1", false, true},
		{"cluster http allowed when opted in", "http://vllm.ai.svc.cluster.local:8000", true, false},
		{"file scheme blocked", "file:///etc/passwd", true, true},
		{"gopher scheme blocked", "gopher://127.0.0.1:70", true, true},
		{"userinfo blocked", "https://user:pass@api.example.com", false, true},
		{"empty host blocked", "https:///v1", false, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateEndpointURL(tc.url, tc.allowHTTP)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error for %q (allowHTTP=%t), got nil", tc.url, tc.allowHTTP)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error for %q (allowHTTP=%t): %v", tc.url, tc.allowHTTP, err)
			}
		})
	}
}

func TestValidateRejectsFrontierHTTPAndRawAPIKeyEnv(t *testing.T) {
	// Frontier backend must not allow remote HTTP even if allowInsecureHttp=true.
	rawHTTPFrontier := `{
		"version": "1.0",
		"backends": [{
			"id": "f1", "type": "frontier", "baseUrl": "http://api.openai.com/v1",
			"model": "gpt-4o", "allowInsecureHttp": true
		}],
		"routes": [{"name":"r1","modelAlias":"fast","primaryBackend":"f1"}]
	}`
	if _, err := Parse(strings.NewReader(rawHTTPFrontier)); err == nil {
		t.Fatal("expected error when frontier backend uses remote http://")
	}

	// Reject hardcoded API key placed in apiKeyEnv.
	rawKeyInEnv := `{
		"version": "1.0",
		"backends": [{
			"id": "f1", "type": "frontier", "baseUrl": "https://api.openai.com/v1",
			"model": "gpt-4o", "apiKeyEnv": "sk-proj-12345"
		}],
		"routes": [{"name":"r1","modelAlias":"fast","primaryBackend":"f1"}]
	}`
	if _, err := Parse(strings.NewReader(rawKeyInEnv)); err == nil {
		t.Fatal("expected error for invalid env var name in apiKeyEnv")
	}

	// Reject unknown downgradeTo target.
	rawBadDowngrade := `{
		"version": "1.0",
		"backends": [{"id":"f1","type":"frontier","baseUrl":"https://api.openai.com/v1","model":"gpt-4o"}],
		"routes": [{"name":"r1","modelAlias":"fast","primaryBackend":"f1"}],
		"tenants": [{"id":"t1","costCenter":"CC-1","downgradeTo":"nonexistent"}]
	}`
	if _, err := Parse(strings.NewReader(rawBadDowngrade)); err == nil {
		t.Fatal("expected error for unknown tenant downgradeTo target")
	}
}
