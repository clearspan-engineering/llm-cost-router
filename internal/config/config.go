// Package config loads and strictly validates JSON routing, backend, and
// tenant FinOps budget policies for llm-cost-router.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
)

// BackendType identifies whether a backend is a self-hosted inference cluster
// or a commercial frontier API provider.
type BackendType string

const (
	BackendTypeLocalVLLM BackendType = "local_vllm"
	BackendTypeFrontier  BackendType = "frontier"
)

const (
	// MaxConfigBytes caps configuration files to prevent accidental memory exhaustion.
	MaxConfigBytes = 4 << 20 // 4 MiB

	DefaultListenAddr       = ":8080"
	DefaultTimeoutSeconds   = 60
	DefaultHealthInterval   = 10
	DefaultHealthTimeout    = 3
	DefaultHealthCooldown   = 30
	DefaultFailureThreshold = 2
	DefaultSoftThresholdPct = 80.0
	DefaultCacheMaxEntries  = 1024
)

var envVarNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Config is the root policy document for llm-cost-router.
type Config struct {
	Version                string            `json:"version"`
	ListenAddr             string            `json:"listenAddr,omitempty"`
	LedgerPath             string            `json:"ledgerPath,omitempty"`
	DefaultFrontierBackend string            `json:"defaultFrontierBackend,omitempty"`
	Cache                  CacheConfig       `json:"cache,omitempty"`
	HealthCheck            HealthCheckConfig `json:"healthCheck,omitempty"`
	Backends               []BackendConfig   `json:"backends"`
	Routes                 []RouteRule       `json:"routes"`
	Tenants                []TenantConfig    `json:"tenants,omitempty"`
}

// CacheConfig controls the exact-match in-memory prompt response cache.
type CacheConfig struct {
	Enabled      bool  `json:"enabled"`
	TTLSeconds   int   `json:"ttlSeconds,omitempty"`
	MaxEntries   int   `json:"maxEntries,omitempty"`
	OnlyZeroTemp *bool `json:"onlyZeroTemp,omitempty"`
}

// RequireZeroTemp returns whether caching is restricted to deterministic
// temperature == 0 requests (defaults to true).
func (c CacheConfig) RequireZeroTemp() bool {
	if c.OnlyZeroTemp == nil {
		return true
	}
	return *c.OnlyZeroTemp
}

// HealthCheckConfig controls background vLLM/SGLang saturation probing and
// upstream circuit-breaker cooldowns.
type HealthCheckConfig struct {
	IntervalSeconds  int `json:"intervalSeconds,omitempty"`
	TimeoutSeconds   int `json:"timeoutSeconds,omitempty"`
	CooldownSeconds  int `json:"cooldownSeconds,omitempty"`
	FailureThreshold int `json:"failureThreshold,omitempty"`
}

// BackendConfig defines either a self-hosted vLLM/SGLang backend or a frontier API.
type BackendConfig struct {
	ID                string      `json:"id"`
	Type              BackendType `json:"type"`
	Provider          string      `json:"provider"`
	BaseURL           string      `json:"baseUrl"`
	MetricsURL        string      `json:"metricsUrl,omitempty"`
	Model             string      `json:"model"`
	APIKeyEnv         string      `json:"apiKeyEnv,omitempty"`
	AuthHeader        string      `json:"authHeader,omitempty"`
	AuthPrefix        string      `json:"authPrefix,omitempty"`
	InputCostPer1M    float64     `json:"inputCostPer1M"`
	OutputCostPer1M   float64     `json:"outputCostPer1M"`
	Priority          int         `json:"priority,omitempty"`
	TimeoutSeconds    int         `json:"timeoutSeconds,omitempty"`
	MaxKVCachePct     float64     `json:"maxKVCachePct,omitempty"`
	MaxWaitingQueue   int         `json:"maxWaitingQueue,omitempty"`
	AllowInsecureHTTP bool        `json:"allowInsecureHttp,omitempty"`
}

// RouteRule maps incoming OpenAI model aliases, prompt sizes, and complexity
// tier hints onto primary and spillover/failover backends.
type RouteRule struct {
	Name             string   `json:"name"`
	ModelAlias       string   `json:"modelAlias"`
	Tier             string   `json:"tier,omitempty"`
	MinPromptTokens  int      `json:"minPromptTokens,omitempty"`
	MaxPromptTokens  int      `json:"maxPromptTokens,omitempty"`
	PrimaryBackend   string   `json:"primaryBackend"`
	FallbackBackends []string `json:"fallbackBackends,omitempty"`
	EnableSpillover  bool     `json:"enableSpillover"`
}

// TenantConfig defines per-tenant authentication, FinOps cost center mapping,
// sliding-window budgets, soft-threshold downgrade targets, and hard caps.
type TenantConfig struct {
	ID               string  `json:"id"`
	Name             string  `json:"name,omitempty"`
	CostCenter       string  `json:"costCenter"`
	APIKeyEnv        string  `json:"apiKeyEnv,omitempty"`
	APIKey           string  `json:"apiKey,omitempty"`
	HourlyBudgetUSD  float64 `json:"hourlyBudgetUsd,omitempty"`
	DailyBudgetUSD   float64 `json:"dailyBudgetUsd,omitempty"`
	HourlyTokenLimit int64   `json:"hourlyTokenLimit,omitempty"`
	DailyTokenLimit  int64   `json:"dailyTokenLimit,omitempty"`
	SoftThresholdPct float64 `json:"softThresholdPct,omitempty"`
	DowngradeTo      string  `json:"downgradeTo,omitempty"`
}

// LoadFile reads, strictly parses, and validates a JSON policy file.
func LoadFile(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config %q: %w", path, err)
	}
	defer f.Close()

	return Parse(io.LimitReader(f, MaxConfigBytes+1))
}

// Parse strictly decodes a JSON policy document with DisallowUnknownFields
// and validates every backend, route, and tenant definition.
func Parse(r io.Reader) (*Config, error) {
	data, err := io.ReadAll(io.LimitReader(r, MaxConfigBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	if len(data) > MaxConfigBytes {
		return nil, fmt.Errorf("config exceeds maximum allowed size of %d bytes", MaxConfigBytes)
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse config JSON: %w", err)
	}

	// Reject trailing garbage after the root JSON object.
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("parse config JSON: unexpected trailing data after root object")
	}

	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if strings.TrimSpace(c.ListenAddr) == "" {
		c.ListenAddr = DefaultListenAddr
	}
	if c.HealthCheck.IntervalSeconds == 0 {
		c.HealthCheck.IntervalSeconds = DefaultHealthInterval
	}
	if c.HealthCheck.TimeoutSeconds == 0 {
		c.HealthCheck.TimeoutSeconds = DefaultHealthTimeout
	}
	if c.HealthCheck.CooldownSeconds == 0 {
		c.HealthCheck.CooldownSeconds = DefaultHealthCooldown
	}
	if c.HealthCheck.FailureThreshold == 0 {
		c.HealthCheck.FailureThreshold = DefaultFailureThreshold
	}
	if c.Cache.Enabled && c.Cache.MaxEntries == 0 {
		c.Cache.MaxEntries = DefaultCacheMaxEntries
	}
	if c.Cache.Enabled && c.Cache.TTLSeconds == 0 {
		c.Cache.TTLSeconds = 300
	}

	for i := range c.Backends {
		b := &c.Backends[i]
		b.BaseURL = strings.TrimRight(strings.TrimSpace(b.BaseURL), "/")
		b.MetricsURL = strings.TrimSpace(b.MetricsURL)
		if b.TimeoutSeconds == 0 {
			b.TimeoutSeconds = DefaultTimeoutSeconds
		}
		if b.Priority == 0 {
			b.Priority = 100
		}
		if b.AuthHeader == "" {
			b.AuthHeader = "Authorization"
			if b.AuthPrefix == "" {
				b.AuthPrefix = "Bearer "
			}
		}
		if b.Provider == "" {
			if b.Type == BackendTypeLocalVLLM {
				b.Provider = "vllm"
			} else {
				b.Provider = "openai"
			}
		}
	}

	for i := range c.Tenants {
		t := &c.Tenants[i]
		if t.SoftThresholdPct == 0 {
			t.SoftThresholdPct = DefaultSoftThresholdPct
		}
		if t.Name == "" {
			t.Name = t.ID
		}
	}
}

// Validate enforces strict schema, SSRF, and referential integrity rules.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.Version) == "" {
		return errors.New("config.version is required")
	}
	if c.HealthCheck.IntervalSeconds < 1 {
		return errors.New("config.healthCheck.intervalSeconds must be >= 1")
	}
	if c.HealthCheck.TimeoutSeconds < 1 {
		return errors.New("config.healthCheck.timeoutSeconds must be >= 1")
	}
	if c.HealthCheck.CooldownSeconds < 1 {
		return errors.New("config.healthCheck.cooldownSeconds must be >= 1")
	}
	if c.HealthCheck.FailureThreshold < 1 {
		return errors.New("config.healthCheck.failureThreshold must be >= 1")
	}
	if c.Cache.TTLSeconds < 0 {
		return errors.New("config.cache.ttlSeconds must be >= 0")
	}
	if c.Cache.MaxEntries < 0 {
		return errors.New("config.cache.maxEntries must be >= 0")
	}

	if len(c.Backends) == 0 {
		return errors.New("config.backends must define at least one backend")
	}

	backendSet := make(map[string]BackendConfig, len(c.Backends))
	for i, b := range c.Backends {
		prefix := fmt.Sprintf("config.backends[%d]", i)
		if strings.TrimSpace(b.ID) == "" {
			return fmt.Errorf("%s.id is required", prefix)
		}
		if _, dup := backendSet[b.ID]; dup {
			return fmt.Errorf("%s.id %q is duplicated", prefix, b.ID)
		}
		if b.Type != BackendTypeLocalVLLM && b.Type != BackendTypeFrontier {
			return fmt.Errorf("%s.type %q must be %q or %q", prefix, b.Type, BackendTypeLocalVLLM, BackendTypeFrontier)
		}
		if strings.TrimSpace(b.Model) == "" {
			return fmt.Errorf("%s.model is required", prefix)
		}
		// Only local_vllm backends may opt into non-loopback cluster HTTP.
		allowClusterHTTP := b.Type == BackendTypeLocalVLLM && b.AllowInsecureHTTP
		if err := ValidateEndpointURL(b.BaseURL, allowClusterHTTP); err != nil {
			return fmt.Errorf("%s.baseUrl: %w", prefix, err)
		}
		if b.MetricsURL != "" {
			if err := ValidateEndpointURL(b.MetricsURL, allowClusterHTTP); err != nil {
				return fmt.Errorf("%s.metricsUrl: %w", prefix, err)
			}
		}
		if b.APIKeyEnv != "" && !envVarNamePattern.MatchString(b.APIKeyEnv) {
			return fmt.Errorf("%s.apiKeyEnv %q must be a valid environment variable name (do not embed raw API keys)", prefix, b.APIKeyEnv)
		}
		if b.InputCostPer1M < 0 || b.OutputCostPer1M < 0 {
			return fmt.Errorf("%s input/output costs must be >= 0", prefix)
		}
		if b.TimeoutSeconds < 1 {
			return fmt.Errorf("%s.timeoutSeconds must be >= 1", prefix)
		}
		if b.MaxKVCachePct < 0 || b.MaxKVCachePct > 100 {
			return fmt.Errorf("%s.maxKVCachePct must be between 0 and 100", prefix)
		}
		if b.MaxWaitingQueue < 0 {
			return fmt.Errorf("%s.maxWaitingQueue must be >= 0", prefix)
		}
		backendSet[b.ID] = b
	}

	if c.DefaultFrontierBackend != "" {
		if _, ok := backendSet[c.DefaultFrontierBackend]; !ok {
			return fmt.Errorf("config.defaultFrontierBackend %q does not match any configured backend", c.DefaultFrontierBackend)
		}
	}

	if len(c.Routes) == 0 {
		return errors.New("config.routes must define at least one routing rule")
	}

	aliasSet := make(map[string]struct{}, len(c.Routes))
	for i, r := range c.Routes {
		prefix := fmt.Sprintf("config.routes[%d]", i)
		if strings.TrimSpace(r.Name) == "" {
			return fmt.Errorf("%s.name is required", prefix)
		}
		if strings.TrimSpace(r.ModelAlias) == "" {
			return fmt.Errorf("%s.modelAlias is required", prefix)
		}
		if r.MinPromptTokens < 0 || r.MaxPromptTokens < 0 {
			return fmt.Errorf("%s prompt token bounds must be >= 0", prefix)
		}
		if r.MaxPromptTokens > 0 && r.MinPromptTokens > r.MaxPromptTokens {
			return fmt.Errorf("%s.minPromptTokens cannot exceed maxPromptTokens", prefix)
		}
		if _, ok := backendSet[r.PrimaryBackend]; !ok {
			return fmt.Errorf("%s.primaryBackend %q does not exist", prefix, r.PrimaryBackend)
		}
		for _, fb := range r.FallbackBackends {
			if _, ok := backendSet[fb]; !ok {
				return fmt.Errorf("%s.fallbackBackends references unknown backend %q", prefix, fb)
			}
		}
		aliasSet[r.ModelAlias] = struct{}{}
	}

	tenantSet := make(map[string]struct{}, len(c.Tenants))
	for i, t := range c.Tenants {
		prefix := fmt.Sprintf("config.tenants[%d]", i)
		if strings.TrimSpace(t.ID) == "" {
			return fmt.Errorf("%s.id is required", prefix)
		}
		if _, dup := tenantSet[t.ID]; dup {
			return fmt.Errorf("%s.id %q is duplicated", prefix, t.ID)
		}
		if strings.TrimSpace(t.CostCenter) == "" {
			return fmt.Errorf("%s.costCenter is required", prefix)
		}
		if t.APIKeyEnv != "" && !envVarNamePattern.MatchString(t.APIKeyEnv) {
			return fmt.Errorf("%s.apiKeyEnv %q must be a valid environment variable name", prefix, t.APIKeyEnv)
		}
		if t.HourlyBudgetUSD < 0 || t.DailyBudgetUSD < 0 {
			return fmt.Errorf("%s USD budgets must be >= 0", prefix)
		}
		if t.HourlyTokenLimit < 0 || t.DailyTokenLimit < 0 {
			return fmt.Errorf("%s token limits must be >= 0", prefix)
		}
		if t.SoftThresholdPct <= 0 || t.SoftThresholdPct > 100 {
			return fmt.Errorf("%s.softThresholdPct must be in (0, 100]", prefix)
		}
		if t.DowngradeTo != "" {
			_, isBackend := backendSet[t.DowngradeTo]
			_, isAlias := aliasSet[t.DowngradeTo]
			if !isBackend && !isAlias {
				return fmt.Errorf("%s.downgradeTo %q must match a configured backend id or route modelAlias", prefix, t.DowngradeTo)
			}
		}
		tenantSet[t.ID] = struct{}{}
	}

	return nil
}

// ValidateEndpointURL enforces SSRF-safe scheme validation. Only http and https
// schemes are permitted; remote hosts require https unless allowInsecureCluster
// is explicitly true (restricted to local_vllm cluster services). Loopback
// addresses (localhost, 127.0.0.1, ::1) permit http for local development and tests.
func ValidateEndpointURL(raw string, allowInsecureCluster bool) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("URL is required")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid URL %q: %w", raw, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("unsupported URL scheme %q (only https and loopback/cluster http allowed)", u.Scheme)
	}
	if u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("URL %q must include a host", raw)
	}
	if u.User != nil {
		return fmt.Errorf("URL %q must not embed userinfo credentials", raw)
	}
	if scheme == "http" && !isLoopbackHost(u.Hostname()) && !allowInsecureCluster {
		return fmt.Errorf("remote URL %q must use https (http is restricted to loopback or local_vllm with allowInsecureHttp=true)", raw)
	}
	return nil
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// BackendByID looks up a backend configuration by ID.
func (c *Config) BackendByID(id string) (*BackendConfig, bool) {
	for i := range c.Backends {
		if c.Backends[i].ID == id {
			return &c.Backends[i], true
		}
	}
	return nil, false
}

// TenantByID looks up a tenant configuration by ID.
func (c *Config) TenantByID(id string) (*TenantConfig, bool) {
	for i := range c.Tenants {
		if c.Tenants[i].ID == id {
			return &c.Tenants[i], true
		}
	}
	return nil, false
}

// BaselineFrontierBackend returns the frontier backend used as the cost
// benchmark for calculating FinOps savings (saved_vs_frontier_usd).
func (c *Config) BaselineFrontierBackend() *BackendConfig {
	if c.DefaultFrontierBackend != "" {
		if b, ok := c.BackendByID(c.DefaultFrontierBackend); ok {
			return b
		}
	}
	var best *BackendConfig
	for i := range c.Backends {
		b := &c.Backends[i]
		if b.Type != BackendTypeFrontier {
			continue
		}
		if best == nil || (b.InputCostPer1M+b.OutputCostPer1M) > (best.InputCostPer1M+best.OutputCostPer1M) {
			best = b
		}
	}
	if best != nil {
		return best
	}
	if len(c.Backends) > 0 {
		return &c.Backends[0]
	}
	return nil
}

// ResolveAPIKey resolves the client API key for a tenant, preferring the
// environment variable configured in APIKeyEnv.
func (t TenantConfig) ResolveAPIKey() string {
	if t.APIKeyEnv != "" {
		if v := os.Getenv(t.APIKeyEnv); v != "" {
			return v
		}
	}
	return t.APIKey
}

// ResolveAPIKey resolves the upstream provider API key from the configured
// environment variable.
func (b BackendConfig) ResolveAPIKey() string {
	if b.APIKeyEnv == "" {
		return ""
	}
	return os.Getenv(b.APIKeyEnv)
}
