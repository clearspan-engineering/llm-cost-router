package proxy

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/clearspan-engineering/llm-cost-router/internal/config"
	"github.com/clearspan-engineering/llm-cost-router/internal/health"
)

// RoutePlan is the ordered sequence of candidate backends and routing rationale
// produced for a single incoming inference request.
type RoutePlan struct {
	RuleName      string
	Candidates    []config.BackendConfig
	InitialReason string
	Spillover     bool
	Downgraded    bool
}

// MatchRoute finds the first routing rule matching the requested model alias,
// optional X-LLM-Tier header, and estimated prompt token size. Exact model
// alias matches take precedence over "*" wildcard rules.
func MatchRoute(cfg *config.Config, modelAlias, tier string, promptTokens int) (*config.RouteRule, bool) {
	tierNorm := strings.ToLower(strings.TrimSpace(tier))
	aliasNorm := strings.TrimSpace(modelAlias)

	var wildcardMatch *config.RouteRule
	for i := range cfg.Routes {
		r := &cfg.Routes[i]
		if r.Tier != "" && strings.ToLower(strings.TrimSpace(r.Tier)) != tierNorm {
			continue
		}
		if r.MinPromptTokens > 0 && promptTokens < r.MinPromptTokens {
			continue
		}
		if r.MaxPromptTokens > 0 && promptTokens > r.MaxPromptTokens {
			continue
		}
		if r.ModelAlias == aliasNorm {
			return r, true
		}
		if r.ModelAlias == "*" && wildcardMatch == nil {
			wildcardMatch = r
		}
	}
	if wildcardMatch != nil {
		return wildcardMatch, true
	}
	return nil, false
}

// BuildRoutePlan produces an ordered backend execution plan accounting for
// soft-budget downgrades and live vLLM KV-cache / queue saturation spillover.
func BuildRoutePlan(cfg *config.Config, monitor *health.Monitor, rule *config.RouteRule, downgradeTo string) (RoutePlan, error) {
	plan := RoutePlan{
		RuleName:      rule.Name,
		InitialReason: "primary_route",
	}

	// If tenant crossed soft budget threshold and has a downgrade target,
	// force-route to the downgrade backend or route alias first.
	if downgradeTo != "" {
		if b, ok := cfg.BackendByID(downgradeTo); ok {
			plan.Downgraded = true
			plan.InitialReason = "budget_soft_downgrade"
			plan.Candidates = append(plan.Candidates, *b)
			// Keep original fallbacks (deduped) only if downgrade backend is unavailable?
			// Actually if downgraded to local_vllm, allow spillover to rule fallbacks on 5xx if needed.
			for _, fbID := range rule.FallbackBackends {
				if fbID == b.ID {
					continue
				}
				if fb, ok := cfg.BackendByID(fbID); ok {
					plan.Candidates = append(plan.Candidates, *fb)
				}
			}
			return plan, nil
		}
		// Check if downgradeTo matches a route alias.
		for i := range cfg.Routes {
			if cfg.Routes[i].ModelAlias == downgradeTo {
				if b, ok := cfg.BackendByID(cfg.Routes[i].PrimaryBackend); ok {
					plan.Downgraded = true
					plan.InitialReason = "budget_soft_downgrade"
					plan.Candidates = append(plan.Candidates, *b)
					for _, fbID := range cfg.Routes[i].FallbackBackends {
						if fbID == b.ID {
							continue
						}
						if fb, ok := cfg.BackendByID(fbID); ok {
							plan.Candidates = append(plan.Candidates, *fb)
						}
					}
					return plan, nil
				}
			}
		}
	}

	primary, ok := cfg.BackendByID(rule.PrimaryBackend)
	if !ok {
		return plan, fmt.Errorf("primary backend %q not found", rule.PrimaryBackend)
	}

	var fallbacks []config.BackendConfig
	for _, fbID := range rule.FallbackBackends {
		if fbID == primary.ID {
			continue
		}
		if fb, ok := cfg.BackendByID(fbID); ok {
			fallbacks = append(fallbacks, *fb)
		}
	}

	// Queue-Aware Hybrid Spill-Over: if primary is local_vllm (or spillover enabled)
	// and currently saturated or circuit-broken, proactively spill to fallbacks.
	if rule.EnableSpillover && len(fallbacks) > 0 && monitor != nil {
		if avail, reason := monitor.IsAvailable(primary.ID); !avail {
			plan.Spillover = true
			plan.InitialReason = reason
			plan.Candidates = append(plan.Candidates, fallbacks...)
			// Keep primary at the very end as last-resort fallback if all frontiers fail.
			plan.Candidates = append(plan.Candidates, *primary)
			return plan, nil
		}
	}

	if primary.Type == config.BackendTypeLocalVLLM {
		plan.InitialReason = "local_vllm_primary"
	} else {
		plan.InitialReason = "frontier_primary"
	}
	plan.Candidates = append(plan.Candidates, *primary)
	plan.Candidates = append(plan.Candidates, fallbacks...)
	return plan, nil
}

// EstimateCostUSD computes USD cost from input/output token counts and per-1M rates.
func EstimateCostUSD(b config.BackendConfig, promptTokens, completionTokens int64) float64 {
	inCost := (float64(promptTokens) / 1_000_000.0) * b.InputCostPer1M
	outCost := (float64(completionTokens) / 1_000_000.0) * b.OutputCostPer1M
	return inCost + outCost
}

// EstimateSavedUSD computes FinOps savings compared to the configured baseline
// frontier backend.
func EstimateSavedUSD(baseline *config.BackendConfig, actualCostUSD float64, promptTokens, completionTokens int64) float64 {
	if baseline == nil {
		return 0
	}
	frontierCost := EstimateCostUSD(*baseline, promptTokens, completionTokens)
	saved := frontierCost - actualCostUSD
	if saved < 0 {
		return 0
	}
	return saved
}

// EstimatePromptTokens approximates token count from OpenAI chat messages
// (~4 characters per token plus per-message framing overhead).
func EstimatePromptTokens(messagesRaw json.RawMessage) int64 {
	if len(messagesRaw) == 0 {
		return 1
	}
	var msgs []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	}
	if err := json.Unmarshal(messagesRaw, &msgs); err != nil {
		// Fallback to raw byte length heuristic.
		est := int64(len(messagesRaw) / 4)
		if est < 1 {
			return 1
		}
		return est
	}
	var totalChars int
	for _, m := range msgs {
		totalChars += len(m.Role) + 12
		switch v := m.Content.(type) {
		case string:
			totalChars += len(v)
		default:
			if raw, err := json.Marshal(v); err == nil {
				totalChars += len(raw)
			}
		}
	}
	est := int64((totalChars + 3) / 4)
	if est < 1 {
		return 1
	}
	return est
}

// EstimateTextTokens approximates completion tokens from raw text length.
func EstimateTextTokens(text string) int64 {
	n := len(strings.TrimSpace(text))
	if n == 0 {
		return 0
	}
	est := int64((n + 3) / 4)
	if est < 1 {
		return 1
	}
	return est
}
