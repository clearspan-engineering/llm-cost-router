// Package budget provides thread-safe sliding-window USD and token budget
// enforcement per tenant, including soft-threshold downgrade decisions and
// hard circuit-breaker blocks.
package budget

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/config"
)

const (
	minutesPerHour = 60
	minutesPerDay  = 1440
)

type minuteBucket struct {
	minuteEpoch int64
	costUSD     float64
	tokens      int64
}

type tenantWindow struct {
	cfg     config.TenantConfig
	buckets [minutesPerDay]minuteBucket
}

// TenantSnapshot captures live rolling 1-hour and 24-hour utilization for a tenant.
type TenantSnapshot struct {
	TenantID         string  `json:"tenant_id"`
	CostCenter       string  `json:"cost_center"`
	HourlySpendUSD   float64 `json:"hourly_spend_usd"`
	HourlyBudgetUSD  float64 `json:"hourly_budget_usd"`
	HourlyUSDPct     float64 `json:"hourly_usd_pct"`
	DailySpendUSD    float64 `json:"daily_spend_usd"`
	DailyBudgetUSD   float64 `json:"daily_budget_usd"`
	DailyUSDPct      float64 `json:"daily_usd_pct"`
	HourlyTokens     int64   `json:"hourly_tokens"`
	HourlyTokenLimit int64   `json:"hourly_token_limit"`
	DailyTokens      int64   `json:"daily_tokens"`
	DailyTokenLimit  int64   `json:"daily_token_limit"`
	SoftThresholdPct float64 `json:"soft_threshold_pct"`
	SoftTriggered    bool    `json:"soft_triggered"`
	HardExceeded     bool    `json:"hard_exceeded"`
	DowngradeTo      string  `json:"downgrade_to,omitempty"`
}

// Decision describes how the gateway should treat an incoming request with
// respect to tenant budget policy.
type Decision struct {
	Allowed       bool           `json:"allowed"`
	HardBlocked   bool           `json:"hard_blocked"`
	SoftTriggered bool           `json:"soft_triggered"`
	DowngradeTo   string         `json:"downgrade_to,omitempty"`
	Reason        string         `json:"reason"`
	Snapshot      TenantSnapshot `json:"snapshot"`
}

// Tracker manages sliding-window USD and token budgets across all configured tenants.
type Tracker struct {
	mu      sync.Mutex
	tenants map[string]*tenantWindow
	now     func() time.Time
}

// NewTracker initializes a Tracker for the given tenant configurations.
func NewTracker(tenants []config.TenantConfig) *Tracker {
	return NewTrackerWithClock(tenants, time.Now)
}

// NewTrackerWithClock initializes a Tracker with an injectable clock (for testing).
func NewTrackerWithClock(tenants []config.TenantConfig, nowFn func() time.Time) *Tracker {
	if nowFn == nil {
		nowFn = time.Now
	}
	m := make(map[string]*tenantWindow, len(tenants))
	for _, t := range tenants {
		tc := t
		if tc.SoftThresholdPct <= 0 {
			tc.SoftThresholdPct = config.DefaultSoftThresholdPct
		}
		m[tc.ID] = &tenantWindow{cfg: tc}
	}
	return &Tracker{
		tenants: m,
		now:     nowFn,
	}
}

// Check evaluates whether a tenant is within its hourly/daily USD and token
// budgets, whether the soft warning/downgrade threshold has been crossed, or
// whether the hard circuit-breaker cap blocks the request.
func (t *Tracker) Check(tenantID string, estimatedCostUSD float64, estimatedTokens int64) Decision {
	t.mu.Lock()
	defer t.mu.Unlock()

	tw, ok := t.tenants[tenantID]
	if !ok {
		return Decision{
			Allowed: true,
			Reason:  "untracked_tenant",
		}
	}

	nowMin := t.now().UTC().Unix() / 60
	snap := tw.snapshotAt(nowMin)

	// Check hard caps first (current usage OR projected usage exceeds limit).
	if tw.cfg.HourlyBudgetUSD > 0 && (snap.HourlySpendUSD >= tw.cfg.HourlyBudgetUSD || snap.HourlySpendUSD+estimatedCostUSD > tw.cfg.HourlyBudgetUSD) {
		snap.HardExceeded = true
		return Decision{
			Allowed:     false,
			HardBlocked: true,
			Reason:      fmt.Sprintf("hard_budget_hourly_usd (%.4f/%.4f USD)", snap.HourlySpendUSD, tw.cfg.HourlyBudgetUSD),
			Snapshot:    snap,
		}
	}
	if tw.cfg.DailyBudgetUSD > 0 && (snap.DailySpendUSD >= tw.cfg.DailyBudgetUSD || snap.DailySpendUSD+estimatedCostUSD > tw.cfg.DailyBudgetUSD) {
		snap.HardExceeded = true
		return Decision{
			Allowed:     false,
			HardBlocked: true,
			Reason:      fmt.Sprintf("hard_budget_daily_usd (%.4f/%.4f USD)", snap.DailySpendUSD, tw.cfg.DailyBudgetUSD),
			Snapshot:    snap,
		}
	}
	if tw.cfg.HourlyTokenLimit > 0 && (snap.HourlyTokens >= tw.cfg.HourlyTokenLimit || snap.HourlyTokens+estimatedTokens > tw.cfg.HourlyTokenLimit) {
		snap.HardExceeded = true
		return Decision{
			Allowed:     false,
			HardBlocked: true,
			Reason:      fmt.Sprintf("hard_budget_hourly_tokens (%d/%d tokens)", snap.HourlyTokens, tw.cfg.HourlyTokenLimit),
			Snapshot:    snap,
		}
	}
	if tw.cfg.DailyTokenLimit > 0 && (snap.DailyTokens >= tw.cfg.DailyTokenLimit || snap.DailyTokens+estimatedTokens > tw.cfg.DailyTokenLimit) {
		snap.HardExceeded = true
		return Decision{
			Allowed:     false,
			HardBlocked: true,
			Reason:      fmt.Sprintf("hard_budget_daily_tokens (%d/%d tokens)", snap.DailyTokens, tw.cfg.DailyTokenLimit),
			Snapshot:    snap,
		}
	}

	// Check soft threshold for proactive downgrade / warning.
	softTriggered, softReason := tw.evaluateSoft(snap)
	if softTriggered {
		snap.SoftTriggered = true
		return Decision{
			Allowed:       true,
			SoftTriggered: true,
			DowngradeTo:   tw.cfg.DowngradeTo,
			Reason:        softReason,
			Snapshot:      snap,
		}
	}

	return Decision{
		Allowed:  true,
		Reason:   "ok",
		Snapshot: snap,
	}
}

// Record adds actual consumed USD and tokens to the tenant's current minute bucket.
func (t *Tracker) Record(tenantID string, costUSD float64, tokens int64) {
	if costUSD <= 0 && tokens <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	tw, ok := t.tenants[tenantID]
	if !ok {
		return
	}

	nowMin := t.now().UTC().Unix() / 60
	slot := int(nowMin % minutesPerDay)
	if slot < 0 {
		slot += minutesPerDay
	}
	b := &tw.buckets[slot]
	if b.minuteEpoch != nowMin {
		b.minuteEpoch = nowMin
		b.costUSD = 0
		b.tokens = 0
	}
	b.costUSD += costUSD
	b.tokens += tokens
}

// Snapshot returns the live sliding-window budget status for a single tenant.
func (t *Tracker) Snapshot(tenantID string) (TenantSnapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	tw, ok := t.tenants[tenantID]
	if !ok {
		return TenantSnapshot{}, false
	}
	nowMin := t.now().UTC().Unix() / 60
	return tw.snapshotAt(nowMin), true
}

// AllSnapshots returns snapshots for every configured tenant, sorted by tenant ID.
func (t *Tracker) AllSnapshots() []TenantSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	nowMin := t.now().UTC().Unix() / 60
	out := make([]TenantSnapshot, 0, len(t.tenants))
	for _, tw := range t.tenants {
		out = append(out, tw.snapshotAt(nowMin))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].TenantID < out[j].TenantID
	})
	return out
}

func (tw *tenantWindow) snapshotAt(nowMin int64) TenantSnapshot {
	var hourCost, dayCost float64
	var hourTokens, dayTokens int64

	hourCutoff := nowMin - minutesPerHour
	dayCutoff := nowMin - minutesPerDay

	for i := range tw.buckets {
		b := tw.buckets[i]
		if b.minuteEpoch == 0 || b.minuteEpoch <= dayCutoff || b.minuteEpoch > nowMin {
			continue
		}
		dayCost += b.costUSD
		dayTokens += b.tokens
		if b.minuteEpoch > hourCutoff {
			hourCost += b.costUSD
			hourTokens += b.tokens
		}
	}

	snap := TenantSnapshot{
		TenantID:         tw.cfg.ID,
		CostCenter:       tw.cfg.CostCenter,
		HourlySpendUSD:   hourCost,
		HourlyBudgetUSD:  tw.cfg.HourlyBudgetUSD,
		DailySpendUSD:    dayCost,
		DailyBudgetUSD:   tw.cfg.DailyBudgetUSD,
		HourlyTokens:     hourTokens,
		HourlyTokenLimit: tw.cfg.HourlyTokenLimit,
		DailyTokens:      dayTokens,
		DailyTokenLimit:  tw.cfg.DailyTokenLimit,
		SoftThresholdPct: tw.cfg.SoftThresholdPct,
		DowngradeTo:      tw.cfg.DowngradeTo,
	}

	if tw.cfg.HourlyBudgetUSD > 0 {
		snap.HourlyUSDPct = (hourCost / tw.cfg.HourlyBudgetUSD) * 100
		if hourCost >= tw.cfg.HourlyBudgetUSD {
			snap.HardExceeded = true
		}
	}
	if tw.cfg.DailyBudgetUSD > 0 {
		snap.DailyUSDPct = (dayCost / tw.cfg.DailyBudgetUSD) * 100
		if dayCost >= tw.cfg.DailyBudgetUSD {
			snap.HardExceeded = true
		}
	}
	if tw.cfg.HourlyTokenLimit > 0 && hourTokens >= tw.cfg.HourlyTokenLimit {
		snap.HardExceeded = true
	}
	if tw.cfg.DailyTokenLimit > 0 && dayTokens >= tw.cfg.DailyTokenLimit {
		snap.HardExceeded = true
	}
	snap.SoftTriggered, _ = tw.evaluateSoft(snap)
	return snap
}

func (tw *tenantWindow) evaluateSoft(snap TenantSnapshot) (bool, string) {
	threshold := tw.cfg.SoftThresholdPct
	if threshold <= 0 {
		threshold = config.DefaultSoftThresholdPct
	}
	if tw.cfg.HourlyBudgetUSD > 0 && snap.HourlyUSDPct >= threshold {
		return true, fmt.Sprintf("soft_budget_hourly_usd (%.1f%% >= %.0f%%)", snap.HourlyUSDPct, threshold)
	}
	if tw.cfg.DailyBudgetUSD > 0 && snap.DailyUSDPct >= threshold {
		return true, fmt.Sprintf("soft_budget_daily_usd (%.1f%% >= %.0f%%)", snap.DailyUSDPct, threshold)
	}
	if tw.cfg.HourlyTokenLimit > 0 {
		pct := (float64(snap.HourlyTokens) / float64(tw.cfg.HourlyTokenLimit)) * 100
		if pct >= threshold {
			return true, fmt.Sprintf("soft_budget_hourly_tokens (%.1f%% >= %.0f%%)", pct, threshold)
		}
	}
	if tw.cfg.DailyTokenLimit > 0 {
		pct := (float64(snap.DailyTokens) / float64(tw.cfg.DailyTokenLimit)) * 100
		if pct >= threshold {
			return true, fmt.Sprintf("soft_budget_daily_tokens (%.1f%% >= %.0f%%)", pct, threshold)
		}
	}
	return false, "ok"
}
