package budget

import (
	"sync"
	"testing"
	"time"

	"github.com/clearspan-engineering/llm-cost-router/internal/config"
)

func TestTrackerSoftDowngradeAndHardBlock(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	tracker := NewTrackerWithClock([]config.TenantConfig{
		{
			ID:               "team-a",
			CostCenter:       "CC-100",
			HourlyBudgetUSD:  10.0,
			DailyBudgetUSD:   50.0,
			HourlyTokenLimit: 100000,
			SoftThresholdPct: 80.0,
			DowngradeTo:      "vllm-local",
		},
	}, func() time.Time { return now })

	// Below soft threshold: allowed, no downgrade.
	tracker.Record("team-a", 5.0, 20000)
	dec := tracker.Check("team-a", 0.5, 1000)
	if !dec.Allowed || dec.SoftTriggered || dec.HardBlocked {
		t.Fatalf("expected healthy budget decision, got %+v", dec)
	}

	// Cross 80% soft threshold ($8.50 / $10.00): allowed with downgrade.
	tracker.Record("team-a", 3.5, 10000)
	dec = tracker.Check("team-a", 0.5, 1000)
	if !dec.Allowed || !dec.SoftTriggered || dec.HardBlocked {
		t.Fatalf("expected soft downgrade decision, got %+v", dec)
	}
	if dec.DowngradeTo != "vllm-local" {
		t.Fatalf("expected downgrade target vllm-local, got %q", dec.DowngradeTo)
	}

	// Cross 100% hard cap: blocked with HardBlocked.
	tracker.Record("team-a", 1.6, 5000)
	dec = tracker.Check("team-a", 0.1, 100)
	if dec.Allowed || !dec.HardBlocked {
		t.Fatalf("expected hard block decision, got %+v", dec)
	}

	// Advance clock by 61 minutes: hourly window rolls off, daily spend remains $10.10 / $50.00.
	now = now.Add(61 * time.Minute)
	dec = tracker.Check("team-a", 0.5, 1000)
	if !dec.Allowed || dec.HardBlocked || dec.SoftTriggered {
		t.Fatalf("expected hourly window to roll off after 61m, got %+v", dec)
	}
	if dec.Snapshot.HourlySpendUSD != 0 {
		t.Fatalf("expected hourly spend 0 after 61m, got %.4f", dec.Snapshot.HourlySpendUSD)
	}
	if dec.Snapshot.DailySpendUSD < 10.0 {
		t.Fatalf("expected daily spend to still include prior hour ($10.10), got %.4f", dec.Snapshot.DailySpendUSD)
	}

	// Advance clock by 24 more hours: daily window rolls off completely.
	now = now.Add(24 * time.Hour)
	snap, ok := tracker.Snapshot("team-a")
	if !ok {
		t.Fatal("expected snapshot for team-a")
	}
	if snap.DailySpendUSD != 0 || snap.DailyTokens != 0 {
		t.Fatalf("expected daily spend/tokens to roll off after 24h, got %+v", snap)
	}
}

func TestTrackerTokenCapsAndConcurrency(t *testing.T) {
	now := time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)
	tracker := NewTrackerWithClock([]config.TenantConfig{
		{
			ID:               "team-tok",
			CostCenter:       "CC-200",
			HourlyTokenLimit: 1000,
			SoftThresholdPct: 80.0,
		},
	}, func() time.Time { return now })

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tracker.Record("team-tok", 0.001, 100)
			_ = tracker.AllSnapshots()
		}()
	}
	wg.Wait()

	dec := tracker.Check("team-tok", 0, 10)
	if dec.Allowed || !dec.HardBlocked {
		t.Fatalf("expected hard block after reaching 1000/1000 tokens, got %+v", dec)
	}
}
