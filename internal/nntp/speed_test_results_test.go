package nntp

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
)

// A speed test against a name that is not a configured provider answers
// "provider not found" and keeps nothing: the name comes from the caller and
// nothing prunes the stored results. A configured provider's result is kept.
func TestSpeedTestStoresOnlyConfiguredProviders(t *testing.T) {
	s := startFakeNNTP(t, 0)
	p := config.UsenetProvider{Host: "127.0.0.1", Port: s.port(), Priority: 1, MaxConnections: 2}
	c := newStatTestClient(t, []config.UsenetProvider{p}, 100)
	c.speedTestResults = xsync.NewMap[string, SpeedTestResult]()
	ctx := context.Background()

	for i := range 101 {
		name := fmt.Sprintf("junk-%d.example", i)
		if got := c.SpeedTest(ctx, name, ""); got.Provider != name || got.Error != "provider not found" {
			t.Fatalf("SpeedTest(%q) = %+v, want provider not found", name, got)
		}
	}
	if got := c.GetSpeedTestResults(); len(got) != 0 {
		t.Fatalf("%d results stored for unknown providers, want 0", len(got))
	}

	c.SpeedTest(ctx, p.Host, "")
	if _, ok := c.GetSpeedTestResult(p.Host); !ok || len(c.GetSpeedTestResults()) != 1 {
		t.Fatalf("stored results = %v, want only %s", c.GetSpeedTestResults(), p.Host)
	}
}

// Latency and download time are measured, not read off the cached clock,
// which lags by up to 500 ms: neither can be longer than the whole call.
func TestSpeedTestTimesWithTheRealClock(t *testing.T) {
	s := startFakeNNTP(t, 0)
	s.bodies = map[string]string{"a@test": yencWire(testPayload(), 0)}
	p := config.UsenetProvider{Host: "127.0.0.1", Port: s.port(), Priority: 1, MaxConnections: 2}
	c := newStatTestClient(t, []config.UsenetProvider{p}, 100)
	c.speedTestResults = xsync.NewMap[string, SpeedTestResult]()

	// Start while the cached clock is well behind, so a reading taken from
	// it cannot pass by luck. It only lags while its updater runs.
	utils.StartGlobalCachedTime()
	for time.Since(utils.Now()) < 200*time.Millisecond {
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	got := c.SpeedTest(context.Background(), p.Host, "a@test")
	elapsed := time.Since(start)

	// The count is of the encoded body, so it is above the payload size.
	if got.Error != "" || got.BytesRead < int64(len(testPayload())) {
		t.Fatalf("SpeedTest = %+v, want the whole body and no error", got)
	}
	if got.LatencyMs > elapsed.Milliseconds() {
		t.Errorf("latency_ms = %d, but the whole call took %v", got.LatencyMs, elapsed)
	}
	if floor := float64(got.BytesRead) / elapsed.Seconds() / (1024 * 1024); got.SpeedMBps < floor {
		t.Errorf("speed = %.3f MB/s, want at least %.3f (all bytes over the whole call)", got.SpeedMBps, floor)
	}
}
