package nntp

import (
	"context"
	"fmt"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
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
