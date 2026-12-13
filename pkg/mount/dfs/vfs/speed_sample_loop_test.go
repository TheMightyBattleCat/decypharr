package vfs

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	fuseconfig "github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
)

// The download speed /debug/stats shows is sampled once a second by
// speedSampleLoop, which NewCache starts and Close stops. Driven on a fake
// clock (testing/synctest); each check sits half an interval after a tick.
func TestSpeedSampleLoopSamplesEverySecondUntilClose(t *testing.T) {
	config.Reset()
	t.Cleanup(config.Reset)
	config.SetConfigPath(t.TempDir())
	_ = config.Get() // load the config outside the bubble
	cacheDir := t.TempDir()

	synctest.Test(t, func(t *testing.T) {
		c, err := NewCache(context.Background(), nil, &fuseconfig.FuseConfig{
			CacheDir:             cacheDir,
			CacheCleanupInterval: time.Hour,
		})
		if err != nil {
			t.Fatalf("NewCache: %v", err)
		}
		speed := func() int64 { return c.GetStats()["download_speed"].(int64) }
		step := func(d time.Duration) {
			time.Sleep(d)
			synctest.Wait()
		}

		// Bytes before the first tick only set the baseline.
		step(speedSampleInterval / 2)
		c.AddDownloadedBytes(1000)
		step(speedSampleInterval) // tick 1 at 1 s
		if got := speed(); got != 0 {
			t.Fatalf("speed after the first sample = %d, want 0 (baseline only)", got)
		}

		c.AddDownloadedBytes(3000)
		step(speedSampleInterval) // tick 2 at 2 s
		if got := speed(); got != 3000 {
			t.Fatalf("speed after 3000 bytes in one interval = %d, want 3000", got)
		}

		// Between ticks the reported speed does not move.
		c.AddDownloadedBytes(500)
		if got := speed(); got != 3000 {
			t.Fatalf("speed changed between samples: %d, want 3000", got)
		}
		step(speedSampleInterval) // tick 3 at 3 s
		if got := speed(); got != 500 {
			t.Fatalf("speed after 500 bytes in one interval = %d, want 500", got)
		}
		step(speedSampleInterval) // tick 4 at 4 s
		if got := speed(); got != 0 {
			t.Fatalf("speed after an idle interval = %d, want 0", got)
		}

		// Close stops sampling: a later burst is never reported.
		c.AddDownloadedBytes(7000)
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		step(3 * speedSampleInterval)
		if got := speed(); got != 0 {
			t.Fatalf("speed after Close = %d, want 0 (no sample after Close)", got)
		}
		if got := c.GetStats()["total_downloaded"].(int64); got != 11500 {
			t.Fatalf("total_downloaded = %d, want 11500", got)
		}
	})
}
