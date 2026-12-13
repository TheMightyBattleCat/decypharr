package reader

import (
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
)

// A layout stored before the parser refused negative article sizes can hold
// a last segment whose end lies before its start. Reading it from the cache
// must be a miss, not a slice of negative length.
func TestSegmentCacheGetNegativeLengthSegmentIsAMiss(t *testing.T) {
	config.SetConfigPath(t.TempDir())

	segments := []SegmentMeta{
		{MessageID: "<a@test>", Number: 1, Bytes: 1000, StartOffset: 0, EndOffset: 999},
		{MessageID: "<b@test>", Number: 2, Bytes: -400, StartOffset: 1000, EndOffset: 599},
	}
	cfg := DefaultConfig()
	cfg.DiskPath = t.TempDir()
	stats := &ReaderStats{}
	cache, err := NewSegmentCache(t.Context(), segments, cfg, stats, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	defer cache.Close()

	if got := cache.SegmentDataSize(1); got >= 0 {
		t.Fatalf("setup: SegmentDataSize(1) = %d, want negative", got)
	}
	cache.SetState(1, StateOnDisk)

	misses := stats.CacheMisses.Load()
	data, ok := cache.Get(1)
	if ok || data != nil {
		t.Fatalf("Get on a negative-length segment = (%d bytes, %v), want a miss", len(data), ok)
	}
	if stats.CacheMisses.Load() != misses+1 {
		t.Errorf("CacheMisses did not count the refused read")
	}
}
