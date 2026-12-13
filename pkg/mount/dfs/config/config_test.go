package config

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// A disk budget below what four streams hold in flight is raised to that
// floor with one warning naming both numbers; a larger budget and 0 (no
// limit) are kept with no warning.
func TestClampCacheDiskSize(t *testing.T) {
	const chunk, readAhead = 4 << 20, 16 << 20
	const floor = 4 * (readAhead + chunk)
	cases := []struct {
		name     string
		size     int64
		want     int64
		warnings int
	}{
		{"below the floor", 1 << 20, floor, 1},
		{"at the floor", floor, floor, 0},
		{"above the floor", 10 << 30, 10 << 30, 0},
		{"no limit", 0, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			c := &FuseConfig{CacheDiskSize: tc.size, ChunkSize: chunk, ReadAheadSize: readAhead}
			c.clampCacheDiskSize(zerolog.New(&out))
			if c.CacheDiskSize != tc.want {
				t.Fatalf("CacheDiskSize = %d, want %d", c.CacheDiskSize, tc.want)
			}
			lines := strings.Count(out.String(), "\n")
			if lines != tc.warnings {
				t.Fatalf("%d log lines, want %d: %s", lines, tc.warnings, out.String())
			}
			if tc.warnings == 1 {
				log := out.String()
				if !strings.Contains(log, `"level":"warn"`) ||
					!strings.Contains(log, strconv.FormatInt(tc.size, 10)) ||
					!strings.Contains(log, strconv.FormatInt(floor, 10)) {
					t.Fatalf("warning does not name both sizes at warn level: %s", log)
				}
			}
		})
	}
}

// The floor follows the configured chunk and read-ahead sizes.
func TestClampCacheDiskSizeUsesConfiguredSizes(t *testing.T) {
	c := &FuseConfig{CacheDiskSize: 1 << 20, ChunkSize: 1 << 20, ReadAheadSize: 2 << 20}
	c.clampCacheDiskSize(zerolog.Nop())
	if want := int64(4 * (3 << 20)); c.CacheDiskSize != want {
		t.Fatalf("CacheDiskSize = %d, want %d", c.CacheDiskSize, want)
	}
}

// ParseFuseConfig applies the floor to the configured disk_cache_size.
func TestParseFuseConfigRaisesSmallDiskCacheSize(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	if _, err := config.Update(func(c *config.Config) error {
		c.Mount.DFS.DiskCacheSize = "1MB"
		c.Mount.DFS.ChunkSize = "1MB"
		c.Mount.DFS.ReadAheadSize = "2MB"
		return nil
	}); err != nil {
		t.Fatalf("config update: %v", err)
	}
	fc := ParseFuseConfig()
	if want := 4 * (fc.ReadAheadSize + fc.ChunkSize); fc.CacheDiskSize != want {
		t.Fatalf("CacheDiskSize = %d, want the floor %d (chunk %d, read-ahead %d)", fc.CacheDiskSize, want, fc.ChunkSize, fc.ReadAheadSize)
	}
}
