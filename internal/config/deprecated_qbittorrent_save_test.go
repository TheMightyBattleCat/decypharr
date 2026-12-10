package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// A value changed after the old qbittorrent block has been migrated stays
// changed: the save does not copy the block over it again, and writes no
// block.
func TestQBitTorrentBlockNotReappliedOnSave(t *testing.T) {
	path := writeDeprecatedConfig(t, `{"session_secret":"s","strm":{"secret":"x"},"qbittorrent":{`+
		`"download_folder":"/old/downloads","categories":["tv"],"refresh_interval":45,`+
		`"skip_pre_cache":true,"always_rm_tracker_urls":true}}`)

	c := loadDeprecatedConfig(t)
	c.SkipPreCache, c.AlwaysRmTrackerUrls = false, false
	c.DownloadFolder, c.Categories, c.RefreshInterval = "", nil, ""
	if err := c.Save(); err != nil {
		t.Fatal(err)
	}

	check := func(when string, c *Config) {
		t.Helper()
		if c.SkipPreCache || c.AlwaysRmTrackerUrls {
			t.Errorf("%s: skip_pre_cache=%v always_rm_tracker_urls=%v, want both off",
				when, c.SkipPreCache, c.AlwaysRmTrackerUrls)
		}
		if c.DownloadFolder != filepath.Join(GetMainPath(), "downloads") ||
			!slices.Equal(c.Categories, []string{"sonarr", "radarr"}) || c.RefreshInterval != "30s" {
			t.Errorf("%s: download_folder=%q categories=%v refresh_interval=%q, want the defaults",
				when, c.DownloadFolder, c.Categories, c.RefreshInterval)
		}
	}
	check("after save", c)

	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(written), `"qbittorrent"`) {
		t.Errorf("the save wrote the old block back:\n%s", written)
	}
	check("after reload", loadDeprecatedConfig(t))
}
