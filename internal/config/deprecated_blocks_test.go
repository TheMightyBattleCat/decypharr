package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// writeDeprecatedConfig writes file as config.json in a fresh config folder.
// Both secrets are in every file, so a load has no reason to save.
func writeDeprecatedConfig(t *testing.T, file string) string {
	t.Helper()
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	Reset()
	t.Cleanup(Reset)
	dir := t.TempDir()
	SetConfigPath(dir)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(file), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func loadDeprecatedConfig(t *testing.T) *Config {
	t.Helper()
	Reset()
	var c Config
	if err := c.loadConfig(); err != nil {
		t.Fatalf("load config: %v", err)
	}
	return &c
}

func readUnchanged(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte(want)) {
		t.Fatalf("loading rewrote config.json:\n%s", got)
	}
}

// A config.json from before the manager fields loads the old qbittorrent
// block's values into them, and the load leaves the file as it was.
func TestQBitTorrentBlockMigratesOnLoad(t *testing.T) {
	file := `{"session_secret":"s","strm":{"secret":"x"},"qbittorrent":{` +
		`"download_folder":"/old/downloads","categories":["tv","films"],"refresh_interval":45,` +
		`"skip_pre_cache":true,"always_rm_tracker_urls":true}}`
	path := writeDeprecatedConfig(t, file)

	c := loadDeprecatedConfig(t)
	if c.DownloadFolder != "/old/downloads" || !slices.Equal(c.Categories, []string{"tv", "films"}) ||
		c.RefreshInterval != "45s" || !c.SkipPreCache || !c.AlwaysRmTrackerUrls {
		t.Fatalf("migrated: download_folder=%q categories=%v refresh_interval=%q skip_pre_cache=%v always_rm_tracker_urls=%v",
			c.DownloadFolder, c.Categories, c.RefreshInterval, c.SkipPreCache, c.AlwaysRmTrackerUrls)
	}
	// Nothing outside the five fields changes: the rest take the defaults a
	// file without the block gets.
	if c.DefaultDownloadAction != DownloadActionSymlink || len(c.VirtualFolders) != 0 || c.SkipMultiSeason {
		t.Fatalf("other fields: default_download_action=%q virtual_folders=%v skip_multi_season=%v",
			c.DefaultDownloadAction, c.VirtualFolders, c.SkipMultiSeason)
	}
	readUnchanged(t, path, file)
}

// Values already set at the top level win over the old block's.
func TestQBitTorrentBlockKeepsTopLevelValues(t *testing.T) {
	file := `{"session_secret":"s","strm":{"secret":"x"},` +
		`"download_folder":"/new/downloads","categories":["sonarr"],"refresh_interval":"2m",` +
		`"qbittorrent":{"download_folder":"/old/downloads","categories":["tv"],"refresh_interval":45}}`
	path := writeDeprecatedConfig(t, file)

	c := loadDeprecatedConfig(t)
	if c.DownloadFolder != "/new/downloads" || !slices.Equal(c.Categories, []string{"sonarr"}) || c.RefreshInterval != "2m" {
		t.Fatalf("top level overwritten: download_folder=%q categories=%v refresh_interval=%q",
			c.DownloadFolder, c.Categories, c.RefreshInterval)
	}
	if c.SkipPreCache || c.AlwaysRmTrackerUrls {
		t.Fatalf("switches the old block left off came on: skip_pre_cache=%v always_rm_tracker_urls=%v",
			c.SkipPreCache, c.AlwaysRmTrackerUrls)
	}
	readUnchanged(t, path, file)
}

// The old custom_folders map loads as virtual_folders and leaves the file
// alone; the next save writes only virtual_folders, and a reload of that
// gives the same folders.
func TestCustomFoldersMigrateOnLoadAndSave(t *testing.T) {
	file := `{"session_secret":"s","strm":{"secret":"x"},"custom_folders":{` +
		`"Recent":{"filters":{"last_added":"7d"}},"4K":{"filters":{"include":"2160p","exclude":"sample"}}}}`
	path := writeDeprecatedConfig(t, file)

	c := loadDeprecatedConfig(t)
	if c.CustomFolders != nil {
		t.Fatalf("custom_folders kept after the load: %v", c.CustomFolders)
	}
	names := func(folders []VirtualFolder) []string {
		var out []string
		for _, f := range folders {
			out = append(out, f.Name)
		}
		return out
	}
	if got := names(c.VirtualFolders); !slices.Equal(got, []string{"4K", "Recent"}) {
		t.Fatalf("virtual folders %v, want [4K Recent]", got)
	}
	k := c.VirtualFolders[0].Conditions
	if len(k) != 2 || k[0].Operator != VirtualFolderOperatorContains || k[0].Value != "2160p" ||
		k[1].Operator != VirtualFolderOperatorNotContains || k[1].Value != "sample" {
		t.Fatalf("4K conditions: %#v", k)
	}
	if err := c.ValidateVirtualFolders(); err != nil {
		t.Fatalf("migrated folders do not validate: %v", err)
	}
	readUnchanged(t, path, file)

	if err := c.Save(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var saved map[string]json.RawMessage
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if _, ok := saved["custom_folders"]; ok {
		t.Fatalf("the save wrote custom_folders:\n%s", raw)
	}
	if _, ok := saved["virtual_folders"]; !ok {
		t.Fatalf("the save wrote no virtual_folders:\n%s", raw)
	}
	again := loadDeprecatedConfig(t)
	a, _ := json.Marshal(again.VirtualFolders)
	b, _ := json.Marshal(c.VirtualFolders)
	if !bytes.Equal(a, b) {
		t.Fatalf("reload changed the folders:\n%s\nwant\n%s", a, b)
	}
}

// A file with both keys keeps its virtual_folders and drops the old map; the
// old map adds nothing.
func TestCustomFoldersIgnoredBesideVirtualFolders(t *testing.T) {
	file := `{"session_secret":"s","strm":{"secret":"x"},` +
		`"virtual_folders":[{"name":"Films","conditions":[{"field":"category","operator":"contains","value":"radarr"}]}],` +
		`"custom_folders":{"Old":{"filters":{"include":"x"}}}}`
	path := writeDeprecatedConfig(t, file)

	c := loadDeprecatedConfig(t)
	if c.CustomFolders != nil || len(c.VirtualFolders) != 1 || c.VirtualFolders[0].Name != "Films" ||
		c.VirtualFolders[0].Match != VirtualFolderMatchAll || len(c.VirtualFolders[0].Conditions) != 1 {
		t.Fatalf("custom_folders=%v virtual_folders=%#v, want only Films", c.CustomFolders, c.VirtualFolders)
	}
	readUnchanged(t, path, file)
}
