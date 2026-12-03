package config

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
)

func TestUpdatePublishesIndependentSnapshots(t *testing.T) {
	Reset()
	SetConfigPath(t.TempDir())
	t.Cleanup(Reset)
	before := Get()
	beforeCategories := slices.Clone(before.Categories)
	beforeToken := before.GetAuth().APIToken
	var edited *Config
	after, err := Update(func(next *Config) error {
		edited = next
		next.Categories = append(next.Categories, "added")
		next.Auth.APIToken = "updated"
		return next.SaveAuth(next.Auth)
	})
	if err != nil {
		t.Fatal(err)
	}
	edited.Categories[len(edited.Categories)-1] = "mutated after publication"
	edited.Auth.APIToken = "mutated after publication"
	if !slices.Equal(before.Categories, beforeCategories) || before.GetAuth().APIToken != beforeToken {
		t.Fatal("previous snapshot changed")
	}
	if after.Categories[len(after.Categories)-1] != "added" || after.GetAuth().APIToken != "updated" {
		t.Fatal("published snapshot shares mutable data with its editor")
	}
	auth := after.GetAuth()
	auth.APIToken = "mutated auth copy"
	if after.GetAuth().APIToken != "updated" {
		t.Fatal("GetAuth exposes mutable credentials")
	}
}

func TestConcurrentConfigUpdatesKeepAllChanges(t *testing.T) {
	Reset()
	SetConfigPath(t.TempDir())
	t.Cleanup(Reset)
	before := Get()
	initialCount := len(before.Categories)
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			_, err := Update(func(next *Config) error { next.Categories = append(next.Categories, fmt.Sprint(i)); return nil })
			if err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			for range 100 {
				current := Get()
				_ = slices.Clone(current.Categories)
				_ = current.GetAuth()
			}
		})
	}
	wg.Wait()
	if got := len(Get().Categories); got != initialCount+12 {
		t.Fatalf("categories=%d, want %d", got, initialCount+12)
	}
	if len(before.Categories) != initialCount {
		t.Fatal("old snapshot changed")
	}
}

func TestFailedSaveDoesNotPublishConfig(t *testing.T) {
	Reset()
	SetConfigPath(t.TempDir())
	t.Cleanup(Reset)
	before := Get()
	if err := os.Remove(before.JsonFile()); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(before.JsonFile(), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := Update(func(next *Config) error { next.AppURL = "https://changed.test"; return nil }); err == nil {
		t.Fatal("save to a directory succeeded")
	}
	if Get() != before {
		t.Fatal("failed save published a new snapshot")
	}
}

func TestStartupSettingsRequireRestart(t *testing.T) {
	for _, field := range []string{"workers", "retries", "schedule", "notifications"} {
		t.Run(field, func(t *testing.T) {
			before := &Config{}
			after := *before
			switch field {
			case "workers":
				after.MaxActiveDownloads = 2
			case "retries":
				after.Retries = 2
			case "schedule":
				after.RefreshInterval = "5m"
			case "notifications":
				after.Notifications.Enabled = true
			}
			if !before.RequiresRestart(&after) {
				t.Fatal("startup setting did not require restart")
			}
		})
	}
}

// A folder_naming change needs a restart: entries keep the folder name they
// were saved under until each is re-saved, so it must not hot-apply.
func TestFolderNamingRequiresRestart(t *testing.T) {
	before := &Config{FolderNaming: WebDavUseOriginalNameNoExt}
	after := *before
	after.FolderNaming = WebdavUseHash
	if !before.RequiresRestart(&after) {
		t.Fatal("folder_naming change did not require a restart")
	}

	// Other hot fields still apply live.
	hot := *before
	hot.AppURL = "https://changed.test"
	hot.MinFileSize = "10MB"
	hot.SkipPreCache = true
	if before.RequiresRestart(&hot) {
		t.Fatal("hot-field change required a restart")
	}
}

// The SABnzbd and qBittorrent handlers copy these three when they are built,
// so a change to one needs a restart. A save that sends them unchanged, as
// the settings page does, still applies live.
func TestDownloadClientSettingsRequireRestart(t *testing.T) {
	before := &Config{DownloadFolder: "/downloads", Categories: []string{"sonarr", "radarr"}}
	for name, change := range map[string]func(c *Config){
		"download_folder":        func(c *Config) { c.DownloadFolder = "/downloads-new" },
		"categories":             func(c *Config) { c.Categories = []string{"sonarr", "radarr", "lidarr"} },
		"always_rm_tracker_urls": func(c *Config) { c.AlwaysRmTrackerUrls = true },
	} {
		t.Run(name, func(t *testing.T) {
			after := *before
			change(&after)
			if !before.RequiresRestart(&after) {
				t.Fatalf("%s change did not require a restart", name)
			}
		})
	}

	hot := *before
	hot.Categories = []string{"sonarr", "radarr"}
	hot.MinFileSize = "10MB"
	if before.RequiresRestart(&hot) {
		t.Fatal("a save with the download-client settings unchanged required a restart")
	}
}

// Three repair settings are read only when the services are built, so a
// change to one needs a restart; the other repair settings stay live.
func TestRepairStartupSettingsRequireRestart(t *testing.T) {
	before := &Config{Repair: RepairConfig{NNTPConnectionPercent: 20, VerificationConnections: 32, Par2UrgentConcurrency: 2, Workers: 1}}
	for name, change := range map[string]func(r *RepairConfig){
		"nntp_connection_percent":  func(r *RepairConfig) { r.NNTPConnectionPercent = 35 },
		"verification_connections": func(r *RepairConfig) { r.VerificationConnections = 8 },
		"par2_urgent_concurrency":  func(r *RepairConfig) { r.Par2UrgentConcurrency = 4 },
	} {
		t.Run(name, func(t *testing.T) {
			after := *before
			change(&after.Repair)
			if !before.RequiresRestart(&after) {
				t.Fatalf("%s change did not require a restart", name)
			}
		})
	}

	hot := *before
	hot.Repair.Workers = 3
	hot.Repair.Schedule = "23:10"
	hot.Repair.PadMaxRunSegments = 7
	if before.RequiresRestart(&hot) {
		t.Fatal("a change to live repair settings required a restart")
	}
}
