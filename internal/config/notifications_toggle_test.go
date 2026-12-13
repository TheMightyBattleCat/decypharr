package config

import (
	"os"
	"path/filepath"
	"testing"
)

func loadNotificationsConfig(t *testing.T, dir string) *Config {
	t.Helper()
	Reset()
	var c Config
	if err := c.loadConfig(); err != nil {
		t.Fatalf("load config in %s: %v", dir, err)
	}
	return &c
}

// Notifications switched off with a URL left in place stay off through a save
// and the next start.
func TestNotificationsStayOffWithURLSet(t *testing.T) {
	for _, urls := range []string{
		`"webhook_url":"http://127.0.0.1:9/hook"`,
		`"callback_url":"http://127.0.0.1:9/callback"`,
	} {
		t.Run(urls, func(t *testing.T) {
			t.Setenv("DECYPHARR_SECRET_KEY", "")
			Reset()
			t.Cleanup(Reset)
			dir := t.TempDir()
			SetConfigPath(dir)
			file := `{"notifications":{"enabled":true,` + urls + `}}`
			if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(file), 0600); err != nil {
				t.Fatal(err)
			}
			c := loadNotificationsConfig(t, dir)
			c.Notifications.Enabled = false
			if err := c.Save(); err != nil {
				t.Fatal(err)
			}
			if c.Notifications.Enabled {
				t.Error("the save switched notifications back on")
			}
			if loadNotificationsConfig(t, dir).Notifications.Enabled {
				t.Error("notifications are on again after a reload")
			}
		})
	}
}

// A file that has a URL and says nothing about "enabled", in the current or
// the deprecated keys, still loads with notifications on.
func TestNotificationsEnabledWhenKeyMissing(t *testing.T) {
	for name, file := range map[string]string{
		"webhook_url":         `{"notifications":{"webhook_url":"http://127.0.0.1:9/hook"}}`,
		"callback_url":        `{"notifications":{"callback_url":"http://127.0.0.1:9/callback"}}`,
		"discord_webhook_url": `{"discord_webhook_url":"http://127.0.0.1:9/hook"}`,
		"old callback_url":    `{"callback_url":"http://127.0.0.1:9/callback"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DECYPHARR_SECRET_KEY", "")
			Reset()
			t.Cleanup(Reset)
			dir := t.TempDir()
			SetConfigPath(dir)
			if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(file), 0600); err != nil {
				t.Fatal(err)
			}
			if !loadNotificationsConfig(t, dir).Notifications.Enabled {
				t.Fatal("notifications are off")
			}
			if !loadNotificationsConfig(t, dir).Notifications.Enabled {
				t.Fatal("notifications are off on the second start")
			}
		})
	}
}

// repair_pending is no longer offered on the settings page, but a config that
// saved it still loads and keeps the other events.
func TestSavedRepairPendingEventStillLoads(t *testing.T) {
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	Reset()
	t.Cleanup(Reset)
	dir := t.TempDir()
	SetConfigPath(dir)
	file := `{"notifications":{"enabled":true,"webhook_url":"http://127.0.0.1:9/hook","events":["download_failed","repair_pending"]}}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(file), 0600); err != nil {
		t.Fatal(err)
	}
	c := loadNotificationsConfig(t, dir)
	if !c.Notifications.Enabled || !c.Notifications.IsEventEnabled(EventDownloadFailed) {
		t.Errorf("config did not load with its events: %+v", c.Notifications)
	}
}
