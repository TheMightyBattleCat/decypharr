package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

type rcloneLoaded struct{ port, dirCacheTime, logLevel, pollInterval string }

func loadedRclone() rcloneLoaded {
	r := Get().Mount.Rclone
	return rcloneLoaded{r.Port, r.DirCacheTime, r.LogLevel, r.VfsCachePollInterval}
}

// The Settings page saves the rclone mount's options under mount.rclone; the
// deprecated top-level rclone block applies only where those are unset.
func TestRcloneMountSettings(t *testing.T) {
	saved := map[string]any{
		"port": "19573", "dir_cache_time": "30s", "log_level": "DEBUG", "vfs_cache_poll_interval": "10s",
	}
	deprecated := map[string]any{
		"port": "19574", "dir_cache_time": "45s", "log_level": "ERROR", "vfs_cache_poll_interval": "20s",
	}
	want := rcloneLoaded{"19573", "30s", "DEBUG", "10s"}
	wantDeprecated := rcloneLoaded{"19574", "45s", "ERROR", "20s"}

	for _, tc := range []struct {
		name              string
		mount, deprecated map[string]any
		want              rcloneLoaded
	}{
		{"mount.rclone", saved, nil, want},
		{"mount.rclone over the deprecated block", saved, deprecated, want},
		{"deprecated block only", nil, deprecated, wantDeprecated},
		{"neither", nil, nil, rcloneLoaded{DefaultRclonePort, "5m", "INFO", "1m"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mount := map[string]any{"vfs_cache_mode": "full"}
			for k, v := range tc.mount {
				mount[k] = v
			}
			cfg := map[string]any{
				"mount": map[string]any{"type": "rclone", "mount_path": filepath.Join(dir, "mnt"), "rclone": mount},
			}
			if tc.deprecated != nil {
				cfg["rclone"] = tc.deprecated
			}
			raw, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "config.json"), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			Reset()
			SetConfigPath(dir)
			t.Cleanup(Reset)

			if got := loadedRclone(); got != tc.want {
				t.Fatalf("loaded %+v, want %+v", got, tc.want)
			}
			// A save from the Settings page keeps them.
			if err := Get().Save(); err != nil {
				t.Fatal(err)
			}
			Reset()
			SetConfigPath(dir)
			if got := loadedRclone(); got != tc.want {
				t.Fatalf("after a save and reload %+v, want %+v", got, tc.want)
			}
		})
	}
}
