package config

import (
	"os"
	"testing"

	json "github.com/bytedance/sonic"
)

// On an empty data dir (a Docker install on a new volume) the DECYPHARR_*
// variables apply from the first start, and stay out of config.json.
func TestEnvOverridesApplyOnFirstStart(t *testing.T) {
	const port, level, folder = "9191", "debug", "/env/downloads"
	t.Setenv("DECYPHARR_PORT", port)
	t.Setenv("DECYPHARR_LOG_LEVEL", level)
	t.Setenv("DECYPHARR_DOWNLOAD_FOLDER", folder)
	SetConfigPath(t.TempDir())
	Reset()
	t.Cleanup(Reset)

	checkLive := func(when string) {
		t.Helper()
		c := Get()
		if c.Port != port || c.LogLevel != level || c.DownloadFolder != folder {
			t.Errorf("%s: port %q, log_level %q, download_folder %q; want the environment's", when, c.Port, c.LogLevel, c.DownloadFolder)
		}
	}
	checkFile := func(when string) {
		t.Helper()
		data, err := os.ReadFile(Get().JsonFile())
		if err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		var file Config
		if err := json.Unmarshal(data, &file); err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		if file.Port != DefaultPort || file.LogLevel != DefaultLogLevel || file.DownloadFolder == folder {
			t.Errorf("%s: config.json has port %q, log_level %q, download_folder %q; want none of the environment's", when, file.Port, file.LogLevel, file.DownloadFolder)
		}
	}

	checkLive("first start")
	checkFile("first start")

	// The first run's own saves (the setup wizard) must leave them out too.
	if _, err := Update(func(*Config) error { return nil }); err != nil {
		t.Fatal(err)
	}
	checkLive("after a save")
	checkFile("after a save")

	Reset()
	checkLive("second start")
	checkFile("second start")
}
