package server

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// A switch turned off in Settings stays off on an install whose config.json
// still has the old qbittorrent block with it on.
func TestHandleUpdateConfig_OldBlockDoesNotTurnSwitchesBackOn(t *testing.T) {
	dir := t.TempDir()
	config.SetConfigPath(dir)
	config.Reset()
	t.Cleanup(config.Reset)
	path := filepath.Join(dir, "config.json")
	file := `{"session_secret":"s","strm":{"secret":"x"},` +
		`"qbittorrent":{"skip_pre_cache":true,"always_rm_tracker_urls":true}}`
	if err := os.WriteFile(path, []byte(file), 0600); err != nil {
		t.Fatal(err)
	}
	if c := config.Get(); !c.SkipPreCache || !c.AlwaysRmTrackerUrls {
		t.Fatalf("the old block did not load: skip_pre_cache=%v always_rm_tracker_urls=%v",
			c.SkipPreCache, c.AlwaysRmTrackerUrls)
	}

	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	body := `{"bind_address":"0.0.0.0","port":"8282","download_folder":"/tmp/downloads",
		"skip_pre_cache":false,"always_rm_tracker_urls":false}`
	rec := httptest.NewRecorder()
	s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body: %s", rec.Code, rec.Body.String())
	}

	if c := config.Get(); c.SkipPreCache || c.AlwaysRmTrackerUrls {
		t.Errorf("live config: skip_pre_cache=%v always_rm_tracker_urls=%v, want both off",
			c.SkipPreCache, c.AlwaysRmTrackerUrls)
	}
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"qbittorrent"`, `"skip_pre_cache"`, `"always_rm_tracker_urls"`} {
		if strings.Contains(string(written), key) {
			t.Errorf("config.json still has %s", key)
		}
	}
	config.Reset()
	if c := config.Get(); c.SkipPreCache || c.AlwaysRmTrackerUrls {
		t.Errorf("after reload: skip_pre_cache=%v always_rm_tracker_urls=%v, want both off",
			c.SkipPreCache, c.AlwaysRmTrackerUrls)
	}
}
