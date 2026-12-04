package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// postDebridRows posts a Settings save whose debrids list is rows and
// returns the saved first debrid, live and as written to config.json.
func postDebridRows(t *testing.T, s *Server, rows ...map[string]any) (config.Debrid, map[string]any) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"debrids": rows})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(string(body))))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body: %s", rec.Code, rec.Body.String())
	}
	raw, err := os.ReadFile(config.Get().JsonFile())
	if err != nil {
		t.Fatal(err)
	}
	var persisted struct {
		Debrids []map[string]any `json:"debrids"`
	}
	if err := json.Unmarshal(raw, &persisted); err != nil {
		t.Fatal(err)
	}
	if len(config.Get().Debrids) != 1 || len(persisted.Debrids) != 1 {
		t.Fatalf("debrids after save: live %d, config.json %d, want 1 each", len(config.Get().Debrids), len(persisted.Debrids))
	}
	return config.Get().Debrids[0], persisted.Debrids[0]
}

// pageDebridRow is the object the Settings page's debrid card posts
// (collectDebridConfigs in config.js): no limit, workers, TLS or deprecated
// keys.
func pageDebridRow() map[string]any {
	return map[string]any{
		"name": "rd", "provider": "realdebrid", "api_key": "rd-key",
		"rate_limit": "", "repair_rate_limit": "", "download_rate_limit": "",
		"minimum_free_slot": 0, "proxy": "", "download_uncached": false,
		"unpack_rar": false, "user_agent": "",
		"download_api_keys":               []string{"dl-1", "dl-2"},
		"torrents_refresh_interval":       "45s",
		"download_links_refresh_interval": "40m",
		"auto_expire_links_after":         "3d",
	}
}

// A Settings save keeps the per-debrid keys the card has no input for, and
// a key the save does send replaces the stored value, zero included.
func TestHandleUpdateConfig_KeepsDebridKeysTheCardDoesNotSend(t *testing.T) {
	stored := config.Debrid{
		Name: "rd", Provider: "realdebrid", APIKey: "rd-key", DownloadAPIKeys: []string{"dl-1", "dl-2"},
		Limit: 50, Workers: 7, TLSSkipVerify: true,
		TorrentsRefreshInterval: "45s", DownloadLinksRefreshInterval: "40m", AutoExpireLinksAfter: "3d",
		Folder: "/mnt/rd", FolderNaming: "original", RcUrl: "http://127.0.0.1:5572", RcUser: "rc", RcPass: "rcpw",
		RcRefreshDirs: "__all__", Directories: map[string]config.WebdavDirectories{"movies": {Filters: map[string]string{"regex": "x"}}},
	}
	previous := config.Get().Debrids
	t.Cleanup(func() {
		_, _ = config.Update(func(c *config.Config) error {
			c.Debrids = previous
			return nil
		})
	})
	if _, err := config.Update(func(c *config.Config) error {
		c.Debrids = []config.Debrid{stored}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}

	got, file := postDebridRows(t, s, pageDebridRow())
	if !reflect.DeepEqual(got, stored) {
		t.Errorf("a save of the page's row changed the debrid:\n got  %+v\n want %+v", got, stored)
	}
	for _, k := range []string{"limit", "workers", "tls_skip_verify", "folder", "folder_naming", "rc_url", "rc_user", "rc_pass", "rc_refresh_dirs", "directories"} {
		if _, ok := file[k]; !ok {
			t.Errorf("config.json lost the debrid's %q", k)
		}
	}

	// A key the save sends replaces the stored one, even as zero.
	row := pageDebridRow()
	row["workers"] = 3
	row["limit"] = 0
	got, _ = postDebridRows(t, s, row)
	if got.Workers != 3 {
		t.Errorf("workers = %d after a save sending 3", got.Workers)
	}
	if got.Limit != 0 {
		t.Errorf("limit = %d after a save sending 0", got.Limit)
	}

	// The page sends an empty list when the download keys box is cleared:
	// the main API key is used again, not the old keys.
	row = pageDebridRow()
	row["download_api_keys"] = []string{}
	got, _ = postDebridRows(t, s, row)
	if !reflect.DeepEqual(got.DownloadAPIKeys, []string{"rd-key"}) {
		t.Errorf("download_api_keys = %v after clearing them, want the main key", got.DownloadAPIKeys)
	}
}
