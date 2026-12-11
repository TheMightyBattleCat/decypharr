package sabnzbd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// fullstatus and get_cats use the names SABnzbd uses: status.completedir,
// and {"categories": ["*", ...]}; get_cats and get_config list each category
// once.
func TestFullStatusAndGetCatsUseSABnzbdNames(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = false
	cfg.DownloadFolder = t.TempDir()
	cfg.Categories = []string{"sonarr", "radarr"}
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	// Named like a configured category, so it must not be listed twice.
	mgr.Arr().AddOrUpdate(arr.New("sonarr", "https://arr.example.test", "arr-token", false, nil, "", string(arr.SourceManual)))
	router := New(mgr).Routes()

	get := func(mode string, into any) {
		t.Helper()
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/?mode="+mode, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d body %s", mode, rec.Code, rec.Body.String())
		}
		if err := json.Unmarshal(rec.Body.Bytes(), into); err != nil {
			t.Fatalf("%s: %v in %s", mode, err, rec.Body.String())
		}
	}

	var full struct {
		Status map[string]string `json:"status"`
	}
	get("fullstatus", &full)
	for _, key := range []string{"completedir", "completed_dir"} {
		if got := full.Status[key]; got != cfg.DownloadFolder {
			t.Errorf("fullstatus status.%s = %q, want %q", key, got, cfg.DownloadFolder)
		}
	}

	var cats struct {
		Categories []string `json:"categories"`
	}
	get("get_cats", &cats)
	if want := []string{"*", "sonarr", "radarr"}; !slices.Equal(cats.Categories, want) {
		t.Errorf("get_cats categories = %q, want %q", cats.Categories, want)
	}

	var got ConfigResponse
	get("get_config", &got)
	if got.Config == nil {
		t.Fatal("get_config returns no config")
	}
	var listed []string
	for _, c := range got.Config.Categories {
		listed = append(listed, c.Name)
	}
	if want := []string{"sonarr", "radarr"}; !slices.Equal(listed, want) {
		t.Errorf("get_config categories = %q, want %q", listed, want)
	}
}
