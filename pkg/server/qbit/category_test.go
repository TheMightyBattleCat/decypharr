package qbit

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// The category is joined onto download_folder: a torrent add whose category
// is not one folder name is refused with 400 (T-100). "category=.." put the
// row's save path next to download_folder, and a delete with deleteFiles
// removed a folder there.
func TestTorrentsAddRefusesACategoryThatIsNotOneFolderName(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = false
	cfg.DownloadFolder = t.TempDir()
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	router := New(mgr).Routes()
	add := func(category string) *httptest.ResponseRecorder {
		values := url.Values{"urls": {"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Some.Show.S01E01"}, "category": {category}}
		req := httptest.NewRequest(http.MethodPost, "/torrents/add", strings.NewReader(values.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	for _, category := range []string{"..", "../victim", ".", "", "sonarr/x", `a\b`} {
		if rec := add(category); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid category") {
			t.Errorf("category %q: status %d body %q, want 400 invalid category", category, rec.Code, rec.Body.String())
		}
	}
	if n := len(mgr.Queue().ListFilter("", config.ProtocolAll, "", nil, "", false)); n != 0 {
		t.Errorf("%d queue rows after refused adds", n)
	}
	// Control: a plain category gets past the check (no debrid is set up, so
	// the add itself then fails).
	if rec := add("sonarr"); rec.Code == http.StatusBadRequest && strings.Contains(rec.Body.String(), "invalid category") {
		t.Errorf("category sonarr refused: %d %q", rec.Code, rec.Body.String())
	}
}
