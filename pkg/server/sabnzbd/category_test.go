package sabnzbd

import (
	"bytes"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// The category is joined onto download_folder, so an add whose category is
// not one folder name is refused with 400 before anything is fetched or
// queued (T-14, T-100): "cat=../x" put the download outside the download
// folder and a later delete removed a folder there.
func TestAddRefusesACategoryThatIsNotOneFolderName(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = false
	root := t.TempDir()
	cfg.DownloadFolder = filepath.Join(root, "downloads")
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

	fetched := 0
	indexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetched++
		http.NotFound(w, r)
	}))
	t.Cleanup(indexer.Close)

	addURL := func(cat string) *httptest.ResponseRecorder {
		values := url.Values{"mode": {"addurl"}, "name": {indexer.URL + "/get/x.nzb"}, "cat": {cat}}
		req := httptest.NewRequest(http.MethodPost, "/api/", strings.NewReader(values.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	addFile := func(cat string) *httptest.ResponseRecorder {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		_ = form.WriteField("mode", "addfile")
		_ = form.WriteField("cat", cat)
		part, _ := form.CreateFormFile("name", "Release.nzb")
		_, _ = part.Write([]byte("not an nzb"))
		_ = form.Close()
		req := httptest.NewRequest(http.MethodPost, "/api/?mode=addfile&cat="+url.QueryEscape(cat), &body)
		req.Header.Set("Content-Type", form.FormDataContentType())
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	for _, cat := range []string{"..", "../x", ".", "", "radarr/../../x", `a\b`} {
		for mode, add := range map[string]func(string) *httptest.ResponseRecorder{"addurl": addURL, "addfile": addFile} {
			rec := add(cat)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid category") {
				t.Errorf("%s cat=%q: status %d body %s, want 400 invalid category", mode, cat, rec.Code, rec.Body.String())
			}
		}
	}
	if fetched != 0 {
		t.Errorf("a refused addurl still fetched the NZB %d time(s)", fetched)
	}
	if n := len(mgr.Queue().ListFilter("", config.ProtocolAll, "", nil, "", false)); n != 0 {
		t.Errorf("%d queue rows after refused adds", n)
	}
	if left, _ := os.ReadDir(root); len(left) > 1 || (len(left) == 1 && left[0].Name() != "downloads") {
		var names []string
		for _, e := range left {
			names = append(names, e.Name())
		}
		t.Errorf("something was written next to the download folder: %v", names)
	}

	// Control: a plain category gets past the check (the fetch then fails).
	if rec := addURL("radarr"); rec.Code == http.StatusBadRequest || strings.Contains(rec.Body.String(), "invalid category") {
		t.Errorf("addurl cat=radarr refused as a category: %d %s", rec.Code, rec.Body.String())
	}
	if fetched != 1 {
		t.Errorf("control addurl fetched %d time(s), want 1", fetched)
	}
}
