package server

import (
	"bytes"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// The UI import's category is joined onto the download folder: when given
// it must be one folder name (T-14). An empty one stays allowed, as the
// page marks the field optional.
func TestImportRefusesACategoryThatIsNotOneFolderName(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })
	add := func(arr string) *httptest.ResponseRecorder {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		_ = form.WriteField("arr", arr)
		_ = form.WriteField("urls", "invalid://torrent")
		_ = form.Close()
		req := httptest.NewRequest(http.MethodPost, "/api/add", &body)
		req.Header.Set("Content-Type", form.FormDataContentType())
		rec := httptest.NewRecorder()
		(&Server{manager: mgr}).handleAddContent(rec, req)
		return rec
	}
	for _, arr := range []string{"..", "../x", ".", "radarr/../..", `a\b`} {
		if rec := add(arr); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid category") {
			t.Errorf("arr %q: status %d body %q, want 400 invalid category", arr, rec.Code, rec.Body.String())
		}
	}
	// Controls: no category, a plain one and one with spaces around it get
	// past the check (the add itself then reports the bad URL).
	for _, arr := range []string{"", "radarr", " radarr "} {
		if rec := add(arr); rec.Code != http.StatusOK {
			t.Errorf("arr %q: status %d body %q, want 200", arr, rec.Code, rec.Body.String())
		}
	}
}

// /api/add puts downloads inside the configured download folder (T-138). A
// caller holding only the API token gets that folder and nothing else; a
// signed-in session may pick a folder inside it, never one outside.
func TestImportKeepsDownloadsInsideTheDownloadFolder(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	configured := filepath.Join(t.TempDir(), "downloads")
	config.Get().DownloadFolder = configured
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })
	outside := t.TempDir()
	add := func(folder string, tokenOnly bool) *httptest.ResponseRecorder {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		_ = form.WriteField("arr", "radarr")
		_ = form.WriteField("downloadFolder", folder)
		_ = form.WriteField("urls", "invalid://torrent")
		_ = form.Close()
		req := httptest.NewRequest(http.MethodPost, "/api/add", &body)
		req.Header.Set("Content-Type", form.FormDataContentType())
		if tokenOnly {
			req = markTokenOnly(req)
		}
		rec := httptest.NewRecorder()
		(&Server{manager: mgr}).handleAddContent(rec, req)
		return rec
	}
	for _, c := range []struct {
		folder    string
		tokenOnly bool
	}{
		{outside, true},
		{filepath.Join(configured, "sub"), true},
		{outside, false},
		{filepath.Join(configured, "..", "x"), false},
		{filepath.Dir(configured), false},
		{"chosen", false},
	} {
		if rec := add(c.folder, c.tokenOnly); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "download folder") {
			t.Errorf("folder %q token-only %v: status %d body %q, want 400 naming the download folder", c.folder, c.tokenOnly, rec.Code, rec.Body.String())
		}
	}
	// Controls: the page's default (empty), the configured folder as typed or
	// with a trailing separator, and a session's folder inside it get past
	// the check (the add itself then reports the bad URL).
	for _, c := range []struct {
		folder    string
		tokenOnly bool
	}{
		{"", true},
		{configured, true},
		{configured + string(filepath.Separator), true},
		{"", false},
		{filepath.Join(configured, "sub"), false},
	} {
		if rec := add(c.folder, c.tokenOnly); rec.Code != http.StatusOK {
			t.Errorf("folder %q token-only %v: status %d body %q, want 200", c.folder, c.tokenOnly, rec.Code, rec.Body.String())
		}
	}
}
