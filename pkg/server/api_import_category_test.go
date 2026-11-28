package server

import (
	"bytes"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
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
	mgr := manager.New()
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
