package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
)

// Deleting an id nothing is stored under is not found, not a server failure.
func TestDeleteUnknownIDIsNotFound(t *testing.T) {
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}

	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		params  map[string]string
	}{
		"browse entry": {s.handleDeleteBrowseTorrent, map[string]string{"id": "unknown"}},
		"queue row":    {s.handleDeleteTorrent, map[string]string{"category": "sonarr", "hash": "unknown"}},
	} {
		rctx := chi.NewRouteContext()
		for k, v := range tc.params {
			rctx.URLParams.Add(k, v)
		}
		req := httptest.NewRequest(http.MethodDelete, "/", nil)
		req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
		rec := httptest.NewRecorder()
		tc.handler(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s: status %d (%s), want 404", name, rec.Code, rec.Body)
		}
	}
}

// A log nothing has written yet is not found; once written it is served.
func TestMissingLogFileIsNotFound(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	s := &Server{logger: zerolog.Nop()}

	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		file    string
	}{
		"application log": {s.getLogs, "decypharr.log"},
		"rclone log":      {s.getRcloneLogs, "rclone.log"},
	} {
		path := filepath.Join(logger.GetLogPath(), tc.file)
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s: %s is already there (%v)", name, path, err)
		}
		get := func() *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			tc.handler(rec, httptest.NewRequest(http.MethodGet, "/logs", nil))
			return rec
		}
		if rec := get(); rec.Code != http.StatusNotFound {
			t.Errorf("%s not written yet: status %d, want 404", name, rec.Code)
		}
		if err := os.WriteFile(path, []byte("a line\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if rec := get(); rec.Code != http.StatusOK || rec.Body.String() != "a line\n" {
			t.Errorf("%s written: status %d body %q, want 200 and the log", name, rec.Code, rec.Body)
		}
	}
}
