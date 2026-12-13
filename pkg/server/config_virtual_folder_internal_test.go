package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// A virtual folder named like the internal read path would be listed but never
// served, so the settings save refuses it.
func TestHandleUpdateConfig_RefusesVirtualFolderNamedLikeInternalPath(t *testing.T) {
	previousPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() {
		config.Reset()
		config.SetConfigPath(previousPath)
	})
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}

	rec := httptest.NewRecorder()
	body := `{"virtual_folders":[{"name":"` + manager.EntryInternalFolder + `"}]}`
	s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(body)))

	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "conflicts") {
		t.Fatalf("status = %d, body = %q; want 400 naming the conflict", rec.Code, rec.Body.String())
	}
	if folders := config.Get().VirtualFolders; len(folders) != 0 {
		t.Fatalf("virtual folders were saved: %+v", folders)
	}
}
