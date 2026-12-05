package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The first save of an install has no stored bind address and the handler
// fills one in. Saving the settings as read must not restart the service.
func TestHandleUpdateConfig_UnchangedFirstSaveDoesNotRestart(t *testing.T) {
	previousPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() {
		config.Reset()
		config.SetConfigPath(previousPath)
	})
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	if bind := config.Get().BindAddress; bind != "" {
		t.Fatalf("bind address = %q before the first save, want unset", bind)
	}

	read := httptest.NewRecorder()
	get := httptest.NewRequest(http.MethodGet, "/api/config", nil)
	s.handleGetConfig(read, get)
	if read.Code != http.StatusOK {
		t.Fatalf("GET status = %d", read.Code)
	}
	// A read without a session has its secrets blanked, so post back only
	// the listen settings, as read.
	var shown struct {
		BindAddress string `json:"bind_address"`
		Port        string `json:"port"`
	}
	if err := json.Unmarshal(read.Body.Bytes(), &shown); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(shown)
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Restarted bool `json:"restarted"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Restarted {
		t.Error("an unchanged first save restarted the service")
	}
}
