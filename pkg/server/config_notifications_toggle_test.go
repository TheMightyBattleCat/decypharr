package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// Unticking "Enable Notifications" with a webhook URL set switches them off,
// in the running config and in config.json.
func TestHandleUpdateConfig_DisablesNotificationsWithURLSet(t *testing.T) {
	previous := config.Get().Notifications
	t.Cleanup(func() { config.Get().Notifications = previous })
	config.Get().Notifications = config.Notifications{Enabled: true, WebhookURL: "http://127.0.0.1:9/hook"}

	s := &Server{
		logger:  zerolog.Nop(),
		manager: newSettingsTestManager(t),
	}

	body := `{"notifications":{"enabled":false,"webhook_url":"http://127.0.0.1:9/hook","callback_url":"","events":[]}}`
	rec := httptest.NewRecorder()
	s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body: %s", rec.Code, rec.Body.String())
	}
	if config.Get().Notifications.Enabled {
		t.Error("notifications are still enabled")
	}
	raw, err := os.ReadFile(config.Get().JsonFile())
	if err != nil {
		t.Fatal(err)
	}
	var persisted struct {
		Notifications map[string]any `json:"notifications"`
	}
	if err := json.Unmarshal(raw, &persisted); err != nil {
		t.Fatal(err)
	}
	if enabled, ok := persisted.Notifications["enabled"]; !ok || enabled != false {
		t.Errorf(`config.json notifications "enabled" = %v (present %v), want false`, enabled, ok)
	}
}
