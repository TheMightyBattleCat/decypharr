package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gorilla/sessions"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"golang.org/x/crypto/bcrypt"
)

// The Arrs and scripts keep the API token. Switching the login off and back on
// from the settings page leaves it as it was.
func TestSwitchingTheLoginBackOnKeepsTheAPIToken(t *testing.T) {
	cfg := useTestAuth(t, "old-password", "kept-token")
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t),
		cookie: sessions.NewCookieStore([]byte(cfg.SecretKey()))}

	update := func(body string) {
		t.Helper()
		rec := httptest.NewRecorder()
		s.handleUpdateAuth(rec, httptest.NewRequest(http.MethodPost, "/api/update-auth", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("update-auth status = %d: %s", rec.Code, rec.Body.String())
		}
	}
	stored := func() config.Auth {
		t.Helper()
		data, err := os.ReadFile(config.Get().AuthFile())
		if err != nil {
			t.Fatal(err)
		}
		var auth config.Auth
		if err := json.Unmarshal(data, &auth); err != nil {
			t.Fatal(err)
		}
		return auth
	}

	update(`{"username":"","password":""}`)
	if config.Get().UseAuth || stored().APIToken != "kept-token" {
		t.Fatal("switching the login off did not leave it off with the token stored")
	}

	update(`{"username":"admin2","password":"new-password","confirm_password":"new-password"}`)
	if got := stored().APIToken; got != "kept-token" {
		t.Errorf("switching the login on replaced the stored API token")
	}
	request := httptest.NewRequest(http.MethodGet, "/api/test", nil)
	request.Header.Set("Authorization", "Bearer kept-token")
	if !s.isValidAPIToken(request) {
		t.Errorf("the token from before the switch no longer authorises")
	}
	auth := stored()
	if auth.Username != "admin2" || bcrypt.CompareHashAndPassword([]byte(auth.Password), []byte("new-password")) != nil {
		t.Errorf("the new login was not stored")
	}
}
