package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// The settings page shows the running config, DECYPHARR_* overrides
// included, and posts it back. Saving it must write config.json's own
// values: the overridden port, Arr API key and news-server password stay
// out of the file, and the running config keeps them.
func TestSettingsPageSaveLeavesEnvOverridesOutOfConfigJSON(t *testing.T) {
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	t.Setenv("DECYPHARR_PORT", "9999")
	t.Setenv("DECYPHARR_ARRS__0__NAME", "sonarr-env")
	t.Setenv("DECYPHARR_ARRS__0__HOST", "http://sonarr:8989")
	t.Setenv("DECYPHARR_ARRS__0__TOKEN", "env-only-arr-key")
	t.Setenv("DECYPHARR_USENET__PROVIDERS__0__HOST", "news.invalid")
	t.Setenv("DECYPHARR_USENET__PROVIDERS__0__PASSWORD", "env-only-nntp-pass")

	previousPath := config.GetMainPath()
	config.Reset()
	dir := t.TempDir()
	config.SetConfigPath(dir)
	t.Cleanup(func() {
		config.Reset()
		config.SetConfigPath(previousPath)
	})
	path := filepath.Join(dir, "config.json")
	file := `{"bind_address":"0.0.0.0","port":"8282","download_folder":"/tmp/downloads",
		"usenet":{"providers":[{"host":"news.invalid","port":563,"username":"u","password":"file-pass","max_connections":1,"ssl":true}]}}`
	if err := os.WriteFile(path, []byte(file), 0600); err != nil {
		t.Fatal(err)
	}
	if config.Get().Port != "9999" {
		t.Fatal("environment override not applied")
	}

	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	get := httptest.NewRecorder()
	s.handleGetConfig(get, httptest.NewRequest(http.MethodGet, "/api/config", nil))
	if get.Code != http.StatusOK {
		t.Fatalf("GET status = %d", get.Code)
	}
	var page map[string]any
	if err := json.Unmarshal(get.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(get.Body.String(), "env-only-arr-key") {
		t.Fatal("control: the settings page does not show the environment's Arr")
	}
	page["app_url"] = "http://app.example"
	body, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}

	post := httptest.NewRecorder()
	s.handleUpdateConfig(post, httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(string(body))))
	if post.Code != http.StatusOK {
		t.Fatalf("POST status = %d, body: %s", post.Code, post.Body.String())
	}
	var result struct {
		Restarted bool `json:"restarted"`
	}
	if err := json.Unmarshal(post.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Restarted {
		t.Error("an app_url save asked for a restart")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var saved struct {
		Port   string       `json:"port"`
		AppURL string       `json:"app_url"`
		Arrs   []config.Arr `json:"arrs"`
		Usenet struct {
			Providers []config.UsenetProvider `json:"providers"`
		} `json:"usenet"`
	}
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.AppURL != "http://app.example" {
		t.Errorf("config.json app_url = %q, want the edited value", saved.AppURL)
	}
	if saved.Port != "8282" {
		t.Errorf("config.json port = %q, want the file's 8282", saved.Port)
	}
	if len(saved.Arrs) != 0 {
		t.Errorf("config.json arrs = %+v, want none (the only one comes from the environment)", saved.Arrs)
	}
	if len(saved.Usenet.Providers) != 1 || saved.Usenet.Providers[0].Password != "file-pass" {
		t.Errorf("config.json providers = %+v, want the one with the file's password", saved.Usenet.Providers)
	}
	for _, v := range []string{"9999", "env-only-arr-key", "env-only-nntp-pass", "sonarr-env"} {
		if strings.Contains(string(data), v) {
			t.Errorf("config.json contains the environment value %q", v)
		}
	}

	live := config.Get()
	if live.Port != "9999" || live.AppURL != "http://app.example" {
		t.Errorf("running port %q app_url %q, want the environment's port and the edited app_url", live.Port, live.AppURL)
	}
	if len(live.Arrs) != 1 || live.Arrs[0].Token != "env-only-arr-key" {
		t.Errorf("running arrs = %+v, want the environment's", live.Arrs)
	}
	if len(live.Usenet.Providers) != 1 || live.Usenet.Providers[0].Password != "env-only-nntp-pass" {
		t.Error("running provider password is not the environment's")
	}
}
