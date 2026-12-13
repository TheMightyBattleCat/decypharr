package sabnzbd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// get_config answers any SABnzbd caller, the API token and the Arrs included,
// so the news-server logins must not be in it.
func TestGetConfigHidesProviderLogins(t *testing.T) {
	for _, tc := range []struct {
		name    string
		useAuth bool
	}{
		{"login on, API token", true},
		{"login off", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config.Reset()
			config.SetConfigPath(t.TempDir())
			t.Cleanup(config.Reset)
			cfg := config.Get()
			cfg.UseAuth = tc.useAuth
			cfg.Auth = &config.Auth{Username: "admin", Password: "not-a-bcrypt-hash", APIToken: "test-token"}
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
			// Added after manager.New so that nothing dials the provider.
			cfg.Usenet.Providers = []config.UsenetProvider{{
				Host: "news.example.test", Port: 563, SSL: true, MaxConnections: 8,
				Username: "news-user", Password: "news-secret",
			}}

			target := "/api/?mode=get_config"
			if tc.useAuth {
				target += "&ma_password=test-token"
			}
			response := httptest.NewRecorder()
			New(mgr).Routes().ServeHTTP(response, httptest.NewRequest(http.MethodGet, target, nil))
			if response.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
			}
			body := response.Body.String()
			for _, secret := range []string{"news-user", "news-secret"} {
				if strings.Contains(body, secret) {
					t.Errorf("get_config returns %q", secret)
				}
			}
			var got ConfigResponse
			if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Config == nil || len(got.Config.Servers) != 1 {
				t.Fatalf("servers missing: %s", body)
			}
			server := got.Config.Servers[0]
			if server.Host != "news.example.test" || server.Port != 563 || !server.SSL || server.Connections != 8 {
				t.Errorf("server = %#v", server)
			}
		})
	}
}
