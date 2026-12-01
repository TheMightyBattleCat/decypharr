package server

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The stored Plex token goes only to the stored Plex URL, and only the
// owner's session may use it: the API token (the Arrs' password) must not
// make the server send the token to a URL of its choosing.
func TestPlexStoredTokenGoesOnlyToStoredURL(t *testing.T) {
	router, cookie, _ := tokenScopeServer(t)
	var mu sync.Mutex
	var got []string
	catcher := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.Header.Get("X-Plex-Token"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"MediaContainer":{"size":0}}`)
	}))
	defer catcher.Close()
	if _, err := config.Update(func(c *config.Config) error {
		c.Plex.URL = catcher.URL
		c.Plex.Token = "plex-secret"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, "OTHER:"+r.Header.Get("X-Plex-Token"))
		mu.Unlock()
	}))
	defer other.Close()
	sent := func() string { mu.Lock(); defer mu.Unlock(); return strings.Join(got, ",") }

	for _, tok := range []string{"", "********"} {
		testBody := func(u string) string { return fmt.Sprintf(`{"url":%q,"token":%q}`, u, tok) }
		cfgBody := func(u string) string { return fmt.Sprintf(`{"plex_url":%q,"plex_token":%q}`, u, tok) }

		if rec := callWithToken(router, http.MethodPost, "/api/plex/test", testBody(other.URL)); rec.Code != http.StatusForbidden {
			t.Errorf("token-only test: %d, want 403", rec.Code)
		}
		if rec := callWithToken(router, http.MethodPut, "/api/plex/config", cfgBody(other.URL)); rec.Code != http.StatusForbidden {
			t.Errorf("token-only config: %d, want 403", rec.Code)
		}
		if rec := callWithSession(router, cookie, http.MethodPost, "/api/plex/test", testBody(other.URL)); rec.Code != http.StatusBadRequest {
			t.Errorf("session test with a foreign URL: %d, want 400", rec.Code)
		}
		if rec := callWithSession(router, cookie, http.MethodPut, "/api/plex/config", cfgBody(other.URL)); rec.Code != http.StatusBadRequest {
			t.Errorf("session config with a foreign URL: %d, want 400", rec.Code)
		}
		if u := config.Get().Plex.URL; u != catcher.URL {
			t.Fatalf("stored URL changed to %q", u)
		}
		if s := sent(); s != "" {
			t.Fatalf("a server received a request before the allowed one: %q", s)
		}
		// The stored URL (trailing slash included) still uses the stored token.
		rec := callWithSession(router, cookie, http.MethodPost, "/api/plex/test", testBody(catcher.URL+"/"))
		if rec.Code != http.StatusOK || !strings.Contains(strings.ReplaceAll(rec.Body.String(), " ", ""), `"ok":true`) {
			t.Errorf("session test with the stored URL: %d %s", rec.Code, rec.Body.String())
		}
		if s := sent(); s != "plex-secret" {
			t.Errorf("stored URL received %q, want the stored token", s)
		}
		mu.Lock()
		got = nil
		mu.Unlock()
		if rec := callWithSession(router, cookie, http.MethodPut, "/api/plex/config", cfgBody(catcher.URL)); rec.Code != http.StatusOK {
			t.Errorf("session config with the stored URL: %d %s", rec.Code, rec.Body.String())
		}
		if config.Get().Plex.Token != "plex-secret" {
			t.Errorf("stored token lost")
		}
	}
	// A new URL with a typed token is accepted.
	body := fmt.Sprintf(`{"plex_url":%q,"plex_token":"typed"}`, other.URL)
	if rec := callWithSession(router, cookie, http.MethodPut, "/api/plex/config", body); rec.Code != http.StatusOK {
		t.Errorf("new URL with a typed token: %d %s", rec.Code, rec.Body.String())
	}
}
