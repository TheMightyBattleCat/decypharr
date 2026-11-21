package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

const crossOriginRefused = "cross-origin request refused"

// installWithoutLogin sets up an installed instance with the login off: one
// Usenet provider, a download folder, use_auth false.
func installWithoutLogin(t *testing.T, urlBase string) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	downloads := t.TempDir()
	if _, err := config.Update(func(c *config.Config) error {
		c.DownloadFolder = downloads
		c.Usenet.Providers = []config.UsenetProvider{{Host: "news.invalid", Port: 563, Username: "u", Password: "p", SSL: true, MaxConnections: 1}}
		c.UseAuth = false
		c.URLBase = urlBase
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := config.Get().SetupComplete(); err != nil {
		t.Fatalf("test setup: install not complete: %v", err)
	}
}

func serveWithHeaders(h http.Handler, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Host = "decypharr.lan:8282"
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func refusedCrossOrigin(rec *httptest.ResponseRecorder) bool {
	return rec.Code == http.StatusForbidden && strings.Contains(rec.Body.String(), crossOriginRefused)
}

// With the login off, a page on another site must not change the login with
// a no-preflight text/plain POST, nor delete NZBs through a SABnzbd GET sent
// by an <img>, nor write through WebDAV. The Arrs (no headers) and our own
// pages (same-origin) still get through.
func TestCrossOriginStateChangesRefusedWithLoginOff(t *testing.T) {
	updateAuth := `{"username":"a","password":"b","confirm_password":"b"}`
	crossSite := map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://evil.example", "Content-Type": "text/plain"}
	sameSite := map[string]string{"Sec-Fetch-Site": "same-site", "Origin": "http://decypharr.lan:9000", "Content-Type": "text/plain"}
	foreignOriginOnly := map[string]string{"Origin": "https://evil.example", "Content-Type": "text/plain"}
	otherPortOriginOnly := map[string]string{"Origin": "http://decypharr.lan:9000", "Content-Type": "text/plain"}
	sameOrigin := map[string]string{"Sec-Fetch-Site": "same-origin", "Origin": "http://decypharr.lan:8282"}
	ownOriginOnly := map[string]string{"Origin": "http://decypharr.lan:8282"}

	for _, tc := range []struct {
		name    string
		urlBase string
		target  string
		headers map[string]string
		refused bool
	}{
		{name: "cross-site", urlBase: "/", target: "/api/update-auth", headers: crossSite, refused: true},
		{name: "same-site page on another port", urlBase: "/", target: "/api/update-auth", headers: sameSite, refused: true},
		{name: "foreign Origin, no Sec-Fetch-Site", urlBase: "/", target: "/api/update-auth", headers: foreignOriginOnly, refused: true},
		{name: "Origin on another port, no Sec-Fetch-Site", urlBase: "/", target: "/api/update-auth", headers: otherPortOriginOnly, refused: true},
		{name: "cross-site under a URL base", urlBase: "/decypharr/", target: "/decypharr/api/update-auth", headers: crossSite, refused: true},
		{name: "no headers (Arr, curl)", urlBase: "/", target: "/api/update-auth"},
		{name: "same-origin (our UI)", urlBase: "/", target: "/api/update-auth", headers: sameOrigin},
		{name: "own Origin, no Sec-Fetch-Site", urlBase: "/", target: "/api/update-auth", headers: ownOriginOnly},
		{name: "same-origin under a URL base", urlBase: "/decypharr/", target: "/decypharr/api/update-auth", headers: sameOrigin},
	} {
		t.Run("update-auth "+tc.name, func(t *testing.T) {
			installWithoutLogin(t, tc.urlBase)
			s := New(newTestManager(t))
			rec := serveWithHeaders(s.router, http.MethodPost, tc.target, updateAuth, tc.headers)
			auth := config.Get().GetAuth()
			changed := auth != nil && auth.Username == "a"
			if tc.refused {
				if !refusedCrossOrigin(rec) {
					t.Errorf("status %d %q, want 403 %q", rec.Code, strings.TrimSpace(rec.Body.String()), crossOriginRefused)
				}
				if changed {
					t.Errorf("the refused request still saved a login")
				}
				return
			}
			if rec.Code != http.StatusOK || !changed {
				t.Errorf("status %d %q, login saved %v: want 200 and the login saved", rec.Code, strings.TrimSpace(rec.Body.String()), changed)
			}
		})
	}

	sabDeleteFailed := "/sabnzbd/api?mode=queue&name=delete&value=failed"
	for _, tc := range []struct {
		name    string
		method  string
		target  string
		headers map[string]string
		refused bool
	}{
		{name: "SAB delete GET, cross-site", method: http.MethodGet, target: sabDeleteFailed, headers: map[string]string{"Sec-Fetch-Site": "cross-site"}, refused: true},
		{name: "SAB delete GET, foreign Origin", method: http.MethodGet, target: sabDeleteFailed, headers: map[string]string{"Origin": "https://evil.example"}, refused: true},
		{name: "SAB delete GET, no headers", method: http.MethodGet, target: sabDeleteFailed},
		{name: "SAB delete GET, same-origin", method: http.MethodGet, target: sabDeleteFailed, headers: sameOrigin},
		{name: "qBit GET, cross-site", method: http.MethodGet, target: "/api/v2/app/version", headers: map[string]string{"Sec-Fetch-Site": "cross-site"}, refused: true},
		{name: "Arr webhook, cross-site", method: http.MethodPost, target: "/webhooks/arr", headers: crossSite, refused: true},
		{name: "WebDAV DELETE, foreign Origin", method: http.MethodDelete, target: "/webdav/__all__/x.mkv", headers: foreignOriginOnly, refused: true},
		{name: "WebDAV DELETE, no headers", method: http.MethodDelete, target: "/webdav/__all__/x.mkv"},
		{name: "WebDAV PROPFIND, foreign Origin", method: "PROPFIND", target: "/webdav/", headers: foreignOriginOnly},
		{name: "API GET, cross-site", method: http.MethodGet, target: "/api/arrs", headers: crossSite},
		{name: "login page, cross-site", method: http.MethodGet, target: "/login", headers: crossSite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installWithoutLogin(t, "/")
			s := New(newTestManager(t))
			rec := serveWithHeaders(s.router, tc.method, tc.target, "", tc.headers)
			if got := refusedCrossOrigin(rec); got != tc.refused {
				t.Errorf("%s %s: status %d %q, refused %v, want %v", tc.method, tc.target, rec.Code, strings.TrimSpace(rec.Body.String()), got, tc.refused)
			}
		})
	}
}
