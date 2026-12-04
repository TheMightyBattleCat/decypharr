package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSameOriginRequestRule(t *testing.T) {
	for _, tc := range []struct {
		name      string
		host      string
		site      string
		origin    string
		forwarded string
		want      bool
	}{
		{name: "nothing (Arr, Plex, rclone, curl)", host: "h:8282", want: true},
		{name: "same-origin", host: "h:8282", site: "same-origin", origin: "http://h:8282", want: true},
		{name: "none (typed URL)", host: "h:8282", site: "none", want: true},
		{name: "same-origin in capitals", host: "h:8282", site: "Same-Origin", want: true},
		{name: "same-site", host: "h:8282", site: "same-site", origin: "http://h:9000"},
		{name: "cross-site", host: "h:8282", site: "cross-site", origin: "https://evil.example"},
		{name: "unknown Sec-Fetch-Site", host: "h:8282", site: "bogus"},
		{name: "Sec-Fetch-Site wins over a matching Origin", host: "h:8282", site: "cross-site", origin: "http://h:8282"},
		{name: "Origin equals Host with port", host: "h:8282", origin: "http://h:8282", want: true},
		{name: "Origin equals Host without port", host: "decypharr.example.com", origin: "https://decypharr.example.com", want: true},
		{name: "Origin host case differs", host: "H:8282", origin: "http://h:8282", want: true},
		{name: "Origin on another port of the same host", host: "h:8282", origin: "http://h:9000"},
		{name: "Origin with a port, Host without", host: "h", origin: "http://h:8282"},
		{name: "Origin without a port, Host with one", host: "h:8282", origin: "http://h"},
		{name: "foreign Origin", host: "h:8282", origin: "https://evil.example"},
		{name: "null Origin", host: "h:8282", origin: "null"},
		{name: "Origin equals X-Forwarded-Host", host: "127.0.0.1:8282", origin: "https://d.example.com", forwarded: "d.example.com", want: true},
		{name: "Origin equals the first X-Forwarded-Host", host: "127.0.0.1:8282", origin: "https://d.example.com", forwarded: "d.example.com, proxy.lan", want: true},
		{name: "Origin equals only a later X-Forwarded-Host", host: "127.0.0.1:8282", origin: "https://proxy.lan", forwarded: "d.example.com, proxy.lan"},
		{name: "Origin differs from X-Forwarded-Host", host: "127.0.0.1:8282", origin: "https://evil.example", forwarded: "d.example.com"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/api/x", nil)
			r.Host = tc.host
			if tc.site != "" {
				r.Header.Set("Sec-Fetch-Site", tc.site)
			}
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if tc.forwarded != "" {
				r.Header.Set("X-Forwarded-Host", tc.forwarded)
			}
			if got := sameOriginRequest(r); got != tc.want {
				t.Errorf("sameOriginRequest = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestChangesStateRule(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		want         bool
	}{
		{http.MethodPost, "/api/update-auth", true},
		{http.MethodPost, "/api/setup/complete", true},
		{http.MethodDelete, "/api/torrents/x", true},
		{http.MethodGet, "/api/arrs", false},
		{http.MethodHead, "/api/arrs", false},
		{http.MethodOptions, "/api/arrs", false},
		{http.MethodGet, "/api/v2/torrents/info", true},
		{http.MethodPost, "/api/v2/auth/login", true},
		{http.MethodGet, "/sabnzbd/api", true},
		{http.MethodGet, "/sabnzbd", true},
		{http.MethodPost, "/webhooks/arr", true},
		{http.MethodPost, "/webhooks/tautulli", true},
		{http.MethodGet, "/webhooks/arr", false},
		{http.MethodDelete, "/webdav/x", true},
		{http.MethodPut, "/webdav/x", true},
		{"MOVE", "/webdav/x", true},
		{"MKCOL", "/webdav", true},
		{"PROPFIND", "/webdav/x", false},
		{http.MethodGet, "/webdav/x", false},
		{http.MethodGet, "/stream/x", false},
		{http.MethodPost, "/login", true},
		{http.MethodGet, "/login", false},
		{http.MethodPost, "/register", true},
		{http.MethodGet, "/register", false},
		{http.MethodPost, "/skip-auth", true},
		{http.MethodPost, "/registerx", false},
		{http.MethodPost, "/apix", false},
		{http.MethodGet, "/sabnzbdx", false},
		{http.MethodPost, "/webdavx", false},
	} {
		if got := changesState(tc.method, tc.path); got != tc.want {
			t.Errorf("changesState(%s, %s) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}
}
