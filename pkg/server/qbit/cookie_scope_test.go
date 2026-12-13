package qbit

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The SID cookie is scoped to the URL base and is Secure over HTTPS. An SID
// an earlier version set on "/" is expired, ahead of the new one.
func TestSIDCookieIsScopedToTheURLBase(t *testing.T) {
	_, routes := newSIDTestQBit(t)
	previous := config.Get().URLBase
	t.Cleanup(func() { config.Get().URLBase = previous })

	login := func(proto string, old *http.Cookie) []*http.Cookie {
		t.Helper()
		form := url.Values{"username": {sidTestUser}, "password": {sidTestPassword}}
		req := httptest.NewRequest(http.MethodPost, "/auth/login", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if proto != "" {
			req.Header.Set("X-Forwarded-Proto", proto)
		}
		if old != nil {
			req.AddCookie(old)
		}
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("login status = %d", rec.Code)
		}
		return rec.Result().Cookies()
	}
	old := &http.Cookie{Name: "SID", Value: "left-over"}

	for _, base := range []string{"/", "/dp/"} {
		config.Get().URLBase = base
		for _, proto := range []string{"", "https"} {
			cookies := login(proto, nil)
			if len(cookies) != 1 || cookies[0].Path != base || cookies[0].Secure != (proto == "https") {
				t.Errorf("base %s proto %q: cookies = %v", base, proto, cookies)
			}
		}
	}

	config.Get().URLBase = "/dp/"
	cookies := login("", old)
	if len(cookies) != 2 || cookies[0].Path != "/" || cookies[0].MaxAge >= 0 ||
		cookies[1].Path != "/dp/" || cookies[1].Value == "" {
		t.Errorf("cookies = %v, want the / one expired and then the /dp/ one set", cookies)
	}

	config.Get().URLBase = "/"
	if cookies := login("", old); len(cookies) != 1 || cookies[0].Value == "" {
		t.Errorf("base /: cookies = %v, want only the new SID", cookies)
	}
}
