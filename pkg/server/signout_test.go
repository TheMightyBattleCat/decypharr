package server

import (
	"html/template"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/sessions"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// signOutServer is a server on the web routes with the cookie key the real
// one uses, so a second one built on the same config folder and manager
// stands for a restart.
func signOutServer(t *testing.T, mgr *manager.Manager) http.Handler {
	t.Helper()
	s := &Server{logger: zerolog.Nop(), manager: mgr,
		cookie:    sessions.NewCookieStore([]byte(config.Get().SecretKey())),
		templates: template.Must(template.ParseFS(content, "templates/*.html")), urlBase: "/"}
	return s.WebRoutes()
}

func signOutDo(t *testing.T, h http.Handler, method, path, body string, cookie *http.Cookie, header map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if cookie != nil {
		req.AddCookie(cookie)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func signOutLogin(t *testing.T, h http.Handler) *http.Cookie {
	t.Helper()
	rec := signOutDo(t, h, http.MethodPost, "/login", `{"username":"admin","password":"pw"}`, nil, nil)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("login: %d %s", rec.Code, rec.Body.String())
	}
	for _, c := range rec.Result().Cookies() {
		if c.Name == "auth-session" && c.MaxAge >= 0 {
			return c
		}
	}
	t.Fatal("login set no session cookie")
	return nil
}

func configStatus(t *testing.T, h http.Handler, cookie *http.Cookie) int {
	t.Helper()
	return signOutDo(t, h, http.MethodGet, "/api/config", "", cookie, nil).Code
}

// A sign-out ends that browser's session for good: the cookie expires, and
// the same cookie value sent again is refused, also after a restart. Other
// browsers stay signed in, and every page offers the sign-out.
func TestSignOutRefusesTheSameCookieAgain(t *testing.T) {
	installWithLogin(t)
	mgr := newTestManager(t)
	h := signOutServer(t, mgr)
	cookie, other := signOutLogin(t, h), signOutLogin(t, h)
	if code := configStatus(t, h, cookie); code != http.StatusOK {
		t.Fatalf("signed-in GET /api/config: %d", code)
	}

	for _, page := range []string{"/", "/settings", "/browse"} {
		body := signOutDo(t, h, http.MethodGet, page, "", cookie, nil).Body.String()
		if !strings.Contains(body, `action="/logout"`) || !strings.Contains(body, "Sign out") {
			t.Errorf("page %s offers no sign-out", page)
		}
	}
	if body := signOutDo(t, h, http.MethodGet, "/settings", "", cookie, nil).Body.String(); !strings.Contains(body, "Sign out everywhere") {
		t.Error("Settings offers no Sign out everywhere")
	}

	rec := signOutDo(t, h, http.MethodPost, "/logout", "", cookie, nil)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
		t.Fatalf("POST /logout: %d Location %q, want 303 /login", rec.Code, rec.Header().Get("Location"))
	}
	expired := false
	for _, c := range rec.Result().Cookies() {
		if c.Name == "auth-session" && c.MaxAge < 0 {
			expired = true
		}
	}
	if !expired {
		t.Error("POST /logout did not expire the session cookie")
	}

	if code := configStatus(t, h, cookie); code != http.StatusUnauthorized {
		t.Errorf("the signed-out cookie sent again: GET /api/config %d, want 401", code)
	}
	if code := configStatus(t, signOutServer(t, mgr), cookie); code != http.StatusUnauthorized {
		t.Errorf("the signed-out cookie after a restart: GET /api/config %d, want 401", code)
	}
	if code := configStatus(t, h, other); code != http.StatusOK {
		t.Errorf("another browser after this one signed out: GET /api/config %d, want 200", code)
	}
	if code := configStatus(t, h, signOutLogin(t, h)); code != http.StatusOK {
		t.Errorf("a new login after the sign-out: GET /api/config %d, want 200", code)
	}
}

// Sign out everywhere refuses every browser's session, the caller's too, but
// keeps the login: the password still signs in and the API token still works.
func TestSignOutEverywhereKeepsTheLogin(t *testing.T) {
	installWithLogin(t)
	mgr := newTestManager(t)
	h := signOutServer(t, mgr)
	clicking, other := signOutLogin(t, h), signOutLogin(t, h)
	before := *config.Get().GetAuth()

	rec := signOutDo(t, h, http.MethodPost, "/api/sign-out-everywhere", "", clicking, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/sign-out-everywhere: %d %s", rec.Code, rec.Body.String())
	}
	for name, c := range map[string]*http.Cookie{"the clicking browser": clicking, "another browser": other} {
		if code := configStatus(t, h, c); code != http.StatusUnauthorized {
			t.Errorf("%s after Sign out everywhere: GET /api/config %d, want 401", name, code)
		}
	}
	after := config.Get().GetAuth()
	if after.Username != before.Username || after.Password != before.Password || after.APIToken != before.APIToken {
		t.Error("Sign out everywhere changed the login or the API token")
	}
	if code := signOutDo(t, h, http.MethodGet, "/api/config", "", nil, map[string]string{"Authorization": "Bearer tok"}).Code; code != http.StatusOK {
		t.Errorf("the API token after Sign out everywhere: GET /api/config %d, want 200", code)
	}
	if code := configStatus(t, h, signOutLogin(t, h)); code != http.StatusOK {
		t.Errorf("a password login after Sign out everywhere: GET /api/config %d, want 200", code)
	}

	// The API token alone cannot sign the owner out.
	tokenOnly := signOutDo(t, h, http.MethodPost, "/api/sign-out-everywhere", "", nil, map[string]string{"Authorization": "Bearer tok"})
	if tokenOnly.Code != http.StatusForbidden {
		t.Errorf("Sign out everywhere with the API token alone: %d, want 403", tokenOnly.Code)
	}
}

// A session cookie from before session ids has no id a sign-out could
// refuse; it must log in again.
func TestSessionWithoutIDIsRefused(t *testing.T) {
	installWithLogin(t)
	store := sessions.NewCookieStore([]byte(config.Get().SecretKey()))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	session, _ := store.Get(req, "auth-session")
	session.Values["authenticated"] = true
	session.Values["username"] = "admin"
	session.Values["auth_version"] = config.Get().GetAuth().SessionVersion
	if err := session.Save(req, rec); err != nil {
		t.Fatal(err)
	}
	if code := configStatus(t, signOutServer(t, newTestManager(t)), rec.Result().Cookies()[0]); code != http.StatusUnauthorized {
		t.Fatalf("a session with no id: GET /api/config %d, want 401", code)
	}
}

// A signed-out id is kept until its cookie can no longer be decoded, then
// dropped from the saved set.
func TestSignedOutIDsArePrunedAfterTheSessionAge(t *testing.T) {
	path := filepath.Join(t.TempDir(), signedOutFileName)
	now := time.Now()
	set := loadSignedOutSessions(path, zerolog.Nop())
	set.now = func() time.Time { return now }
	if err := set.add("old"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(sessionMaxAge - time.Second)
	if !set.has("old") {
		t.Fatal("id dropped before the session age")
	}
	now = now.Add(2 * time.Second)
	if set.has("old") {
		t.Fatal("id still refused after the session age")
	}
	if err := set.add("new"); err != nil {
		t.Fatal(err)
	}
	reloaded := loadSignedOutSessions(path, zerolog.Nop())
	if _, ok := reloaded.ids["old"]; ok || len(reloaded.ids) != 1 {
		t.Fatalf("saved set after the prune = %v, want only the new id", reloaded.ids)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("saved set mode: %v %v, want 600", info.Mode().Perm(), err)
	}
}
