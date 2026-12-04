package server

import (
	"cmp"
	"html/template"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/gorilla/sessions"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// serverCookieStore has the options New gives the store, before a sign-in
// adjusts them. The library's own defaults already set Secure.
func serverCookieStore() *sessions.CookieStore {
	store := sessions.NewCookieStore([]byte("k"))
	store.Options = &sessions.Options{Path: "/", MaxAge: 86400 * 7, HttpOnly: true, SameSite: http.SameSiteLaxMode}
	return store
}

// cookieRouter is baseRouter with that store.
func cookieRouter(t *testing.T, base string) http.Handler {
	t.Helper()
	s := &Server{logger: zerolog.Nop(), manager: newTestManager(t), cookie: serverCookieStore(),
		templates: template.Must(template.ParseFS(content, "templates/*.html")), urlBase: base}
	r := chi.NewRouter()
	r.Route(cmp.Or(strings.TrimSuffix(base, "/"), "/"), func(r chi.Router) {
		r.Mount("/", s.WebRoutes())
	})
	return r
}

// postLogin posts the login form under base and returns the cookies set.
func postLogin(t *testing.T, router http.Handler, base string, edit func(*http.Request)) []*http.Cookie {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, base+"login", strings.NewReader(`{"username":"admin","password":"pw"}`))
	if edit != nil {
		edit(req)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("sign-in: %d, want 303", rec.Code)
	}
	return rec.Result().Cookies()
}

// The session cookie is scoped to the URL base, so other apps on the same
// host never receive it, and is Secure when the client came over HTTPS.
func TestSessionCookieIsScopedToTheURLBase(t *testing.T) {
	for _, base := range []string{"/", "/dp/"} {
		for _, proto := range []string{"", "http", "https", "HTTPS, http"} {
			t.Run(base+" "+proto, func(t *testing.T) {
				installWithLogin(t)
				config.Get().URLBase = base
				cookies := postLogin(t, cookieRouter(t, base), base, func(r *http.Request) {
					if proto != "" {
						r.Header.Set("X-Forwarded-Proto", proto)
					}
				})
				if len(cookies) != 1 || cookies[0].Path != base {
					t.Fatalf("cookies = %v, want one with Path %s", cookies, base)
				}
				if want := strings.HasPrefix(strings.ToLower(proto), "https"); cookies[0].Secure != want {
					t.Errorf("Secure = %v, want %v", cookies[0].Secure, want)
				}
			})
		}
	}
}

// A browser still holding the cookie an earlier version set on "/" signs in,
// is told to drop that one, and is signed out of both by a sign-out.
func TestSignInAndOutExpireTheOldRootCookie(t *testing.T) {
	installWithLogin(t)
	config.Get().URLBase = "/dp/"
	router := cookieRouter(t, "/dp/")
	old := &http.Cookie{Name: "auth-session", Value: "left-over"}

	cookies := postLogin(t, router, "/dp/", func(r *http.Request) { r.AddCookie(old) })
	if len(cookies) != 2 || cookies[0].Path != "/" || cookies[0].MaxAge >= 0 ||
		cookies[1].Path != "/dp/" || cookies[1].MaxAge <= 0 {
		t.Fatalf("cookies = %v, want the / one expired and then the /dp/ one set", cookies)
	}

	s := &Server{cookie: serverCookieStore(), urlBase: "/dp/"}
	req := httptest.NewRequest(http.MethodGet, "/dp/logout", nil)
	req.AddCookie(old)
	rec := httptest.NewRecorder()
	s.LogoutHandler(rec, req)
	paths := map[string]bool{}
	for _, c := range rec.Result().Cookies() {
		paths[c.Path] = c.MaxAge < 0
	}
	if !paths["/"] || !paths["/dp/"] {
		t.Errorf("sign-out cookies = %v, want both paths expired", rec.Result().Cookies())
	}
}
