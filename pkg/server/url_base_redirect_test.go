package server

import (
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

// baseRouter mounts the web routes under base the way New does.
func baseRouter(t *testing.T, base string) http.Handler {
	t.Helper()
	s := &Server{logger: zerolog.Nop(), manager: newTestManager(t), cookie: sessions.NewCookieStore([]byte("k")),
		templates: template.Must(template.ParseFS(content, "templates/*.html")), urlBase: base}
	routePath := base
	if routePath != "/" {
		routePath = strings.TrimSuffix(routePath, "/")
	}
	r := chi.NewRouter()
	r.Route(routePath, func(r chi.Router) {
		r.Mount("/", s.WebRoutes())
	})
	return r
}

type redirectCase struct {
	method, path, body string
	code               int
	location           string
}

func checkRedirects(t *testing.T, router http.Handler, cookie *http.Cookie, cases []redirectCase) {
	t.Helper()
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if cookie != nil {
			req.AddCookie(cookie)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if got := rec.Header().Get("Location"); rec.Code != tc.code || got != tc.location {
			t.Errorf("%s %s: %d Location %q, want %d %q", tc.method, tc.path, rec.Code, got, tc.code, tc.location)
		}
	}
}

// Every redirect stays under the URL base: a proxy that publishes only the
// base has nothing at /login.
func TestRedirectsStayUnderTheURLBase(t *testing.T) {
	for _, base := range []string{"/", "/dp/"} {
		t.Run(base, func(t *testing.T) {
			installWithLogin(t)
			router := baseRouter(t, base)
			login := `{"username":"admin","password":"pw"}`
			checkRedirects(t, router, nil, []redirectCase{
				{"GET", base, "", 303, base + "login"},
				{"GET", base + "browse", "", 303, base + "login"},
				{"POST", base + "login", login, 303, base},
				{"GET", base + "register", "", 303, base},
				{"GET", base + "setup", "", 303, base},
			})

			// No login stored yet.
			if _, err := config.Update(func(c *config.Config) error {
				return c.SaveAuth(&config.Auth{APIToken: "tok"})
			}); err != nil {
				t.Fatal(err)
			}
			checkRedirects(t, router, nil, []redirectCase{
				{"GET", base, "", 303, base + "register"},
				{"GET", base + "login", "", 303, base + "register"},
			})
		})
	}
}

// With a config that does not validate, the setup redirect sees paths below
// the URL base: the wizard, its assets, the login and the settings page are
// served as at "/", and everything else goes to the wizard under the base.
func TestSetupRedirectUnderTheURLBase(t *testing.T) {
	for _, base := range []string{"/", "/dp/"} {
		t.Run(base, func(t *testing.T) {
			installWithLogin(t)
			if _, err := config.Update(func(c *config.Config) error {
				c.Usenet.Providers = nil
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			router := baseRouter(t, base)
			checkRedirects(t, router, nil, []redirectCase{
				{"GET", base + "setup", "", 200, ""},
				{"GET", base + "login", "", 200, ""},
				{"GET", base + "version", "", 200, ""},
				{"GET", base + "assets/js/common.js", "", 200, ""},
				{"GET", base + "images/logo.png", "", 200, ""},
				{"GET", base, "", 303, base + "setup"},
				{"GET", base + "browse", "", 303, base + "setup"},
				{"GET", base + "settings", "", 303, base + "login"},
			})
			req := httptest.NewRequest(http.MethodPost, base+"login", strings.NewReader(`{"username":"admin","password":"pw"}`))
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			cookies := rec.Result().Cookies()
			if len(cookies) == 0 {
				t.Fatalf("sign-in set no cookie: %d %q", rec.Code, rec.Body.String())
			}
			checkRedirects(t, router, cookies[0], []redirectCase{{"GET", base + "settings", "", 200, ""}})
		})
	}
}

// The session cookie's path is the base with its slash, so a browser sends no
// cookie for the base without it. That path is redirected to the one with the
// slash instead of being read as signed out.
func TestBaseWithoutItsSlashRedirectsToTheBase(t *testing.T) {
	installWithLogin(t)
	router := baseRouter(t, "/dp/")
	checkRedirects(t, router, nil, []redirectCase{
		{"GET", "/dp", "", 301, "/dp/"},
		{"GET", "/dp?a=1", "", 301, "/dp/?a=1"},
		{"GET", "/dp/", "", 303, "/dp/login"},
	})

	// The router has no HEAD or POST route for the page, so these two go to
	// the middleware itself.
	s := &Server{logger: zerolog.Nop(), cookie: sessions.NewCookieStore([]byte("k")), urlBase: "/dp/"}
	protected := s.authMiddleware(http.NotFoundHandler())
	checkRedirects(t, protected, nil, []redirectCase{
		{"HEAD", "/dp", "", 301, "/dp/"},
		{"POST", "/dp", "", 303, "/dp/login"},
	})

	// At the root there is no slash to add.
	installWithLogin(t)
	checkRedirects(t, baseRouter(t, "/"), nil, []redirectCase{
		{"GET", "/", "", 303, "/login"},
	})
}
