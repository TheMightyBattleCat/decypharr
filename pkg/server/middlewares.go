package server

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	json "github.com/bytedance/sonic"

	"github.com/sirrobot01/decypharr/internal/config"
)

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The session cookie's path ends in a slash, so a browser sends none
		// for the URL base without it: send the client to the base with the
		// slash before looking for a session.
		if s.isBareURLBase(r) {
			rel := "/"
			if r.URL.RawQuery != "" {
				rel += "?" + r.URL.RawQuery
			}
			s.redirect(w, r, rel, http.StatusMovedPermanently)
			return
		}

		// Check if setup is needed
		cfg := config.Get()
		if !cfg.UseAuth {
			next.ServeHTTP(w, r)
			return
		}

		isAPI := s.isAPIRequest(r)

		if cfg.NeedsAuth() {
			if isAPI {
				s.sendJSONError(w, "Authentication setup required", http.StatusUnauthorized)
			} else {
				s.redirect(w, r, "/register", http.StatusSeeOther)
			}
			return
		}

		if s.validSession(r, cfg) {
			next.ServeHTTP(w, r)
			return
		}
		if s.isValidAPIToken(r) {
			next.ServeHTTP(w, markTokenOnly(r))
			return
		}
		if isAPI {
			s.sendJSONError(w, "Authentication required. Please provide a valid API token in the Authorization header (Bearer <token>) or authenticate via session cookies.", http.StatusUnauthorized)
		} else {
			s.redirect(w, r, "/login", http.StatusSeeOther)
		}
	})
}

type tokenOnlyKey struct{}

// markTokenOnly records that r got in with the API token alone, with no
// signed-in session.
func markTokenOnly(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), tokenOnlyKey{}, true))
}

// authedBySession reports whether r is the owner's own session rather than a
// caller holding only the API token. The token is also the password the Arrs
// store for the qBittorrent and SABnzbd APIs, so it must not be able to read
// the stored secrets, change the login or replace the config. With the login
// off, or before one is stored, there is no session to ask for and every
// request counts as the owner's.
func authedBySession(r *http.Request) bool {
	tokenOnly, _ := r.Context().Value(tokenOnlyKey{}).(bool)
	return !tokenOnly
}

// requireSession refuses a request that authenticated with the API token
// alone (see authedBySession).
func (s *Server) requireSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authedBySession(r) {
			s.sendJSONError(w, "This action needs a signed-in session; the API token is not enough", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// validSession reports whether r carries a session cookie that is valid for
// the stored credentials. A session is valid only for the credentials it
// logged in under: saving the credentials again (a new password, a new API
// token, Sign out everywhere) changes their session version. It must also
// carry a session id that has not signed out; a cookie from before session
// ids has none and must log in again.
func (s *Server) validSession(r *http.Request, cfg *config.Config) bool {
	if s.cookie == nil {
		return false
	}
	session, err := s.cookie.Get(r, "auth-session")
	auth, ok := session.Values["authenticated"].(bool)
	version, hasVersion := session.Values["auth_version"].(string)
	sid, hasSID := session.Values["sid"].(string)
	currentAuth := cfg.GetAuth()
	return err == nil && ok && auth && hasVersion && currentAuth != nil && version == currentAuth.SessionVersion &&
		hasSID && sid != "" && !s.signedOutSet().has(sid)
}

// setupAuthMiddleware guards the setup wizard's write routes. They are public
// only while no credential is stored (a fresh install, or the login turned
// off). Once one is, they need the owner's signed-in session, whatever
// SetupComplete says: a config that stops validating must not hand the
// wizard (turn the login off, install a provider, restore an archive over
// config.json and auth.json) to anyone who can reach the port, nor to a
// caller holding only the API token (see authedBySession).
func (s *Server) setupAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := config.Get()
		if !cfg.UseAuth || cfg.NeedsAuth() || s.validSession(r, cfg) {
			next.ServeHTTP(w, r)
			return
		}
		if s.isValidAPIToken(r) {
			s.sendJSONError(w, "The setup wizard needs a signed-in session; the API token is not enough", http.StatusForbidden)
			return
		}
		s.sendJSONError(w, "Authentication required: a login is already set up", http.StatusUnauthorized)
	})
}

// redirect sends the client to rel, a path below the URL base.
func (s *Server) redirect(w http.ResponseWriter, r *http.Request, rel string, code int) {
	base := strings.TrimSuffix(s.urlBase, "/")
	http.Redirect(w, r, base+"/"+strings.TrimPrefix(rel, "/"), code)
}

// isBareURLBase reports whether r is a GET or HEAD for the URL base without
// its trailing slash. With the base at the root there is no such path.
func (s *Server) isBareURLBase(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	bare := strings.TrimSuffix(s.urlBase, "/")
	return bare != "" && r.URL.Path == bare
}

// trimURLBase returns r's path with the URL base trimmed off.
func (s *Server) trimURLBase(r *http.Request) string {
	path := r.URL.Path
	if urlBase := strings.TrimSuffix(s.urlBase, "/"); urlBase != "" {
		path = strings.TrimPrefix(path, urlBase)
	}
	return path
}

// isAPIRequest reports whether an authentication failure should be returned as
// JSON instead of redirecting the caller to the login page.
func (s *Server) isAPIRequest(r *http.Request) bool {
	path := s.trimURLBase(r)
	return strings.HasPrefix(path, "/api/") || strings.HasPrefix(path, "/webhooks/")
}

// sameOriginOnly refuses a state-changing request that a browser sent from
// another page. It applies whatever use_auth is: with the login off every
// route is open, and handlers read JSON from any Content-Type, so a
// no-preflight text/plain POST from any site would otherwise get through;
// with the login on, a page on another port of the same host or on a sibling
// subdomain is same-site and carries the session cookie. The Arrs, Plex,
// rclone and curl send neither Origin nor Sec-Fetch-Site, so they pass.
func (s *Server) sameOriginOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !changesState(r.Method, s.trimURLBase(r)) || sameOriginRequest(r) {
			next.ServeHTTP(w, r)
			return
		}
		// The path only: a query string can carry keys.
		s.logger.Warn().
			Str("method", r.Method).
			Str("path", r.URL.Path).
			Str("origin", r.Header.Get("Origin")).
			Str("sec_fetch_site", r.Header.Get("Sec-Fetch-Site")).
			Msg("cross-origin request refused")
		http.Error(w, "cross-origin request refused", http.StatusForbidden)
	})
}

// changesState reports whether a request with this method to this path (URL
// base already trimmed) can change state, and so must come from our own
// pages or from a client that is not a browser.
func changesState(method, path string) bool {
	under := func(prefix string) bool {
		return path == prefix || strings.HasPrefix(path, prefix+"/")
	}
	readOnly := method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions
	switch {
	case under("/sabnzbd"), under("/api/v2"):
		// Every method: the SABnzbd API changes state on GET
		// (mode=queue&name=delete, mode=addurl), and an <img> on any page
		// sends a GET with no CORS involved.
		return true
	case under("/api"), under("/webhooks"):
		return !readOnly
	case under("/webdav"):
		return !readOnly && method != "PROPFIND"
	case under("/register"), under("/login"):
		// The sign-in and first-run pages: /register reads a form body,
		// which another site can post without a preflight.
		return !readOnly
	}
	return false
}

// sameOriginRequest reports whether r came from one of our own pages, or
// from something that is not a browser page. Sec-Fetch-Site, when a browser
// sends it, settles it: same-origin or none (typed or bookmarked) passes,
// same-site and cross-site do not. Without it, a request with no Origin
// passes, and one with an Origin passes only when the Origin's host and port
// are the request's own Host or X-Forwarded-Host, which a page on another
// site cannot set.
func sameOriginRequest(r *http.Request) bool {
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" {
		switch strings.ToLower(strings.TrimSpace(site)) {
		case "same-origin", "none":
			return true
		}
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	if fwd := r.Header.Get("X-Forwarded-Host"); fwd != "" {
		first, _, _ := strings.Cut(fwd, ",")
		if strings.EqualFold(u.Host, strings.TrimSpace(first)) {
			return true
		}
	}
	return false
}

// sendJSONError sends a JSON error response
func (s *Server) sendJSONError(w http.ResponseWriter, message string, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	err := json.ConfigDefault.NewEncoder(w).Encode(map[string]any{
		"error":  message,
		"status": statusCode,
	})
	if err != nil {
		return
	}
}

// setupRedirectMiddleware redirects to /setup if setup is not completed
func (s *Server) setupRedirectMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := config.Get()
		// Every comparison is against the path below the URL base.
		path := s.trimURLBase(r)

		// Skip setup check for setup-related routes
		if strings.HasPrefix(path, "/setup") ||
			strings.HasPrefix(path, "/api/setup") ||
			strings.HasPrefix(path, "/api/login") ||
			strings.HasPrefix(path, "/api/logout") ||
			strings.HasPrefix(path, "/api/config") ||
			strings.HasPrefix(path, "/assets") ||
			strings.HasPrefix(path, "/images") ||
			path == "/version" {
			next.ServeHTTP(w, r)
			return
		}
		// With a login stored, the owner can still sign in (and out) and
		// open the settings page to undo a config that stopped validating;
		// all stay behind the login.
		if (path == "/login" || path == "/logout" || path == "/settings") && cfg.UseAuth && !cfg.NeedsAuth() {
			next.ServeHTTP(w, r)
			return
		}

		// Check if setup is completed
		if err := cfg.SetupComplete(); err != nil {
			isAPI := s.isAPIRequest(r)
			if isAPI {
				s.sendJSONError(w, fmt.Sprintf("[error] %s Setup wizard must be completed first. Please visit /setup", err), http.StatusServiceUnavailable)
			} else {
				s.redirect(w, r, "/setup", http.StatusSeeOther)
			}
			return
		}

		next.ServeHTTP(w, r)
	})
}
