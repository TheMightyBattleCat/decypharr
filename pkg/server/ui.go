package server

import (
	"fmt"
	"net/http"

	json "github.com/bytedance/sonic"
	"github.com/gorilla/sessions"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	"golang.org/x/crypto/bcrypt"
)

func (s *Server) LoginHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	if cfg.NeedsAuth() {
		s.redirect(w, r, "/register", http.StatusSeeOther)
		return
	}
	if r.Method == "GET" {
		data := map[string]any{
			"URLBase": cfg.URLBase,
			"Page":    "login",
			"Title":   "Login",
		}
		err := s.templates.ExecuteTemplate(w, "layout", data)
		if err != nil {
			s.logger.Warn().Err(err).Msg("error rendering /login template")
		}
		return
	}

	var credentials struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}

	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&credentials); err != nil {
		http.Error(w, "Invalid request", http.StatusBadRequest)
		return
	}

	if config.VerifyAuth(credentials.Username, credentials.Password) {
		session, _ := s.cookie.Get(r, "auth-session")
		session.Values["authenticated"] = true
		session.Values["username"] = credentials.Username
		session.Values["auth_version"] = sessionVersion(cfg)
		if err := s.saveSession(w, r, session); err != nil {
			http.Error(w, "Error saving session", http.StatusInternalServerError)
			return
		}
		s.redirect(w, r, "/", http.StatusSeeOther)
		return
	}

	http.Error(w, "Invalid credentials", http.StatusUnauthorized)
}

func (s *Server) LogoutHandler(w http.ResponseWriter, r *http.Request) {
	session, _ := s.cookie.Get(r, "auth-session")
	session.Values["authenticated"] = false
	session.Options.MaxAge = -1
	err := s.saveSession(w, r, session)
	if err != nil {
		return
	}
	s.redirect(w, r, "/login", http.StatusSeeOther)
}

func (s *Server) RegisterHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()

	// Registration exists only to set the first credential. Once one is
	// stored, or auth is off, it stays closed; otherwise anyone who can reach
	// the port could overwrite the stored username and password.
	if !cfg.NeedsAuth() {
		if r.Method == http.MethodPost {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		s.redirect(w, r, "/", http.StatusSeeOther)
		return
	}

	if r.Method == "GET" {
		data := map[string]any{
			"URLBase": cfg.URLBase,
			"Page":    "register",
			"Title":   "registerVolume",
		}
		err := s.templates.ExecuteTemplate(w, "layout", data)
		if err != nil {
			s.logger.Warn().Err(err).Msg("error rendering /register template")
		}
		return
	}

	username := r.FormValue("username")
	password := r.FormValue("password")
	confirmPassword := r.FormValue("confirmPassword")

	if username == "" || password == "" {
		http.Error(w, "Username and password are required", http.StatusBadRequest)
		return
	}
	if password != confirmPassword {
		http.Error(w, "Passwords do not match", http.StatusBadRequest)
		return
	}

	// Hash the password
	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		http.Error(w, "Error processing password", http.StatusInternalServerError)
		return
	}

	// Set the credentials. NeedsAuth is checked again on the copy being
	// saved, so two registrations racing each other cannot both succeed.
	closed := false
	updated, err := config.Update(func(next *config.Config) error {
		if !next.NeedsAuth() {
			closed = true
			return fmt.Errorf("registration is closed")
		}
		authCfg := next.GetAuth()
		authCfg.Username = username
		authCfg.Password = string(hashedPassword)
		return next.SaveAuth(authCfg)
	})
	if closed {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if err != nil {
		http.Error(w, "Error saving credentials", http.StatusInternalServerError)
		return
	}

	// Create a session
	session, _ := s.cookie.Get(r, "auth-session")
	session.Values["authenticated"] = true
	session.Values["username"] = username
	session.Values["auth_version"] = sessionVersion(updated)
	if err := s.saveSession(w, r, session); err != nil {
		http.Error(w, "Error saving session", http.StatusInternalServerError)
		return
	}

	s.redirect(w, r, "/", http.StatusSeeOther)
}

// renewSession signs the caller's own browser session in again under the
// credentials it has just saved, so only the other sessions are signed out.
// Call it only for a request that had a valid session before the save, and
// before writing the response. username is the new one, or empty to keep the
// session's. The save has already happened, so a failure here is only logged.
func (s *Server) renewSession(w http.ResponseWriter, r *http.Request, updated *config.Config, username string) {
	session, _ := s.cookie.Get(r, "auth-session")
	if username != "" {
		session.Values["username"] = username
	}
	session.Values["auth_version"] = sessionVersion(updated)
	if err := s.saveSession(w, r, session); err != nil {
		s.logger.Warn().Err(err).Msg("failed to renew the session after a credential change")
	}
}

// saveSession writes the session cookie for the URL base, Secure when the
// client came over HTTPS. Under a base it also expires the cookie an earlier
// version set on "/": the browser would otherwise keep that one, still signed
// in, after a sign-out.
func (s *Server) saveSession(w http.ResponseWriter, r *http.Request, session *sessions.Session) error {
	session.Options.Path = utils.CookiePath(s.urlBase)
	session.Options.Secure = utils.RequestIsHTTPS(r)
	if _, err := r.Cookie(session.Name()); err == nil && session.Options.Path != "/" {
		http.SetCookie(w, &http.Cookie{Name: session.Name(), Path: "/", MaxAge: -1})
	}
	return session.Save(r, w)
}

// sessionVersion is the version of the stored credentials that a new browser
// session records; authMiddleware refuses the session once it changes.
func sessionVersion(cfg *config.Config) string {
	if auth := cfg.GetAuth(); auth != nil {
		return auth.SessionVersion
	}
	return ""
}

func (s *Server) IndexHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	data := map[string]any{
		"URLBase":    cfg.URLBase,
		"Page":       "index",
		"Title":      "Queues",
		"SetupError": cfg.SetupError(),
	}
	err := s.templates.ExecuteTemplate(w, "layout", data)
	if err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /index template")
	}
}

func (s *Server) DownloadHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	debrids := make([]string, 0)
	for _, d := range cfg.Debrids {
		debrids = append(debrids, d.Name)
	}
	data := map[string]any{
		"URLBase":                 cfg.URLBase,
		"Page":                    "download",
		"Title":                   "Download",
		"Debrids":                 debrids,
		"HasMultiDebrid":          len(debrids) > 1,
		"downloadFolder":          cfg.DownloadFolder,
		"alwaysRemoveTrackerURLS": cfg.AlwaysRmTrackerUrls,
		"SetupError":              cfg.SetupError(),
	}
	err := s.templates.ExecuteTemplate(w, "layout", data)
	if err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /download template")
	}
}

func (s *Server) RepairHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	data := map[string]any{
		"URLBase":    cfg.URLBase,
		"Page":       "repair",
		"Title":      "Repair",
		"SetupError": cfg.SetupError(),
	}
	err := s.templates.ExecuteTemplate(w, "layout", data)
	if err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /repair template")
	}
}

func (s *Server) ConfigHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	data := map[string]any{
		"URLBase":    cfg.URLBase,
		"Page":       "config",
		"Title":      "Config",
		"SetupError": cfg.SetupError(),
	}
	err := s.templates.ExecuteTemplate(w, "layout", data)
	if err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /config template")
	}
}

func (s *Server) StatsHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	data := map[string]any{
		"URLBase": cfg.URLBase,
		"Page":    "stats",
		"Title":   "Statistics",
	}
	err := s.templates.ExecuteTemplate(w, "layout", data)
	if err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /stats template")
	}
}

func (s *Server) BrowseHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	data := map[string]any{
		"URLBase":    cfg.URLBase,
		"Page":       "browse",
		"Title":      "Browse Torrents",
		"SetupError": cfg.SetupError(),
	}
	err := s.templates.ExecuteTemplate(w, "layout", data)
	if err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /browse template")
	}
}

func (s *Server) BackupsHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	data := map[string]any{
		"URLBase":    cfg.URLBase,
		"Page":       "backups",
		"Title":      "Backups",
		"SetupError": cfg.SetupError(),
	}
	if err := s.templates.ExecuteTemplate(w, "layout", data); err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /backups template")
	}
}

func (s *Server) LinksHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	data := map[string]any{
		"URLBase":    cfg.URLBase,
		"Page":       "links",
		"Title":      "Library Links",
		"SetupError": cfg.SetupError(),
	}
	if err := s.templates.ExecuteTemplate(w, "layout", data); err != nil {
		s.logger.Warn().Err(err).Msg("error rendering /links template")
	}
}
