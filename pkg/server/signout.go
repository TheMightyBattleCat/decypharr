package server

import (
	"crypto/rand"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	json "github.com/bytedance/sonic"
	"github.com/gorilla/sessions"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
)

// sessionMaxAge is how long a browser session lasts. The cookie store's
// codecs refuse a cookie value older than this, so a signed-out session id
// needs remembering only this long after the sign-out.
const sessionMaxAge = 7 * 24 * time.Hour

// signedOutFileName holds the ids of the sessions signed out before they
// expired, so a copied cookie stays refused after a restart.
const signedOutFileName = "signed_out_sessions.json"

// signedOutSessions is the set of browser session ids that signed out. The
// cookie store keeps no session on the server, so a cookie value sent again
// after a sign-out would otherwise still be accepted. Each id is kept until
// the cookie it came from can no longer be decoded.
type signedOutSessions struct {
	mu     sync.Mutex
	path   string
	ids    map[string]int64 // session id -> unix time it can be forgotten
	now    func() time.Time
	logger zerolog.Logger
}

// loadSignedOutSessions reads the saved set from path; a missing or
// unreadable file starts an empty one (an unreadable file is logged).
func loadSignedOutSessions(path string, logger zerolog.Logger) *signedOutSessions {
	s := &signedOutSessions{path: path, ids: make(map[string]int64), now: time.Now, logger: logger}
	data, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			logger.Warn().Err(err).Msg("cannot read the signed-out sessions; starting with none")
		}
		return s
	}
	if err := json.Unmarshal(data, &s.ids); err != nil {
		logger.Warn().Str("path", path).Msg("signed-out sessions file is not valid JSON; starting with none")
		s.ids = make(map[string]int64)
	}
	s.mu.Lock()
	s.pruneLocked()
	s.mu.Unlock()
	return s
}

// has reports whether the session id signed out. A nil set has none.
func (s *signedOutSessions) has(id string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	until, ok := s.ids[id]
	return ok && s.now().Unix() < until
}

// add records the session id as signed out and saves the set. The id is
// refused from now on even if the save fails (until a restart).
func (s *signedOutSessions) add(id string) error {
	if s == nil || id == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
	s.ids[id] = s.now().Add(sessionMaxAge).Unix()
	return s.saveLocked()
}

func (s *signedOutSessions) pruneLocked() {
	now := s.now().Unix()
	for id, until := range s.ids {
		if now >= until {
			delete(s.ids, id)
		}
	}
}

func (s *signedOutSessions) saveLocked() error {
	if s.path == "" {
		return nil
	}
	data, err := json.Marshal(s.ids)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".signed-out-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, s.path)
}

// signedOutSet is the server's set of signed-out session ids, read from the
// config folder on first use.
func (s *Server) signedOutSet() *signedOutSessions {
	s.signedOutOnce.Do(func() {
		s.signedOut = loadSignedOutSessions(filepath.Join(config.GetMainPath(), signedOutFileName), s.logger)
	})
	return s.signedOut
}

// startSession marks session signed in as username under the credentials of
// cfg, with a new session id that a sign-out can refuse later.
func startSession(session *sessions.Session, username string, cfg *config.Config) {
	session.Values["authenticated"] = true
	session.Values["username"] = username
	session.Values["auth_version"] = sessionVersion(cfg)
	session.Values["sid"] = rand.Text()
}

// LogoutHandler signs this browser out: its session id is refused from now
// on, also if the same cookie value is sent again, and the cookie expires.
func (s *Server) LogoutHandler(w http.ResponseWriter, r *http.Request) {
	session, _ := s.cookie.Get(r, "auth-session")
	if sid, ok := session.Values["sid"].(string); ok && sid != "" {
		if err := s.signedOutSet().add(sid); err != nil {
			s.logger.Warn().Err(err).Msg("failed to save the signed-out session; it stays signed out until a restart")
		}
	}
	session.Values = map[any]any{"authenticated": false}
	session.Options.MaxAge = -1
	if err := s.saveSession(w, r, session); err != nil {
		http.Error(w, "Error ending the session", http.StatusInternalServerError)
		return
	}
	cfg := config.Get()
	if !cfg.UseAuth || cfg.NeedsAuth() {
		s.redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	s.redirect(w, r, "/login", http.StatusSeeOther)
}

// handleSignOutEverywhere ends every browser session, this one included, by
// saving the credentials unchanged under a new session version. The login,
// the password and the API token stay as they are.
func (s *Server) handleSignOutEverywhere(w http.ResponseWriter, r *http.Request) {
	noLogin := false
	_, err := config.Update(func(next *config.Config) error {
		auth := next.GetAuth()
		if !next.UseAuth || next.NeedsAuth() || auth == nil {
			noLogin = true
			return errors.New("no login is set up")
		}
		return next.SaveAuth(auth)
	})
	if noLogin {
		s.sendJSONError(w, "No login is set up, so there are no sessions to sign out", http.StatusConflict)
		return
	}
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to sign out every session")
		s.sendJSONError(w, "Failed to sign out every session", http.StatusInternalServerError)
		return
	}
	session, _ := s.cookie.Get(r, "auth-session")
	session.Values = map[any]any{"authenticated": false}
	session.Options.MaxAge = -1
	if err := s.saveSession(w, r, session); err != nil {
		s.logger.Warn().Err(err).Msg("failed to expire the session cookie after signing out everywhere")
	}
	utils.JSONResponse(w, map[string]string{
		"message": "Every session is signed out",
	}, http.StatusOK)
}
