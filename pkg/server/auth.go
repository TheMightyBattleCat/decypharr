package server

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"

	"github.com/sirrobot01/decypharr/internal/config"
)

func (s *Server) skipAuthHandler(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	// Only allow skipping auth during initial setup (before setup is complete)
	if err := cfg.SetupComplete(); err == nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if refuseWhileRestoreWaits(w) {
		return
	}
	_, err := config.Update(func(next *config.Config) error {
		if err := next.SetupComplete(); err == nil {
			return fmt.Errorf("setup is already complete")
		}
		next.UseAuth = false
		return nil
	})
	if err != nil {
		s.logger.Error().Err(err).Msg("failed to save config")
		http.Error(w, "failed to save config", http.StatusInternalServerError)
		return
	}
	s.redirect(w, r, "/", http.StatusSeeOther)
}

// isValidAPIToken checks if the request contains a valid API token
func (s *Server) isValidAPIToken(r *http.Request) bool {
	// Check Authorization header for Bearer token
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		return false
	}

	// Support both "Bearer <token>" and "Token <token>" formats
	var token string
	if after, ok := strings.CutPrefix(authHeader, "Bearer "); ok {
		token = after
	} else if after, ok := strings.CutPrefix(authHeader, "Token "); ok {
		token = after
	} else {
		return false
	}

	if token == "" {
		return false
	}

	return config.VerifyToken(token)
}

// generateAPIToken creates a new random API token
func (s *Server) generateAPIToken() (string, error) {
	bytes := make([]byte, 32) // 256-bit token
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

// refreshAPIToken generates a new API token and saves it. It also returns
// the config it saved, whose session version the new token changed.
func (s *Server) refreshAPIToken() (string, *config.Config, error) {
	token, err := s.generateAPIToken()
	if err != nil {
		return "", nil, err
	}
	updated, err := config.Update(func(next *config.Config) error {
		auth := next.GetAuth()
		if auth == nil {
			return fmt.Errorf("authentication not configured")
		}
		auth.APIToken = token
		return next.SaveAuth(auth)
	})
	if err != nil {
		return "", nil, err
	}
	return token, updated, nil
}
