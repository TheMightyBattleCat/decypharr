package server

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"github.com/sirrobot01/decypharr/internal/config"
)

// errNoLogin: there is no stored login to put a new API token in.
var errNoLogin = errors.New("no login is set up")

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
			return errNoLogin
		}
		auth.APIToken = token
		return next.SaveAuth(auth)
	})
	if err != nil {
		return "", nil, err
	}
	return token, updated, nil
}
