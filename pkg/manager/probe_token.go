package manager

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"sync"
	"time"
)

// probeTokenRegistry holds the bearer tokens our own ffprobe checks present
// on the internal WebDAV path. Each probe gets its own token, good for one
// file and only while that probe runs: ffprobe's argument list (and so the
// token) is readable by any local user, so a copied token must open nothing
// else and expire with the probe. The zero value is ready to use.
type probeTokenRegistry struct {
	mu     sync.Mutex
	tokens map[string]probeTokenGrant
	nowFn  func() time.Time // nil means time.Now; tests set it
}

type probeTokenGrant struct {
	infoHash string
	file     string
	expires  time.Time
}

func (p *probeTokenRegistry) now() time.Time {
	if p.nowFn != nil {
		return p.nowFn()
	}
	return time.Now()
}

// mint registers a fresh token for one file, valid for ttl or until revoke
// is called, whichever comes first. It returns "" (and a no-op revoke) only
// if crypto/rand fails; the probe then carries no token and is refused,
// which ends it inconclusive, never broken.
func (p *probeTokenRegistry) mint(infoHash, file string, ttl time.Duration) (string, func()) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", func() {}
	}
	tok := hex.EncodeToString(b)
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if p.tokens == nil {
		p.tokens = make(map[string]probeTokenGrant)
	}
	for k, g := range p.tokens {
		if !now.Before(g.expires) {
			delete(p.tokens, k)
		}
	}
	p.tokens[tok] = probeTokenGrant{infoHash: infoHash, file: file, expires: now.Add(ttl)}
	return tok, func() {
		p.mu.Lock()
		delete(p.tokens, tok)
		p.mu.Unlock()
	}
}

// allows reports whether tok is a live token minted for exactly this file.
func (p *probeTokenRegistry) allows(tok, infoHash, file string) bool {
	if tok == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	g, ok := p.tokens[tok]
	if !ok || !p.now().Before(g.expires) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(g.infoHash), []byte(infoHash)) == 1 &&
		subtle.ConstantTimeCompare([]byte(g.file), []byte(file)) == 1
}

// MintProbeToken returns a bearer token that opens
// webdav/__internal__/<infoHash>/<file> for ttl, and a revoke func the
// caller defers so the token dies with the probe.
func (m *Manager) MintProbeToken(infoHash, file string, ttl time.Duration) (string, func()) {
	return m.probeTokens.mint(infoHash, file, ttl)
}

// ProbeTokenAllows reports whether tok is a live probe token for this file.
func (m *Manager) ProbeTokenAllows(tok, infoHash, file string) bool {
	return m.probeTokens.allows(tok, infoHash, file)
}
