package manager

import (
	"strings"
	"testing"
	"time"
)

func TestProbeTokenRegistryBindsFileAndExpires(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	reg := &probeTokenRegistry{nowFn: func() time.Time { return now }}

	tok, revoke := reg.mint("hash", "a.mkv", 30*time.Second)
	defer revoke()
	if len(tok) != 64 {
		t.Fatalf("token %q: want 64 hex chars", tok)
	}
	if !reg.allows(tok, "hash", "a.mkv") {
		t.Fatal("fresh token refused for its own file")
	}
	for _, c := range [][2]string{{"hash", "b.mkv"}, {"other", "a.mkv"}} {
		if reg.allows(tok, c[0], c[1]) {
			t.Fatalf("token for hash/a.mkv accepted for %s/%s", c[0], c[1])
		}
	}
	if reg.allows("", "hash", "a.mkv") {
		t.Fatal("empty token accepted")
	}
	tok2, revoke2 := reg.mint("hash", "a.mkv", 30*time.Second)
	if tok2 == tok {
		t.Fatal("two probes got the same token")
	}
	revoke2()
	if reg.allows(tok2, "hash", "a.mkv") {
		t.Fatal("revoked token still accepted")
	}
	if !reg.allows(tok, "hash", "a.mkv") {
		t.Fatal("revoking one probe's token revoked another's")
	}

	now = now.Add(30 * time.Second)
	if reg.allows(tok, "hash", "a.mkv") {
		t.Fatal("token accepted at its expiry")
	}
	// The next mint drops expired grants.
	_, r3 := reg.mint("hash", "c.mkv", time.Second)
	defer r3()
	if _, ok := reg.tokens[tok]; ok {
		t.Fatal("expired grant kept after the next mint")
	}
}

// probeArgs sends a token minted for this file and the probe's timeout, never
// the process-wide internal token, and the revoke it returns ends that token.
func TestProbeArgsSendsAPerProbeToken(t *testing.T) {
	m := &Manager{internalToken: "process-wide-token"}
	var gotTTL time.Duration
	f := &ffprobeChecker{baseURL: "http://127.0.0.1:1/webdav/", mintToken: func(h, n string, ttl time.Duration) (string, func()) {
		gotTTL = ttl
		return m.MintProbeToken(h, n, ttl)
	}}

	args, revoke := f.probeArgs("hash", "a b.mkv", 42*time.Second, []string{"-v", "error"})
	joined := strings.Join(args, " ")
	if strings.Contains(joined, m.InternalToken()) {
		t.Fatalf("probe args carry the process-wide token: %q", joined)
	}
	if gotTTL != 42*time.Second {
		t.Fatalf("token ttl %v, want the probe's timeout 42s", gotTTL)
	}
	var tok string
	for i, a := range args {
		if a == "-headers" && i+1 < len(args) {
			tok = strings.TrimSuffix(strings.TrimPrefix(args[i+1], "Authorization: Bearer "), "\r\n")
		}
	}
	if !m.ProbeTokenAllows(tok, "hash", "a b.mkv") {
		t.Fatalf("token in the args (%q) does not open the probed file", tok)
	}
	if last := args[len(args)-1]; last != f.probeTarget("hash", "a b.mkv") {
		t.Fatalf("last arg %q, want the probe target", last)
	}
	revoke()
	if m.ProbeTokenAllows(tok, "hash", "a b.mkv") {
		t.Fatal("token still open after the probe's revoke")
	}

	// No minter (tests that build a bare checker): no -headers flag.
	bare, _ := (&ffprobeChecker{baseURL: "http://x/"}).probeArgs("h", "f", time.Second, nil)
	if len(bare) != 1 {
		t.Fatalf("bare checker args %q, want only the target", bare)
	}
}
