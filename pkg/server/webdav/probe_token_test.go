package webdav

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A probe token reads the one file it was minted for, and only until the
// probe revokes it: not another file of the same entry, not the same name
// under another entry.
func TestProbeTokenOpensOnlyItsFileUntilRevoked(t *testing.T) {
	srv, m := newInternalServer(t)
	config.Get().UseAuth = false

	tok, revoke := m.MintProbeToken(splitNZBID, splitFile, 60e9)
	set := bearer(tok)
	fileA := srv.URL + "/__internal__/" + splitNZBID + "/" + splitFile
	if resp, _ := doReq(t, http.MethodHead, fileA, set); resp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD of its own file: status %d, want 200", resp.StatusCode)
	}
	// GET gets past the token check; the test store has no usenet client,
	// so the stream itself then fails (500), which is not what this pins.
	if resp, _ := doReq(t, http.MethodGet, fileA, set); resp.StatusCode == http.StatusUnauthorized {
		t.Fatalf("GET of its own file: status 401, want the token accepted")
	}
	for _, other := range []string{
		"/__internal__/" + splitNZBID + "/Show.S02E01.mkv",
		"/__internal__/season-1-id/" + splitFile,
	} {
		if resp, _ := doReq(t, http.MethodHead, srv.URL+other, set); resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("HEAD %s with another file's token: status %d, want 401", other, resp.StatusCode)
		}
	}
	revoke()
	if resp, _ := doReq(t, http.MethodHead, fileA, set); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("HEAD after revoke: status %d, want 401", resp.StatusCode)
	}
}

// A token whose probe timeout has passed opens nothing, even unrevoked.
func TestProbeTokenRefusedOnceExpired(t *testing.T) {
	srv, m := newInternalServer(t)
	tok, revoke := m.MintProbeToken(splitNZBID, splitFile, 1)
	defer revoke()
	if resp, _ := doReq(t, http.MethodHead, srv.URL+"/__internal__/"+splitNZBID+"/"+splitFile, bearer(tok)); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("HEAD with an expired token: status %d, want 401", resp.StatusCode)
	}
}

// The process-wide internal token no longer opens the internal path: only
// the probe tokens do, so a token copied from ffprobe's command line reads
// one file for the life of one probe.
func TestInternalPathRefusesProcessWideToken(t *testing.T) {
	srv, m := newInternalServer(t)
	config.Get().UseAuth = false
	if resp, _ := doReq(t, http.MethodHead, srv.URL+"/__internal__/"+splitNZBID+"/"+splitFile, bearer(m.InternalToken())); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("HEAD with the process-wide token: status %d, want 401", resp.StatusCode)
	}
}

// The token binds the file's real name; the URL carries it escaped, as
// ffprobe's target does.
func TestProbeTokenMatchesEscapedName(t *testing.T) {
	srv, m := newInternalServer(t)
	const hash, name = "space-nzb", "Show S01E02 [x].mkv"
	if err := m.Storage().AddOrUpdate(&storage.Entry{
		InfoHash: hash, Name: "Show.Spaced", Protocol: config.ProtocolNZB, IsComplete: true,
		Files: map[string]*storage.File{name: {Name: name, Size: 99, InfoHash: hash}},
	}); err != nil {
		t.Fatal(err)
	}
	target := srv.URL + "/__internal__/" + url.PathEscape(hash) + "/" + url.PathEscape(name)
	if resp, _ := doReq(t, http.MethodHead, target, probeBearer(t, m, hash, name)); resp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD of a spaced name with its token: status %d, want 200", resp.StatusCode)
	}
}
