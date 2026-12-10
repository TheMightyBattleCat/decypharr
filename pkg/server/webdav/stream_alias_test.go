package webdav

import (
	"net/http"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// /webdav/stream/{group}/{torrent}/{file} is a second path to a release's
// file, served by the same handler as /webdav/{group}/{torrent}/{file} and
// behind the same auth middleware.

func aliasURLs(base, file string) (plain, alias string) {
	return base + "/__all__/" + splitParent + "/" + file, base + "/stream/__all__/" + splitParent + "/" + file
}

// The alias answers a file exactly as its plain path does: HEAD with the
// file's size and headers, and GET with the same status.
func TestStreamAliasServesTheFileLikeItsPlainPath(t *testing.T) {
	srv, _ := newWriteAuthServer(t)
	plain, alias := aliasURLs(srv.URL, splitFile)

	p, _ := doReq(t, http.MethodHead, plain, nil)
	a, _ := doReq(t, http.MethodHead, alias, nil)
	if a.StatusCode != http.StatusOK || a.ContentLength != splitFileLen {
		t.Fatalf("HEAD of the alias: status %d, length %d; want 200, %d", a.StatusCode, a.ContentLength, splitFileLen)
	}
	for _, h := range []string{"Content-Type", "Content-Length", "Last-Modified", "Accept-Ranges"} {
		if p.Header.Get(h) != a.Header.Get(h) {
			t.Errorf("HEAD %s: alias %q, plain path %q", h, a.Header.Get(h), p.Header.Get(h))
		}
	}

	// No Usenet client in the test, so the read itself fails; it must fail
	// the same way on both paths.
	rng := func(r *http.Request) { r.Header.Set("Range", "bytes=0-9") }
	p, _ = doReq(t, http.MethodGet, plain, rng)
	a, _ = doReq(t, http.MethodGet, alias, rng)
	if a.StatusCode != p.StatusCode || a.StatusCode == http.StatusNotFound {
		t.Fatalf("GET of the alias: status %d; plain path %d (want the same, and not 404)", a.StatusCode, p.StatusCode)
	}
}

// A file or release that does not exist is 404 on the alias too.
func TestStreamAliasUnknownFileIsNotFound(t *testing.T) {
	srv, _ := newWriteAuthServer(t)
	_, missingFile := aliasURLs(srv.URL, "missing.mkv")
	for _, u := range []string{missingFile, srv.URL + "/stream/__all__/No.Such.Release/" + splitFile} {
		for _, method := range []string{http.MethodHead, http.MethodGet} {
			if resp, _ := doReq(t, method, u, nil); resp.StatusCode != http.StatusNotFound {
				t.Fatalf("%s %s: status %d, want 404", method, u[len(srv.URL):], resp.StatusCode)
			}
		}
	}
}

// With WebDAV auth on, the alias needs the credentials as the plain path
// does; with the UI login on, a DELETE through it needs them and, refused,
// changes nothing.
func TestStreamAliasIsBehindAuth(t *testing.T) {
	srv, m := newWriteAuthServer(t)
	setLogin(t)
	_, first := aliasURLs(srv.URL, splitFile)
	_, second := aliasURLs(srv.URL, "Show.S02E01.mkv")
	creds := func(r *http.Request) { r.SetBasicAuth("user", "pw") }

	if resp, _ := doReq(t, http.MethodDelete, second, nil); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("DELETE through the alias with no credentials: status %d, want 401", resp.StatusCode)
	}
	if fileGone(m, splitNZBID, "Show.S02E01.mkv") || fileGone(m, splitNZBID, splitFile) || fileGone(m, "season-1-id", splitFile) {
		t.Fatal("a refused DELETE through the alias removed a file")
	}

	config.Get().EnableWebdavAuth = true
	for _, method := range []string{http.MethodHead, http.MethodGet} {
		if resp, _ := doReq(t, method, first, nil); resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s of the alias with WebDAV auth on and no credentials: status %d, want 401", method, resp.StatusCode)
		}
	}
	if resp, _ := doReq(t, http.MethodHead, first, creds); resp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD of the alias with the credentials: status %d, want 200", resp.StatusCode)
	}
}
