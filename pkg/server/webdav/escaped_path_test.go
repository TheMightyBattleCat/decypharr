package webdav

// Names that hold a valid percent escape ("%41", "%2F", "%25") reach the
// entry or file they name through every WebDAV route: chi matches on the
// escaped path and each handler decodes its parameters exactly once.

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

var hostileNames = []string{
	"100% Real", "A#B", "Q?x=1", "sp ace", "ünï-cödé", `quote"s`, "amp&er", "lt<gt>", "pct%2Fslash",
	"plus+sign", "semi;colon", `back\slash`, "dots..", "trailing.", "x%zz", "percent-%41", "tab\tx", "cr\rx",
	"[brackets]", "{braces}", "~tilde", "apos'trophe", "emoji-🎬",
}

type multiStatusHrefs struct {
	Responses []struct {
		Href string `xml:"href"`
	} `xml:"response"`
}

// hostileServer serves the real WebDAV routes with one entry (and one file,
// the name plus ".mkv") per hostile name, and WebDAV writes open.
func hostileServer(t *testing.T) (*httptest.Server, *manager.Manager, map[string]*storage.Entry) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	m, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Storage().Close() })
	entries := map[string]*storage.Entry{}
	for i, n := range hostileNames {
		hash := fmt.Sprintf("hostile%02d", i)
		file := n + ".mkv"
		e := &storage.Entry{
			InfoHash: hash, Name: n, Protocol: config.ProtocolNZB, IsComplete: true,
			Files: map[string]*storage.File{file: {Name: file, Size: int64(1000 + i), InfoHash: hash}},
		}
		if err := m.AddOrUpdate(e, nil); err != nil {
			t.Fatalf("add %q: %v", n, err)
		}
		entries[n] = e
	}
	config.Get().UseAuth = false
	r := chi.NewRouter()
	NewHandler(m).mountRoutes(r)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return srv, m, entries
}

// do sends rawURL exactly as written (no re-escaping by the client).
func do(t *testing.T, method, rawURL string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(method, rawURL, nil)
	if err != nil {
		t.Fatalf("%s %q: %v", method, rawURL, err)
	}
	if method == PROPFIND {
		req.Header.Set("Depth", "1")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %q: %v", method, rawURL, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(b)
}

func listHrefs(t *testing.T, srv *httptest.Server, p string) []string {
	t.Helper()
	code, _, body := do(t, PROPFIND, srv.URL+p)
	if code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND %s: %d", p, code)
	}
	var ms multiStatusHrefs
	if err := xml.Unmarshal([]byte(body), &ms); err != nil {
		t.Fatalf("PROPFIND %s: answer is not XML: %v", p, err)
	}
	var out []string
	for _, r := range ms.Responses {
		out = append(out, r.Href)
	}
	return out
}

// Every entry under __all__ is listed by an href that, requested as given,
// lists that entry's file, and the file's href answers HEAD with its size.
func TestWebDAVHostileNamesRoundTrip(t *testing.T) {
	srv, _, entries := hostileServer(t)
	reached := map[string]bool{}
	for _, href := range listHrefs(t, srv, "/__all__") {
		folderHref := strings.TrimSuffix(href, "/")
		if !strings.HasPrefix(folderHref, "/__all__/") {
			continue
		}
		seg := strings.TrimPrefix(folderHref, "/__all__/")
		name, err := url.PathUnescape(seg)
		if err != nil {
			t.Errorf("href %q does not unescape: %v", href, err)
			continue
		}
		e, ok := entries[name]
		if !ok {
			t.Errorf("href %q names %q, which is no entry", href, name)
			continue
		}
		reached[name] = true
		var fileHref string
		for _, fh := range listHrefs(t, srv, folderHref) {
			if strings.HasPrefix(fh, folderHref+"/") {
				fileHref = fh
			}
		}
		if fileHref == "" {
			t.Errorf("entry %q: its folder lists no file", name)
			continue
		}
		var f *storage.File
		for _, v := range e.Files {
			f = v
		}
		code, hdr, _ := do(t, http.MethodHead, srv.URL+fileHref)
		if code != http.StatusOK || hdr.Get("Content-Length") != fmt.Sprint(f.Size) {
			t.Errorf("entry %q: HEAD %q → %d, length %q, want 200 and %d", name, fileHref, code, hdr.Get("Content-Length"), f.Size)
		}
		// The same file through the /stream/ alias of the WebDAV routes.
		code, hdr, _ = do(t, http.MethodHead, srv.URL+"/stream"+fileHref)
		if code != http.StatusOK || hdr.Get("Content-Length") != fmt.Sprint(f.Size) {
			t.Errorf("entry %q: HEAD /stream%s → %d, length %q, want 200 and %d", name, fileHref, code, hdr.Get("Content-Length"), f.Size)
		}
	}
	for n := range entries {
		if !reached[n] {
			t.Errorf("entry %q is not listed under __all__ by an href that leads back to it", n)
		}
	}
}

// The ffprobe reads of the import gate and the sweep go through
// /__internal__/<infohash>/<url.PathEscape(file)> with a token bound to the
// real name: a name holding a valid escape opens there too.
func TestInternalPathPercentName(t *testing.T) {
	srv, m := newInternalServer(t)
	for _, name := range []string{"Movie %41.mkv", "Movie%2F1.mkv", "Movie 100% Real.mkv", "Movie%25.mkv"} {
		hash := "pct-" + fmt.Sprint(len(name))
		if err := m.Storage().AddOrUpdate(&storage.Entry{
			InfoHash: hash, Name: "Pct.Entry." + hash, Protocol: config.ProtocolNZB, IsComplete: true,
			Files: map[string]*storage.File{name: {Name: name, Size: 77, InfoHash: hash}},
		}); err != nil {
			t.Fatal(err)
		}
		target := srv.URL + "/" + manager.EntryInternalFolder + "/" + url.PathEscape(hash) + "/" + url.PathEscape(name)
		resp, _ := doReq(t, http.MethodHead, target, probeBearer(t, m, hash, name))
		if resp.StatusCode != http.StatusOK {
			t.Errorf("HEAD %q (file %q) with its token: %d, want 200", target[len(srv.URL):], name, resp.StatusCode)
		}
	}
}

func addNamed(t *testing.T, m *manager.Manager, hash, name string) {
	t.Helper()
	if err := m.AddOrUpdate(&storage.Entry{
		InfoHash: hash, Name: name, Protocol: config.ProtocolNZB, IsComplete: true,
		Files: map[string]*storage.File{name + ".mkv": {Name: name + ".mkv", Size: 10, InfoHash: hash}},
	}, nil); err != nil {
		t.Fatal(err)
	}
}

func fileGone(m *manager.Manager, hash, file string) bool {
	e, err := m.Storage().Get(hash)
	if err != nil || e == nil {
		return true
	}
	f, ok := e.Files[file]
	return !ok || f.Deleted
}

// DELETE of the file the listing names "Z%41.mkv" removes that file, not
// "ZA.mkv" of the entry named "ZA".
func TestWebDAVDeleteRemovesTheNamedFile(t *testing.T) {
	srv, m, _ := hostileServer(t)
	addNamed(t, m, "del-pct", "Z%41")
	addNamed(t, m, "del-plain", "ZA")
	fileURL := srv.URL + "/__all__/" + url.PathEscape("Z%41") + "/" + url.PathEscape("Z%41.mkv")
	code, _, _ := do(t, http.MethodDelete, fileURL)
	if fileGone(m, "del-plain", "ZA.mkv") {
		t.Fatalf("DELETE %s (%d) removed ZA.mkv of the entry named ZA", fileURL[len(srv.URL):], code)
	}
	if code >= 300 || !fileGone(m, "del-pct", "Z%41.mkv") {
		t.Errorf("DELETE %s → %d; Z%%41.mkv gone=%v, want 2xx and gone", fileURL[len(srv.URL):], code, fileGone(m, "del-pct", "Z%41.mkv"))
	}
}

// Under the /webdav mount, as served: a name escaped the way Go escapes
// (raw path dropped by net/http) and one escaped more than Go does ("&" as
// "%26": net/http keeps the raw path, which chi already routes on) are both
// decoded exactly once.
func TestWebDAVMountedNamesDecodedOnce(t *testing.T) {
	_, m, _ := hostileServer(t)
	sub := chi.NewRouter()
	NewHandler(m).mountRoutes(sub)
	root := chi.NewRouter()
	root.Mount("/webdav", sub)
	srv := httptest.NewServer(root)
	t.Cleanup(srv.Close)

	addNamed(t, m, "mnt-pct", "Z%41")
	addNamed(t, m, "mnt-plain", "ZA")
	addNamed(t, m, "over-pct", "Z%41&x")
	addNamed(t, m, "over-plain", "ZA&x")
	for _, c := range []struct{ path, hash, file, other, otherFile string }{
		{"/webdav/__all__/Z%2541/Z%2541.mkv", "mnt-pct", "Z%41.mkv", "mnt-plain", "ZA.mkv"},
		{"/webdav/__all__/Z%2541%26x/Z%2541%26x.mkv", "over-pct", "Z%41&x.mkv", "over-plain", "ZA&x.mkv"},
	} {
		if code, hdr, _ := do(t, http.MethodHead, srv.URL+c.path); code != http.StatusOK || hdr.Get("Content-Length") != "10" {
			t.Errorf("HEAD %s → %d, length %q, want 200 and 10", c.path, code, hdr.Get("Content-Length"))
		}
		code, _, _ := do(t, http.MethodDelete, srv.URL+c.path)
		if code >= 300 || !fileGone(m, c.hash, c.file) || fileGone(m, c.other, c.otherFile) {
			t.Errorf("DELETE %s → %d; %s gone=%v, %s gone=%v; want only the first gone", c.path, code,
				c.file, fileGone(m, c.hash, c.file), c.otherFile, fileGone(m, c.other, c.otherFile))
		}
	}
}
