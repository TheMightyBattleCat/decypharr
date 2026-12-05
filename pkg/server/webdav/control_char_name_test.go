package webdav

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

type propfindAnswer struct {
	Responses []struct {
		Href string `xml:"href"`
	} `xml:"response"`
}

// A file record stored with a control character in its name (stored before
// names from inside an NZB were cleaned) must not make its folder's PROPFIND
// answer invalid XML: a WebDAV client could then list nothing of the release.
// A name that is not UTF-8 cannot be stored at all; it is stored as the
// parser now cleans it.
func TestPropfindListsAFileWithAControlCharacterInItsName(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	m, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Storage().Close() })
	h := NewHandler(m)
	r := chi.NewRouter()
	h.mountRoutes(r)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	files := []string{"esc\x1bx.mkv", "ff\x0cx.mkv", "nul\x00x.mkv", "del\x7fx.mkv", parser.SafeFileName("bad\xff\xfeutf8.mkv", "")}
	for i, file := range files {
		name := fmt.Sprintf("CtlEntry%d", i)
		if err := m.Storage().AddOrUpdate(&storage.Entry{
			InfoHash: "ctl" + name, Name: name, Protocol: config.ProtocolNZB, IsComplete: true,
			Files: map[string]*storage.File{file: {Name: file, Size: 5, InfoHash: "ctl" + name}},
		}); err != nil {
			t.Fatalf("store %q: %v", file, err)
		}
		req, err := http.NewRequest("PROPFIND", srv.URL+"/__all__/"+name, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Depth", "1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusMultiStatus {
			t.Errorf("file %q: PROPFIND answered %d, want 207", file, resp.StatusCode)
			continue
		}
		var ans propfindAnswer
		if err := xml.Unmarshal(body, &ans); err != nil {
			t.Errorf("file %q: PROPFIND answer is not valid XML: %v", file, err)
			continue
		}
		if len(ans.Responses) != 2 {
			t.Errorf("file %q: PROPFIND listed %d responses, want the folder and its file", file, len(ans.Responses))
		}
	}
}

func TestXMLEscapeDropsRunesXMLForbids(t *testing.T) {
	for _, in := range []string{"a\x00b", "a\x1bb", "a\x0cb", "a\xffb", "a￾b￿", `<a&"'>`} {
		doc := "<x>" + xmlEscape(in) + "</x>"
		var v struct {
			Text string `xml:",chardata"`
		}
		if err := xml.Unmarshal([]byte(doc), &v); err != nil {
			t.Errorf("xmlEscape(%q) = %q: not valid XML: %v", in, xmlEscape(in), err)
		}
	}
	if got := xmlEscape("tab\there\nCR\r"); !strings.Contains(got, "\t") || !strings.Contains(got, "\n") || !strings.Contains(got, "\r") {
		t.Errorf("xmlEscape dropped tab, LF or CR: %q", got)
	}
}
