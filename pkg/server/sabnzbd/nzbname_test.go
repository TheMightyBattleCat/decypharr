package sabnzbd

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

const nzbnameTestNZB = `<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
 <file poster="p" date="1" subject="&quot;episode.mkv&quot; yEnc (1/1)">
  <groups><group>alt.binaries.test</group></groups>
  <segments><segment bytes="100" number="1">seg1@test</segment></segments>
 </file>
</nzb>`

// SABnzbd names a job after the add call's "nzbname" (the Arrs send the
// release title there), not after the NZB's filename: an addurl job was
// named by the indexer's Content-Disposition. A "{{password}}" in it is
// the archive password and stays out of the name, and a hostile nzbname
// gets the name rule every release name gets.
func TestAddNamesTheJobAfterNZBName(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = false
	cfg.DownloadFolder = t.TempDir()
	cfg.Usenet = config.Usenet{
		Providers:                []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1}},
		MaxConnections:           1,
		ProcessingMaxConnections: 1,
		DiskBufferPath:           t.TempDir(),
	}
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	router := New(mgr).Routes()

	indexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Disposition", `attachment; filename="indexer.header.name.nzb"`)
		_, _ = w.Write([]byte(nzbnameTestNZB))
	}))
	t.Cleanup(indexer.Close)

	send := func(req *http.Request, jobs int) []string {
		t.Helper()
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var resp AddNZBResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || rec.Code != http.StatusOK || len(resp.NzoIds) != jobs {
			t.Fatalf("add: status %d body %s", rec.Code, rec.Body.String())
		}
		return resp.NzoIds
	}
	addURLs := func(nzbname string, urls ...string) []string {
		values := url.Values{"mode": {"addurl"}, "name": {strings.Join(urls, "\n")}, "cat": {"sonarr"}}
		if nzbname != "" {
			values.Set("nzbname", nzbname)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/", strings.NewReader(values.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return send(req, len(urls))
	}
	addURL := func(nzbname, u string) string { return addURLs(nzbname, u)[0] }
	addFile := func(nzbname, filename string) string {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		_ = form.WriteField("mode", "addfile")
		_ = form.WriteField("cat", "sonarr")
		_ = form.WriteField("nzbname", nzbname)
		part, _ := form.CreateFormFile("name", filename)
		_, _ = part.Write([]byte(nzbnameTestNZB))
		_ = form.Close()
		req := httptest.NewRequest(http.MethodPost, "/api/", &body)
		req.Header.Set("Content-Type", form.FormDataContentType())
		return send(req, 1)[0]
	}
	// The release name: the queued row's name, and the name the NZB parse
	// will give it.
	check := func(label, id, want string) {
		t.Helper()
		e, err := mgr.Queue().GetTorrent(id)
		if err != nil {
			t.Fatalf("%s: queued entry: %v", label, err)
		}
		if got := strings.TrimSuffix(e.Name, ".nzb"); got != want {
			t.Errorf("%s: queued name %q, want %q", label, e.Name, want)
		}
		if dir := filepath.Dir(filepath.Clean(e.DownloadPath())); dir != filepath.Clean(e.SavePath) {
			t.Errorf("%s: release folder %q is not directly inside %q", label, e.DownloadPath(), e.SavePath)
		}
		// Until the parse renames it the row keeps the NZB filename, and the
		// parse cuts filepath.Ext off: ".nzb" must be all it cuts.
		if ext := filepath.Ext(e.Name); ext != ".nzb" && e.Name != want {
			t.Errorf("%s: queued name %q: the parse would name it %q, want %q", label, e.Name, strings.TrimSuffix(e.Name, ext), want)
		}
	}

	check("addurl nzbname", addURL("Show.S01E01", indexer.URL+"/get/1"), "Show.S01E01")
	check("addfile nzbname", addFile("Show.S01E02", "uploaded.file.name.nzb"), "Show.S01E02")
	check("addurl nzbname ending .nzb", addURL("Show.S01E03.nzb", indexer.URL+"/get/3"), "Show.S01E03")

	id := addURL("Show.S01E04{{s3cret}}", indexer.URL+"/get/4")
	check("addurl nzbname with password", id, "Show.S01E04")
	e, _ := mgr.Queue().GetTorrent(id)
	if strings.Contains(e.Name, "s3cret") {
		t.Errorf("password in the job name %q", e.Name)
	}
	if staged, err := os.ReadFile(e.Magnet); err != nil {
		t.Errorf("read staged NZB: %v", err)
	} else if !strings.Contains(string(staged), "s3cret") {
		t.Errorf("password not stored in the staged NZB")
	}

	// A password in the file's own name still applies when nzbname
	// names the job.
	id = addFile("Show.S01E05", "uploaded{{filepw}}.nzb")
	check("addfile nzbname, password in the filename", id, "Show.S01E05")
	e, _ = mgr.Queue().GetTorrent(id)
	if strings.Contains(e.Name, "filepw") {
		t.Errorf("password in the job name %q", e.Name)
	}
	if staged, err := os.ReadFile(e.Magnet); err != nil {
		t.Errorf("read staged NZB: %v", err)
	} else if !strings.Contains(string(staged), "filepw") {
		t.Errorf("filename password not stored in the staged NZB")
	}

	check("addurl hostile nzbname", addURL("../../escaped", indexer.URL+"/get/5"), "-..-escaped")
	check("addurl dot nzbname falls back", addURL("..", indexer.URL+"/get/6"), "indexer.header.name")
	check("addurl without nzbname", addURL("", indexer.URL+"/get/7"), "indexer.header.name")

	// One nzbname for several URLs would give every job one folder, so
	// each keeps the indexer's name.
	for _, id := range addURLs("Show.S01E09", indexer.URL+"/get/8", indexer.URL+"/get/9") {
		check("addurl of two URLs", id, "indexer.header.name")
	}
}
