package qbit

import (
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A multi-season torrent is split into one row per season, each with a
// generated hash the Arr never added. The torrent list shows the pack's
// row only (T-8).
func TestTorrentsInfoLeavesOutSplitSeasons(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = false
	cfg.DownloadFolder = t.TempDir()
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

	const packHash = "0123456789abcdef0123456789abcdef01234567"
	file := func(name string) *storage.File { return &storage.File{Name: name, InfoHash: packHash} }
	pack := &storage.Entry{
		InfoHash: packHash, Name: "Show.S01-S02", Category: "sonarr", Protocol: config.ProtocolTorrent,
		State: storage.EntryStatePausedUP, SavePath: filepath.Join(cfg.DownloadFolder, "sonarr"),
		Files: map[string]*storage.File{"e1.mkv": file("e1.mkv"), "e2.mkv": file("e2.mkv")},
	}
	rows := []*storage.Entry{pack}
	for n, name := range []string{"e1.mkv", "e2.mkv"} {
		rows = append(rows, &storage.Entry{
			InfoHash: fmt.Sprintf("%x", md5.Sum(fmt.Appendf(nil, "%s-%d", packHash, n+1))),
			Name:     fmt.Sprintf("Show.S%02d", n+1), Category: "sonarr", Protocol: config.ProtocolTorrent,
			State: storage.EntryStatePausedUP, SavePath: pack.DownloadPath(), Files: map[string]*storage.File{name: file(name)},
		})
	}
	for _, e := range rows {
		if err := mgr.Queue().Add(e); err != nil {
			t.Fatal(err)
		}
	}

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/torrents/info?category=sonarr", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("torrents/info: %d %s", rec.Code, rec.Body.String())
	}
	var list []Torrent
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Hash != packHash {
		hashes := make([]string, 0, len(list))
		for _, tr := range list {
			hashes = append(hashes, tr.Hash)
		}
		t.Errorf("torrents/info lists %v, want the pack only", hashes)
	}
}
