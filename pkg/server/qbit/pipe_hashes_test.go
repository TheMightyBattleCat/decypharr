package qbit

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// qBittorrent clients name several torrents in one hashes value, joined by
// '|', and "all" for every torrent. "all" stays inside the request's
// category, and a hashes value that names nothing changes nothing.
func TestHashesListAndAll(t *testing.T) {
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

	const (
		first  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		second = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		third  = "cccccccccccccccccccccccccccccccccccccccc"
		fourth = "dddddddddddddddddddddddddddddddddddddddd"
		movie  = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
		nzb    = "nzb-ffffffffffffffffffff"
	)
	all := []string{first, second, third, fourth, movie, nzb}
	for _, hash := range all {
		protocol, category := config.ProtocolTorrent, "sonarr"
		if hash == movie {
			category = "radarr"
		}
		if hash == nzb {
			protocol = config.ProtocolNZB
		}
		if err := mgr.Queue().Add(&storage.Entry{InfoHash: hash, Name: "Release " + hash[:8], Protocol: protocol,
			Category: category, State: storage.EntryStateDownloading, AddedOn: time.Now(),
			Providers: map[string]*storage.ProviderEntry{}, Files: map[string]*storage.File{}}); err != nil {
			t.Fatal(err)
		}
	}

	post := func(path string, values url.Values) int {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(values.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec.Code
	}
	left := slices.Clone(all)
	check := func(step string, gone ...string) {
		t.Helper()
		left = slices.DeleteFunc(left, func(h string) bool { return slices.Contains(gone, h) })
		for _, hash := range all {
			entry, err := mgr.Queue().GetTorrent(hash)
			if want := slices.Contains(left, hash); (err == nil) != want {
				t.Errorf("%s: %s queued = %v, want %v", step, hash[:8], err == nil, want)
			}
			if err == nil && len(entry.Tags) != 0 {
				t.Errorf("%s: %s has tags %v, want none", step, hash[:8], entry.Tags)
			}
		}
	}

	// Tag writes first, while every row is there to be hit by mistake.
	for _, hashes := range []string{"", "|", "all"} {
		post("/torrents/addTags", url.Values{"hashes": {hashes}, "tags": {"stray"}})
		check("addTags hashes=" + hashes)
	}

	if code := post("/torrents/delete", url.Values{"hashes": {"all"}}); code != http.StatusOK {
		t.Errorf("delete all without a category: status %d, want 200", code)
	}
	check("delete all without a category")

	if code := post("/torrents/delete", url.Values{"hashes": {first + "| " + second + "|"}}); code != http.StatusOK {
		t.Errorf("delete h1|h2: status %d, want 200", code)
	}
	check("delete h1|h2", first, second)

	if code := post("/torrents/delete?hashes="+third, url.Values{"hashes": {fourth}}); code != http.StatusOK {
		t.Errorf("delete repeated fields: status %d, want 200", code)
	}
	check("delete repeated fields", third, fourth)

	for _, hash := range []string{first, second} {
		if err := mgr.Queue().Add(&storage.Entry{InfoHash: hash, Name: "Release " + hash[:8],
			Protocol: config.ProtocolTorrent, Category: "sonarr", State: storage.EntryStateDownloading,
			AddedOn: time.Now(), Providers: map[string]*storage.ProviderEntry{}, Files: map[string]*storage.File{}}); err != nil {
			t.Fatal(err)
		}
		left = append(left, hash)
	}
	if code := post("/torrents/delete", url.Values{"hashes": {"all"}, "category": {"sonarr"}}); code != http.StatusOK {
		t.Errorf("delete all in sonarr: status %d, want 200", code)
	}
	check("delete all in sonarr", first, second)
}
