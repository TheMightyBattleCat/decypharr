package qbit

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// setCategory, which an Arr sends for one download after import, changes only
// the torrents it names: other rows of the shared queue keep their category.
func TestSetCategoryChangesOnlyTheNamedTorrents(t *testing.T) {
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
		movie  = "cccccccccccccccccccccccccccccccccccccccc"
		nzb    = "nzb-dddddddddddddddddddd"
	)
	want := map[string]string{first: "sonarr", second: "sonarr", movie: "radarr", nzb: "radarr"}
	for hash, category := range want {
		protocol := config.ProtocolTorrent
		if hash == nzb {
			protocol = config.ProtocolNZB
		}
		if err := mgr.Queue().Add(&storage.Entry{InfoHash: hash, Name: "Release " + hash[:8], Protocol: protocol,
			Category: category, State: storage.EntryStateDownloading, AddedOn: time.Now(),
			Providers: map[string]*storage.ProviderEntry{}, Files: map[string]*storage.File{}}); err != nil {
			t.Fatal(err)
		}
	}

	setCategory := func(step string, values url.Values, status int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/torrents/setCategory", strings.NewReader(values.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Errorf("%s: status %d body %q, want %d", step, rec.Code, rec.Body.String(), status)
		}
		for hash, category := range want {
			entry, err := mgr.Queue().GetTorrent(hash)
			if err != nil {
				t.Fatalf("%s: %s: %v", step, hash, err)
			}
			if entry.Category != category {
				t.Errorf("%s: %s has category %q, want %q", step, hash[:8], entry.Category, category)
			}
		}
	}

	want[first] = "sonarr-imported"
	setCategory("one hash", url.Values{"hashes": {first}, "category": {"sonarr-imported"}}, http.StatusOK)

	want[second] = ""
	setCategory("empty category", url.Values{"hashes": {second}, "category": {""}}, http.StatusOK)

	want[movie] = "radarr-imported"
	setCategory("upper-case hash", url.Values{"hashes": {strings.ToUpper(movie)}, "category": {"radarr-imported"}}, http.StatusOK)

	setCategory("NZB download's hash", url.Values{"hashes": {nzb}, "category": {"other"}}, http.StatusOK)
	setCategory("no hashes", url.Values{"category": {"other"}}, http.StatusBadRequest)
	setCategory("empty hashes", url.Values{"hashes": {""}, "category": {"other"}}, http.StatusBadRequest)
}
