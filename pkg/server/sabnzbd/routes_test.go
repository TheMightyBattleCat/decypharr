package sabnzbd

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func TestRouterQueueContracts(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = true
	cfg.Auth = &config.Auth{Username: "admin", Password: "not-a-bcrypt-hash", APIToken: "test-token"}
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
	sab := New(mgr)
	router := sab.Routes()
	for i, tc := range []struct {
		category string
		protocol config.Protocol
		state    storage.TorrentState
	}{
		{"tv", config.ProtocolNZB, storage.EntryStateDownloading},
		{"movies", config.ProtocolNZB, storage.EntryStateDownloading},
		{"tv", config.ProtocolTorrent, storage.EntryStateDownloading},
		{"tv", config.ProtocolNZB, storage.EntryStatePausedUP},
	} {
		entry := &storage.Entry{InfoHash: fmt.Sprintf("entry-%d", i), Name: fmt.Sprintf("Release%d.nzb", i), Category: tc.category, Protocol: tc.protocol, State: tc.state, Size: 4 << 20, Progress: 0.25, SavePath: t.TempDir()}
		if err := mgr.Queue().Add(entry); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, method, key, token string
		wantStatus               int
	}{
		{"query", http.MethodGet, "category", "test-token", 200},
		{"form", http.MethodPost, "category", "test-token", 200},
		{"category alias", http.MethodGet, "cat", "test-token", 200},
		{"form category alias", http.MethodPost, "cat", "test-token", 200},
		{"wrong token", http.MethodGet, "category", "wrong", 401},
		{"missing token", http.MethodGet, "category", "", 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := url.Values{"mode": {"queue"}, tc.key: {"tv"}, "ma_password": {tc.token}}
			var req *http.Request
			if tc.method == http.MethodPost {
				req = httptest.NewRequest(tc.method, "/api/", strings.NewReader(values.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			} else {
				req = httptest.NewRequest(tc.method, "/api/?"+values.Encode(), nil)
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			if response.Code != tc.wantStatus {
				t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
			}
			if tc.wantStatus != 200 {
				return
			}
			var got QueueResponse
			if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if !got.Status || got.Version != Version || len(got.Queue.Slots) != 1 {
				t.Fatalf("queue = %#v", got)
			}
			slot := got.Queue.Slots[0]
			if slot.NzoId != "entry-0" || slot.Cat != "tv" || slot.Filename != "Release0.nzb" || slot.Mb != "4.00" || slot.MBLeft != "3.00" || slot.Percentage != "25" || slot.Status != StatusDownloading || slot.Labels == nil {
				t.Fatalf("slot = %#v", slot)
			}
		})
	}
	t.Run("unknown mode", func(t *testing.T) {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/?mode=unknown&ma_password=test-token", nil))
		if response.Code != 404 {
			t.Fatalf("status = %d", response.Code)
		}
	})
	t.Run("authenticated Arr survives mode parsing", func(t *testing.T) {
		uncached := true
		mgr.Arr().AddOrUpdate(arr.New("tv", "https://arr.example.test", "arr-token", false, &uncached, "", string(arr.SourceManual)))
		reached := false
		handler := sab.categoryContext(sab.authContext(sab.modeContext(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reached = true
			a := getArrFromContext(r.Context())
			if a.Name != "tv" || a.Host != "https://arr.example.test" || a.Source != arr.SourceManual || a.DownloadUncached == nil || !*a.DownloadUncached {
				t.Errorf("Arr = %#v", a)
			}
		}))))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/?mode=queue&category=tv&ma_password=test-token", nil))
		if !reached {
			t.Fatalf("handler rejected request: %d", response.Code)
		}
	})
	for _, tc := range []struct {
		name, value, method string
		wantStatus          int
		wantDeleted         bool
	}{
		{"one", "target", http.MethodGet, 200, true},
		{"form deletion", "target", http.MethodPost, 200, true},
		{"partial", "target,missing", http.MethodGet, 200, true},
		{"all gone", "missing", http.MethodGet, 200, false},
		{"empty", "", http.MethodGet, 400, false},
		// Upstream also expects a delete whose staged NZB cannot be removed to
		// fail; this fork's queue delete does not treat that as an error.
		{"failed category", "failed", http.MethodGet, 200, true},
	} {
		t.Run("delete/"+tc.name, func(t *testing.T) {
			entries := make([]*storage.Entry, 4)
			for i := range entries {
				category := "delete-tv"
				if i == 1 {
					category = "delete-movies"
				}
				// A delete removes only a staged NZB and a release folder
				// inside its category folder, so the fixture uses those.
				id := fmt.Sprintf("%s-%d", strings.ReplaceAll(tc.name, " ", "-"), i)
				stagedDir := filepath.Join(config.GetMainPath(), "usenet", "nzbs")
				if err := os.MkdirAll(stagedDir, 0o700); err != nil {
					t.Fatal(err)
				}
				entries[i] = &storage.Entry{InfoHash: fmt.Sprintf("%s-%d", tc.name, i), Name: "Release.nzb", Category: category, Protocol: config.ProtocolNZB, State: storage.EntryStateError, SavePath: filepath.Join(cfg.DownloadFolder, id, category), Magnet: filepath.Join(stagedDir, id+".queued")}
				if i == 2 {
					entries[i].Protocol = config.ProtocolTorrent
				}
				if i == 3 {
					entries[i].State = storage.EntryStateDownloading
				}
				if err := os.WriteFile(entries[i].Magnet, []byte("staged"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(entries[i].DownloadPath(), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(entries[i].DownloadPath(), "movie.mkv"), []byte("movie"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := mgr.Queue().Add(entries[i]); err != nil {
					t.Fatal(err)
				}
			}
			value := strings.ReplaceAll(tc.value, "target", entries[0].InfoHash)
			values := url.Values{"mode": {"queue"}, "name": {"delete"}, "value": {value}, "category": {"delete-tv"}, "del_files": {"1"}, "ma_password": {"test-token"}}
			var req *http.Request
			if tc.method == http.MethodPost {
				req = httptest.NewRequest(tc.method, "/api/", strings.NewReader(values.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			} else {
				req = httptest.NewRequest(tc.method, "/api/?"+values.Encode(), nil)
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			if response.Code != tc.wantStatus {
				t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
			}
			var got StatusResponse
			if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Status != (tc.wantStatus == 200) {
				t.Fatalf("response = %#v", got)
			}
			if got.Status && got.Error != "" {
				t.Errorf("a gone id was reported as a failure: %#v", got)
			}
			for i, entry := range entries {
				deleted := i == 0 && tc.wantDeleted
				_, err := mgr.Queue().GetTorrent(entry.InfoHash)
				if deleted && err == nil || !deleted && err != nil {
					t.Errorf("entry %s, deleted=%v, error=%v", entry.InfoHash, deleted, err)
				}
				for _, path := range []string{entry.Magnet, entry.DownloadPath()} {
					_, err := os.Stat(path)
					if deleted && !errors.Is(err, os.ErrNotExist) || !deleted && err != nil {
						t.Errorf("path %s, deleted=%v, error=%v", path, deleted, err)
					}
				}
			}
		})
	}
}

func TestDeleteOfGoneEntrySucceeds(t *testing.T) {
	router, _ := newDeleteRouter(t)
	// The Arr retries a failed removal on every refresh, so an entry that is
	// already gone must count as deleted.
	for _, mode := range []string{"history", "queue"} {
		code, got := sabDelete(t, router, mode, url.Values{"value": {"gone"}, "category": {"radarr"}})
		if code != http.StatusOK || !got.Status {
			t.Errorf("%s: status = %d, response = %#v", mode, code, got)
		}
	}
}

// SABnzbd keeps the files unless the caller sends del_files=1.
func TestDeleteRemovesFilesOnlyWithDelFiles(t *testing.T) {
	router, mgr := newDeleteRouter(t)
	for i, tc := range []struct {
		mode, delFiles string
		byFailed       bool
		wantKept       bool
	}{
		{"history", "0", false, true},
		{"history", "", false, true},
		{"queue", "0", false, true},
		{"history", "0", true, true},
		{"history", "1", false, false},
		{"history", "1", true, false},
	} {
		category := fmt.Sprintf("cat-%d", i)
		entry := addDeletableEntry(t, mgr, fmt.Sprintf("files-%d", i), category)
		values := url.Values{"value": {entry.InfoHash}, "category": {category}}
		if tc.byFailed {
			values.Set("value", "failed")
		}
		if tc.delFiles != "" {
			values.Set("del_files", tc.delFiles)
		}
		code, got := sabDelete(t, router, tc.mode, values)
		if code != http.StatusOK || !got.Status {
			t.Fatalf("case %d: status = %d, response = %#v", i, code, got)
		}
		if _, err := mgr.Queue().GetTorrent(entry.InfoHash); err == nil {
			t.Errorf("case %d: row still queued", i)
		}
		_, err := os.Stat(filepath.Join(entry.DownloadPath(), "movie.mkv"))
		if kept := err == nil; kept != tc.wantKept {
			t.Errorf("case %d %+v: files kept = %v", i, tc, kept)
		}
	}
}

// The staged NZB is decypharr's own file, so it goes with the row whatever
// del_files says.
func TestDeleteRemovesStagedNZBWhateverDelFilesSays(t *testing.T) {
	router, mgr := newDeleteRouter(t)
	stagedDir := filepath.Join(config.GetMainPath(), "usenet", "nzbs")
	if err := os.MkdirAll(stagedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		mode, delFiles string
		byFailed       bool
		wantKept       bool
	}{
		{"queue", "0", false, true},
		{"history", "0", false, true},
		{"history", "0", true, true},
		{"queue", "1", false, false},
	} {
		category := fmt.Sprintf("staged-%d", i)
		entry := addDeletableEntry(t, mgr, category, category)
		staged := filepath.Join(stagedDir, entry.InfoHash+".queued")
		if err := os.WriteFile(staged, []byte("<nzb/>"), 0o600); err != nil {
			t.Fatal(err)
		}
		entry.Magnet = staged
		if err := mgr.Queue().Update(entry); err != nil {
			t.Fatal(err)
		}
		values := url.Values{"value": {entry.InfoHash}, "category": {category}, "del_files": {tc.delFiles}}
		if tc.byFailed {
			values.Set("value", "failed")
		}
		code, got := sabDelete(t, router, tc.mode, values)
		if code != http.StatusOK || !got.Status {
			t.Fatalf("case %d: status = %d, response = %#v", i, code, got)
		}
		if _, err := mgr.Queue().GetTorrent(entry.InfoHash); err == nil {
			t.Errorf("case %d: row still queued", i)
		}
		if _, err := os.Stat(staged); !os.IsNotExist(err) {
			t.Errorf("case %d %+v: staged NZB left behind (stat err %v)", i, tc, err)
		}
		_, err := os.Stat(filepath.Join(entry.DownloadPath(), "movie.mkv"))
		if kept := err == nil; kept != tc.wantKept {
			t.Errorf("case %d %+v: files kept = %v", i, tc, kept)
		}
	}
}

func TestDeleteFailedWithoutCategoryIsRefused(t *testing.T) {
	router, mgr := newDeleteRouter(t)
	entries := []*storage.Entry{
		addDeletableEntry(t, mgr, "failed-radarr", "radarr"),
		addDeletableEntry(t, mgr, "failed-sonarr", "sonarr"),
	}
	for _, mode := range []string{"history", "queue"} {
		code, got := sabDelete(t, router, mode, url.Values{"value": {"failed"}, "del_files": {"1"}})
		if code != http.StatusBadRequest || got.Status || got.Error == "" {
			t.Errorf("%s: status = %d, response = %#v", mode, code, got)
		}
		for _, e := range entries {
			if _, err := mgr.Queue().GetTorrent(e.InfoHash); err != nil {
				t.Errorf("%s: removed the failed row of %s", mode, e.Category)
			}
		}
	}
}

func newDeleteRouter(t *testing.T) (http.Handler, *manager.Manager) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = true
	cfg.Auth = &config.Auth{Username: "admin", Password: "not-a-bcrypt-hash", APIToken: "test-token"}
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
	return New(mgr).Routes(), mgr
}

// addDeletableEntry queues a failed NZB with a file in its download folder.
func addDeletableEntry(t *testing.T, mgr *manager.Manager, id, category string) *storage.Entry {
	t.Helper()
	entry := &storage.Entry{
		InfoHash: id, Name: "Release." + id, Category: category, Protocol: config.ProtocolNZB,
		State: storage.EntryStateError, SavePath: filepath.Join(config.Get().DownloadFolder, category),
	}
	if err := os.MkdirAll(entry.DownloadPath(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(entry.DownloadPath(), "movie.mkv"), []byte("movie"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Queue().Add(entry); err != nil {
		t.Fatal(err)
	}
	return entry
}

func sabDelete(t *testing.T, router http.Handler, mode string, values url.Values) (int, StatusResponse) {
	t.Helper()
	values.Set("mode", mode)
	values.Set("name", "delete")
	values.Set("ma_password", "test-token")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/?"+values.Encode(), nil))
	var got StatusResponse
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	return response.Code, got
}
