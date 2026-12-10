package sabnzbd

import (
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A multi-season pack is split into one row per season, each with a
// generated ID the Arr never saw. The Arr's queue and history show the
// pack's row only (its folder holds every season's), never the seasons'
// (T-8).
func TestQueueAndHistoryLeaveOutSplitSeasons(t *testing.T) {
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
	cat := filepath.Join(cfg.DownloadFolder, "sonarr")

	add := func(packID string, state storage.TorrentState) {
		t.Helper()
		file := func(name string) *storage.File { return &storage.File{Name: name, InfoHash: packID} }
		pack := &storage.Entry{
			InfoHash: packID, Name: "Show.S01-S02." + packID, Category: "sonarr", Protocol: config.ProtocolNZB,
			State: state, SavePath: cat,
			Files: map[string]*storage.File{"e1.mkv": file("e1.mkv"), "e2.mkv": file("e2.mkv")},
		}
		rows := []*storage.Entry{pack}
		for n, name := range []string{"e1.mkv", "e2.mkv"} {
			rows = append(rows, &storage.Entry{
				InfoHash: fmt.Sprintf("%x", md5.Sum(fmt.Appendf(nil, "%s-%d", packID, n+1))),
				Name:     fmt.Sprintf("Show.S%02d.%s", n+1, packID), Category: "sonarr", Protocol: config.ProtocolNZB,
				State: state, SavePath: pack.DownloadPath(), Files: map[string]*storage.File{name: file(name)},
			})
		}
		for _, e := range rows {
			if err := mgr.Queue().Add(e); err != nil {
				t.Fatal(err)
			}
		}
	}
	add("pack-done", storage.EntryStatePausedUP)
	add("pack-failed", storage.EntryStateError)
	add("pack-busy", storage.EntryStateDownloading)

	get := func(mode string, out any) {
		t.Helper()
		values := url.Values{"mode": {mode}, "cat": {"sonarr"}}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/?"+values.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", mode, rec.Code, rec.Body.String())
		}
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
	}
	var hist HistoryResponse
	get("history", &hist)
	ids := map[string]bool{}
	for _, s := range hist.History.Slots {
		ids[s.NzoId] = true
	}
	if len(hist.History.Slots) != 2 || !ids["pack-done"] || !ids["pack-failed"] {
		t.Errorf("history slots %v, want the two packs only", ids)
	}
	var queue QueueResponse
	get("queue", &queue)
	if len(queue.Queue.Slots) != 1 || queue.Queue.Slots[0].NzoId != "pack-busy" || queue.Queue.Slots[0].Index != 0 {
		t.Errorf("queue slots %+v, want the downloading pack only", queue.Queue.Slots)
	}
}

// "Delete all failed" is the Arr's, which never saw a split pack's seasons: a
// failed season of a pack it keeps stays, and the seasons of a failed pack go
// with the pack.
func TestDeleteFailedLeavesSeasonsOfALivePack(t *testing.T) {
	for _, delFiles := range []string{"0", "1"} {
		t.Run("del_files="+delFiles, func(t *testing.T) {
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
			cat := filepath.Join(cfg.DownloadFolder, "sonarr")

			add := func(id, packID, name string, state storage.TorrentState) string {
				t.Helper()
				e := &storage.Entry{
					InfoHash: id, Name: name, Category: "sonarr", Protocol: config.ProtocolNZB,
					State: state, SavePath: cat,
					Files: map[string]*storage.File{name + ".mkv": {Name: name + ".mkv", InfoHash: packID}},
				}
				if err := mgr.Queue().Add(e); err != nil {
					t.Fatal(err)
				}
				return id
			}
			season := func(packID string, n int, state storage.TorrentState) string {
				t.Helper()
				id := fmt.Sprintf("%x", md5.Sum(fmt.Appendf(nil, "%s-%d", packID, n)))
				return add(id, packID, fmt.Sprintf("%s.S%02d", packID, n), state)
			}
			live := add("pack-live", "pack-live", "Live.S01-S02", storage.EntryStatePausedUP)
			hidden := season(live, 1, storage.EntryStateError)
			failed := add("pack-failed", "pack-failed", "Failed.S01-S02", storage.EntryStateError)
			failedSeason := season(failed, 1, storage.EntryStateError)
			plain := add("plain-failed", "plain-failed", "Movie", storage.EntryStateError)

			deleteFailed := func() {
				t.Helper()
				values := url.Values{"mode": {"history"}, "name": {"delete"}, "value": {"failed"}, "del_files": {delFiles}, "cat": {"sonarr"}}
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/?"+values.Encode(), nil))
				if rec.Code != http.StatusOK {
					t.Fatalf("delete: %d %s", rec.Code, rec.Body.String())
				}
			}
			check := func(when string) {
				t.Helper()
				for _, id := range []string{live, hidden} {
					if _, err := mgr.Queue().GetTorrent(id); err != nil {
						t.Errorf("%s: row %s of the live pack was deleted: %v", when, id, err)
					}
				}
				for _, id := range []string{failed, failedSeason, plain} {
					if _, err := mgr.Queue().GetTorrent(id); err == nil {
						t.Errorf("%s: failed row %s was kept", when, id)
					}
				}
			}
			deleteFailed()
			check("first delete")
			// Now the hidden season is the only failed row left.
			deleteFailed()
			check("second delete")
		})
	}
}
