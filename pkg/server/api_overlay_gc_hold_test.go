package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// The overlay orphan clean-up waits out the post-restore hold: a record whose
// entry the database does not hold (as after a restore from before it) is kept
// and the request refused; the count stays available. Once the hold is
// released the same request removes the record.
func TestOverlayGCOrphansWaitsForPostRestoreHold(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	// A provider nobody answers on: the clean-up never fetches.
	config.Get().Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1, Priority: 1}},
		MaxConnections: 1,
	}
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })
	u := mgr.Usenet()
	if u == nil {
		t.Fatal("setup: no usenet client")
	}

	nzbID := "gone-entry-hash"
	if err := u.RecordOverlayDead(nzbID, "Gone.Movie.2021.1080p.mkv", 0, "<msg-0>", 10); err != nil {
		t.Fatalf("record: %v", err)
	}
	hold := filepath.Join(config.GetMainPath(), backup.PostRestoreHoldFile)
	if err := os.WriteFile(hold, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}

	s := &Server{manager: mgr}
	gc := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s.handleOverlayGCOrphans(rec, httptest.NewRequest(http.MethodPost, "/api/overlay/gc-orphans", nil))
		return rec
	}

	rec := gc()
	if rec.Code != http.StatusConflict {
		t.Errorf("clean-up under the hold: %d %s, want 409", rec.Code, rec.Body.String())
	}
	var refusal map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &refusal); err != nil ||
		refusal["error"] != "the post-restore hold is on; release it on the Backups page first" {
		t.Errorf("refusal body: %s", rec.Body.String())
	}
	if !u.OverlayEntryExists(nzbID) {
		t.Fatal("the overlay record was removed under the post-restore hold")
	}

	count := httptest.NewRecorder()
	s.handleOverlayOrphanCount(count, httptest.NewRequest(http.MethodGet, "/api/overlay/gc-orphans/count", nil))
	var preview OverlayOrphanCount
	if err := json.Unmarshal(count.Body.Bytes(), &preview); err != nil || count.Code != http.StatusOK || preview.OrphanEntries != 1 {
		t.Errorf("count under the hold: %d %s, want one orphan entry", count.Code, count.Body.String())
	}

	if err := backup.ReleasePostRestoreHold(config.GetMainPath()); err != nil {
		t.Fatal(err)
	}
	rec = gc()
	var result OverlayGCResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || rec.Code != http.StatusOK || result.DeletedEntries != 1 {
		t.Errorf("clean-up after the release: %d %s, want one entry deleted", rec.Code, rec.Body.String())
	}
	if u.OverlayEntryExists(nzbID) {
		t.Error("the orphaned record is still there after the release")
	}
}
