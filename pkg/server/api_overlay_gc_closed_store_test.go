package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The overlay orphan clean-up removes a record only when the database answers
// that its entry is not there. Over a database that cannot be read it fails and
// keeps every record, and the count fails too rather than calling them orphans.
func TestOverlayGCOrphansKeepsRecordsWhenDatabaseCannotBeRead(t *testing.T) {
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

	const live, gone, file = "live-entry-hash", "gone-entry-hash", "Some.Movie.2021.1080p.mkv"
	if err := mgr.Storage().AddOrUpdate(&storage.Entry{InfoHash: live, Name: "Some.Movie.2021.1080p"}); err != nil {
		t.Fatalf("add entry: %v", err)
	}
	for _, id := range []string{live, gone} {
		if err := u.RecordOverlayDead(id, file, 0, "<msg-0>", 10); err != nil {
			t.Fatalf("record: %v", err)
		}
	}

	s := &Server{manager: mgr}
	gc := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s.handleOverlayGCOrphans(rec, httptest.NewRequest(http.MethodPost, "/api/overlay/gc-orphans", nil))
		return rec
	}

	// Control: the database answers, so only the record with no entry goes.
	if rec := gc(); rec.Code != http.StatusOK {
		t.Fatalf("clean-up with the database open: %d %s", rec.Code, rec.Body.String())
	}
	if u.OverlayEntryExists(gone) || !u.OverlayEntryExists(live) {
		t.Fatalf("orphan record kept %v, live record kept %v, want false and true",
			u.OverlayEntryExists(gone), u.OverlayEntryExists(live))
	}

	if err := mgr.Storage().Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}

	if rec := gc(); rec.Code != http.StatusInternalServerError {
		t.Errorf("clean-up over a closed database: %d %s, want 500", rec.Code, rec.Body.String())
	}
	if !u.OverlayEntryExists(live) {
		t.Error("clean-up over a closed database removed the record of a live entry")
	}

	count := httptest.NewRecorder()
	s.handleOverlayOrphanCount(count, httptest.NewRequest(http.MethodGet, "/api/overlay/gc-orphans/count", nil))
	if count.Code != http.StatusInternalServerError {
		t.Errorf("count over a closed database: %d %s, want 500", count.Code, count.Body.String())
	}
}
