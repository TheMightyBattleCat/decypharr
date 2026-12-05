package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The overlay list decides which copy of a file is current from the store,
// not from the Arr reference set (cached for up to 5 minutes): after a
// same-name re-grab the replaced copy's row is hidden and the live copy's row
// is listed, even while the cached set still names the old copy; a copy
// imported after the set was built is listed too, only flagged.
func TestOverlayListCurrentCopyFromStore(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })

	folder, file := "Twin.Movie.2021.1080p", "Twin.Movie.2021.1080p.mkv"
	oldHash, newHash := "old-copy-hash", "new-copy-hash"
	store := func(h string, at time.Time) {
		t.Helper()
		e := &storage.Entry{
			InfoHash: h, Name: folder, Protocol: config.ProtocolNZB, CreatedAt: at,
			Files:     map[string]*storage.File{file: {Name: file, Size: 100, InfoHash: h, AddedOn: at}},
			Providers: map[string]*storage.ProviderEntry{},
		}
		if err := mgr.Storage().AddOrUpdate(e); err != nil {
			t.Fatalf("store %s: %v", h, err)
		}
	}

	// Only the first copy is stored, and the cached Arr set was built
	// before it was imported: the row is listed, flagged.
	store(oldHash, time.Now().Add(-time.Hour))
	item, err := mgr.GetEntryItem(folder)
	if err != nil || item == nil {
		t.Fatalf("setup: no entry item: %v", err)
	}
	emptyRefs := map[string]map[string]string{}
	if overlayRowReplaced(item, file, oldHash) {
		t.Errorf("a copy imported after the cached Arr set was built is hidden")
	}
	if !overlayFileIsOrphan(emptyRefs, folder, file, oldHash) {
		t.Errorf("a copy the cached Arr set does not name is not flagged")
	}

	// The re-grab replaces it; the cached set still names the old copy.
	store(newHash, time.Now())
	item, err = mgr.GetEntryItem(folder)
	if err != nil || item == nil {
		t.Fatalf("after re-grab: no entry item: %v", err)
	}
	staleRefs := map[string]map[string]string{folder: {file: oldHash}}
	if !overlayRowReplaced(item, file, oldHash) {
		t.Errorf("the replaced copy's row is still listed after the re-grab")
	}
	if overlayRowReplaced(item, file, newHash) {
		t.Errorf("the live copy's row is hidden after the re-grab")
	}
	if !overlayFileIsOrphan(staleRefs, folder, file, newHash) {
		t.Errorf("the live copy is not flagged while the cached Arr set names the old one")
	}

	// Nothing to compare against keeps the row.
	if overlayRowReplaced(nil, file, oldHash) {
		t.Errorf("a row with no stored entry item is hidden")
	}
	if overlayRowReplaced(item, "Other.File.mkv", oldHash) {
		t.Errorf("a row whose file the item does not hold is hidden")
	}
}

// GET /overlay/files after a same-name re-grab, both copies with overlay
// records and no Arr configured: only the live copy's row is listed.
func TestOverlayListHidesReplacedCopyRow(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	// A provider nobody answers on: the list never fetches.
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

	folder, file := "Twin.Movie.2021.1080p", "Twin.Movie.2021.1080p.mkv"
	oldHash, newHash := "old-copy-hash", "new-copy-hash"
	for i, h := range []string{oldHash, newHash} {
		at := time.Now().Add(time.Duration(i-1) * time.Hour)
		e := &storage.Entry{
			InfoHash: h, Name: folder, Protocol: config.ProtocolNZB, CreatedAt: at,
			Files:     map[string]*storage.File{file: {Name: file, Size: 100, InfoHash: h, AddedOn: at}},
			Providers: map[string]*storage.ProviderEntry{},
		}
		if err := mgr.Storage().AddOrUpdate(e); err != nil {
			t.Fatalf("store %s: %v", h, err)
		}
		if err := u.RecordOverlayDead(h, file, 0, "<msg-0>", 10); err != nil {
			t.Fatalf("record %s: %v", h, err)
		}
	}

	s := &Server{manager: mgr}
	rec := httptest.NewRecorder()
	s.handleListOverlayFiles(rec, httptest.NewRequest(http.MethodGet, "/api/overlay/files", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("list: %d %s", rec.Code, rec.Body.String())
	}
	var rows []OverlayFile
	if err := json.Unmarshal(rec.Body.Bytes(), &rows); err != nil {
		t.Fatalf("list: %v: %s", err, rec.Body.String())
	}
	listed := map[string]bool{}
	for _, r := range rows {
		listed[r.NzbID] = true
	}
	if !listed[newHash] {
		t.Errorf("the live copy's row is not listed: %s", rec.Body.String())
	}
	if listed[oldHash] {
		t.Errorf("the replaced copy's row is listed: %s", rec.Body.String())
	}
}
