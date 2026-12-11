package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// "Delete & re-search" on the row of a copy a same-name re-grab replaced
// answers 409 and starts nothing (single and bulk); the live copy's row and a
// row with no nzb_id still go on to the repair, the latter with a WARN that
// it acted on whichever copy the name serves.
func TestOverlayResearchRefusesReplacedCopyRow(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })
	if mgr.Repair() == nil {
		t.Fatal("setup: no repair service")
	}

	folder, file := "Twin.Movie.2021.1080p", "Twin.Movie.2021.1080p.mkv"
	oldHash, newHash := "old-copy-hash", "new-copy-hash"
	for i, h := range []string{oldHash, newHash} {
		at := time.Now().Add(time.Duration(i-1) * time.Hour)
		e := &storage.Entry{
			InfoHash: h, Name: folder, Protocol: config.ProtocolNZB, CreatedAt: at,
			Files:     map[string]*storage.File{file: {Name: file, Size: int64(100 * (i + 1)), InfoHash: h, AddedOn: at}},
			Providers: map[string]*storage.ProviderEntry{},
		}
		if err := mgr.Storage().AddOrUpdate(e); err != nil {
			t.Fatalf("store %s: %v", h, err)
		}
	}
	if got, err := mgr.GetEntryByName(folder, file); err != nil || got.InfoHash != newHash {
		t.Fatalf("setup: the name does not serve the re-grab: %v %v", got, err)
	}

	var logs bytes.Buffer
	s := &Server{manager: mgr, logger: zerolog.New(zerolog.SyncWriter(&logs))}
	post := func(body map[string]any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/api/overlay/research", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		s.handleOverlayResearch(rec, req)
		return rec
	}

	for _, bulk := range []bool{false, true} {
		rec := post(map[string]any{"entry": folder, "file": file, "nzb_id": oldHash, "skip_repair": bulk})
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "replaced") {
			t.Errorf("bulk=%v: replaced copy's row answered %d %q, want 409 naming the replacement", bulk, rec.Code, rec.Body.String())
		}
	}
	// No Arr is configured, so a request that reaches the repair fails
	// there (502), never with the replaced-copy answer.
	for _, id := range []string{newHash, ""} {
		logs.Reset()
		rec := post(map[string]any{"entry": folder, "file": file, "nzb_id": id})
		if rec.Code == http.StatusConflict {
			t.Errorf("nzb_id %q: live row refused as replaced: %q", id, rec.Body.String())
		}
		if warned := strings.Contains(logs.String(), "has no nzb_id"); warned != (id == "") {
			t.Errorf("nzb_id %q: no-nzb_id WARN logged = %v, want %v; logs: %s", id, warned, id == "", logs.String())
		}
	}
}
