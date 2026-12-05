package manager

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// recordingRadarr serves one movie whose file links into the mount at e's
// file, answers every other call with an empty success, and records each
// request as "METHOD /path".
type recordingRadarr struct {
	mu    sync.Mutex
	calls []string
}

func (f *recordingRadarr) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func newRecordingRadarr(t *testing.T, e *storage.Entry, file string) (*recordingRadarr, string) {
	t.Helper()
	libDir, mountDir := t.TempDir(), t.TempDir()
	link := filepath.Join(libDir, e.GetFolder()+".mkv")
	if err := os.Symlink(filepath.Join(mountDir, e.GetFolder(), file), link); err != nil {
		t.Fatal(err)
	}
	f := &recordingRadarr{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.calls = append(f.calls, r.Method+" "+r.URL.Path)
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id": 1, "title": e.Name, "movieFile": map[string]any{"id": 11, "path": link},
			}})
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"records":[]}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)
	return f, srv.URL
}

// A managed-source sweep heals a broken file an Arr owns through that Arr,
// as an Arr-source sweep does: it looks up the Arr's file and deletes and
// re-searches it. A check-only sweep makes no extra Arr call: the library is
// listed once (for the reference set) and nothing else is asked.
func TestManagedSweepHealsThroughTheArr(t *testing.T) {
	for _, autoRepair := range []bool{true, false} {
		name := "auto_repair on"
		if !autoRepair {
			name = "auto_repair off"
		}
		t.Run(name, func(t *testing.T) {
			repair := newTestRepairWithRealDebrid(t)
			cfg := config.Get()
			old := cfg.Repair
			t.Cleanup(func() { cfg.Repair = old })
			cfg.Repair.Enabled = true
			cfg.Repair.Source = config.RepairSourceManaged
			cfg.Repair.AutoRepair = autoRepair

			// On a debrid that is not configured: the probe finds it broken
			// without asking any debrid.
			gone := torrentEntry("hash-gone", "Gone.Movie.2026", "torbox", "torbox")
			gone.AddedOn = time.Now().Add(-30 * 24 * time.Hour)
			gone.UpdatedAt = gone.AddedOn
			for _, f := range gone.Files {
				f.AddedOn = gone.AddedOn
			}
			addEntries(t, repair, gone)
			rad, url := newRecordingRadarr(t, gone, "Gone.Movie.2026.mkv")
			repair.manager.arr.AddOrUpdate(arr.New("radarr", url, "key", false, nil, "", ""))

			if _, err := repair.RunNow(RepairRunOptions{}); err != nil {
				t.Fatalf("RunNow: %v", err)
			}
			repair.runWG.Wait()

			h, _ := repair.manager.storage.GetEntryHealth(gone.GetFolder())
			calls := rad.seen()
			deleted := slices.ContainsFunc(calls, func(c string) bool {
				return c == "DELETE /api/v3/moviefile/11" || c == "DELETE /api/v3/moviefile/bulk"
			})
			if autoRepair {
				// No grab record (empty history): delete, then search, as
				// an Arr-source sweep does.
				searched := slices.Contains(calls, "POST /api/v3/command")
				if !deleted || !searched {
					t.Fatalf("managed sweep with auto_repair on: deleted=%v searched=%v; Arr calls %v, health %+v", deleted, searched, calls, h)
				}
				return
			}
			if h == nil || h.Status != storage.HealthBroken {
				t.Fatalf("check-only sweep: health %+v, want broken", h)
			}
			want := []string{"GET /api/v3/movie"}
			if !slices.Equal(calls, want) {
				t.Errorf("check-only sweep: Arr calls %v, want only %v", calls, want)
			}
		})
	}
}
