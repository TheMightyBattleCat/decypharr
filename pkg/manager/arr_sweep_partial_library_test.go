package manager

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
)

// One movie the Arr still lists whose folder was deleted on disk must not hide
// the rest of its library from the sweep: the readable movie is still swept.
// The reference set, which judges "not referenced", still fails for the same
// library (TestReferenceSetFailsWhenTheArrLibraryIsUnreadable).
func TestSweepUsesReadablePartOfArrLibrary(t *testing.T) {
	repair := newTestRepairWithRealDebrid(t)
	libDir, mountDir := t.TempDir(), t.TempDir()
	kept := oldNZBEntry("nzb-kept", "Kept.Movie.2026")
	addEntries(t, repair, kept)

	link := filepath.Join(libDir, kept.GetFolder()+".mkv")
	if err := os.Symlink(filepath.Join(mountDir, kept.GetFolder(), "Kept.Movie.2026.mkv"), link); err != nil {
		t.Fatal(err)
	}
	gone := filepath.Join(libDir, "Gone Movie (2025)", "Gone Movie (2025).mkv")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/v3/movie" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"id": 1, "title": kept.Name, "movieFile": map[string]any{"id": 11, "path": link}},
			{"id": 2, "title": "Gone Movie", "movieFile": map[string]any{"id": 12, "path": gone}},
		})
	}))
	t.Cleanup(srv.Close)
	repair.manager.arr.AddOrUpdate(arr.New("radarr", srv.URL, "key", false, nil, "", ""))
	ctx := context.Background()

	cands, err := repair.enumerateArrCandidates(ctx, config.RepairConfig{})
	if err != nil {
		t.Fatalf("enumerateArrCandidates: %v", err)
	}
	if _, ok := cands[kept.GetFolder()]; !ok {
		t.Errorf("sweep candidates %v: missing %s, the readable movie of an Arr with one deleted folder", keysOf(cands), kept.GetFolder())
	}

	if refs, err := repair.buildArrReferencedSet(ctx); err == nil {
		t.Errorf("reference set built with no error (%v) while a library file cannot be read", refs)
	}
}

func keysOf(m map[string]*candidate) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
