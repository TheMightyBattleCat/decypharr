package server

import (
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// addReapMovie adds a movie to the fake with its live file on disk; with
// stale it also has an old version Plex marks unavailable.
func (f *plexReapFixture) addReapMovie(t *testing.T, rk string, tmdb int, stale bool) *reapMovie {
	t.Helper()
	folder := filepath.Join(f.plex.dir, fmt.Sprintf("Movie %s (2026)", rk))
	if err := os.MkdirAll(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	m := &reapMovie{
		ratingKey: rk, tmdb: tmdb, folder: folder,
		live:   filepath.Join(folder, "Movie [Bluray-1080p].mkv"),
		stale:  filepath.Join(folder, "Movie [WEBDL-1080p].mkv"),
		liveID: int64(1000 + tmdb), staleID: int64(2000 + tmdb),
		gone: !stale,
	}
	if err := os.WriteFile(m.live, []byte("live"), 0o644); err != nil {
		t.Fatal(err)
	}
	f.plex.mu.Lock()
	f.plex.movies = append(f.plex.movies, m)
	f.plex.mu.Unlock()
	return m
}

// diskFiles lists every file under the library folder with its content.
func diskFiles(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		out[path] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// The backlog scan lists each item with an unavailable old version and the
// verdict an apply would start from, and changes nothing: no Plex delete or
// refresh, no Radarr write, no queued job, no file touched. An item with no
// old version is not listed, and a second scan replaces the list.
func TestPlexReapScanListsVerdictsAndChangesNothing(t *testing.T) {
	f := newPlexReapFixture(t)
	f.addReapMovie(t, "400", 53, false) // nothing stale: not a candidate
	m500 := f.addReapMovie(t, "500", 54, true)
	if err := os.WriteFile(m500.stale, []byte("old"), 0o644); err != nil { // old file still there
		t.Fatal(err)
	}
	if err := os.Remove(f.plex.movie("300").live); err != nil { // live version not readable
		t.Fatal(err)
	}
	f.plex.mu.Lock()
	f.plex.playing = []string{"200"}
	f.plex.mu.Unlock()
	before := diskFiles(t, f.plex.dir)

	want := map[string]string{
		"100": "reapable/",
		"200": "waiting/playing_now",
		"300": "waiting/no_live_version_on_disk",
		"500": "skipped/old_file_still_on_disk",
	}
	for round := 1; round <= 2; round++ {
		st := f.scan(t)
		if got := candidateStatus(st); !maps.Equal(got, want) || len(st.Scan.Candidates) != len(want) {
			t.Fatalf("scan %d: candidates %v (%d rows), want %v", round, got, len(st.Scan.Candidates), want)
		}
		if st.Scan.Scanned != 5 || st.Scan.Total != 5 || st.Scan.Applied != nil {
			t.Fatalf("scan %d: scanned %d of %d, applied %+v; want 5 of 5 and no apply", round, st.Scan.Scanned, st.Scan.Total, st.Scan.Applied)
		}
		for _, c := range st.Scan.Candidates {
			if c.RatingKey == "100" && (len(c.Stale) != 1 || c.Stale[0].ID != 2000 || len(c.Live) != 1 || c.Live[0].ID != 1000) {
				t.Fatalf("scan %d: 100's versions stale=%+v live=%+v", round, c.Stale, c.Live)
			}
		}
		if len(st.Pending) != 0 || len(st.Decisions) != 0 {
			t.Fatalf("scan %d: pending %+v decisions %+v, want none", round, st.Pending, st.Decisions)
		}
	}

	deletes, refreshes, unexpected, _ := f.plex.snapshot()
	if len(deletes) != 0 || len(refreshes) != 0 || len(unexpected) != 0 {
		t.Fatalf("plex deletes=%v refreshes=%v unexpected=%v, want none", deletes, refreshes, unexpected)
	}
	f.radarrMu.Lock()
	writes := slices.Clone(f.radarrWrites)
	f.radarrMu.Unlock()
	if len(writes) != 0 {
		t.Fatalf("radarr writes = %v, want none", writes)
	}
	if after := diskFiles(t, f.plex.dir); !maps.Equal(after, before) {
		t.Fatalf("files changed:\nbefore %v\nafter  %v", before, after)
	}
	f.plex.mu.Lock()
	for _, m := range f.plex.movies {
		if m.gone != (m.ratingKey == "400") {
			t.Errorf("movie %s: old version gone=%v", m.ratingKey, m.gone)
		}
	}
	f.plex.mu.Unlock()
}

// Without a Plex URL the scan is refused and Plex hears nothing.
func TestPlexReapScanRefusedWithoutPlex(t *testing.T) {
	f := newPlexReapFixture(t)
	config.Get().Plex.URL = ""
	rec := f.post(t, f.server.handlePlexReapScan, "/api/plex/reap/scan", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d (%s), want 400", rec.Code, rec.Body.String())
	}
	st := f.wait(t)
	if !st.Scan.StartedAt.IsZero() || len(st.Scan.Candidates) != 0 {
		t.Fatalf("a scan ran: %+v", st.Scan)
	}
	if _, _, _, n := f.plex.snapshot(); n != 0 {
		t.Fatalf("plex got %d requests, want 0", n)
	}
}

// A second scan while one runs is refused with 409; the running one ends
// with a single list.
func TestPlexReapScanRefusedWhileScanning(t *testing.T) {
	f := newPlexReapFixture(t)
	hold := make(chan struct{})
	f.plex.mu.Lock()
	f.plex.hold = hold
	f.plex.mu.Unlock()
	released := false
	release := func() {
		if !released {
			released = true
			close(hold)
		}
	}
	defer release()

	if rec := f.post(t, f.server.handlePlexReapScan, "/api/plex/reap/scan", ""); rec.Code != http.StatusAccepted {
		t.Fatalf("first scan: status %d", rec.Code)
	}
	rec := f.post(t, f.server.handlePlexReapScan, "/api/plex/reap/scan", "")
	if rec.Code != http.StatusConflict {
		t.Fatalf("second scan: status %d (%s), want 409", rec.Code, rec.Body.String())
	}
	release()
	st := f.wait(t)
	if st.Scan.Error != "" || len(st.Scan.Candidates) != 3 || st.Scan.Scanned != 3 {
		t.Fatalf("scan after the refusal: %+v, want one list of 3", st.Scan)
	}
}
