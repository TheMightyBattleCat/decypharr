package server

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/backup/backuptest"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// reapMovie is one Plex movie with a live version and an old one Plex marks
// unavailable. Its Radarr movie id is its tmdb id.
type reapMovie struct {
	ratingKey string
	tmdb      int
	folder    string
	live      string
	stale     string
	liveID    int64
	staleID   int64
	gone      bool // old version removed by a DELETE
}

// reapPlexFake serves the part of Plex's API the reaper uses over one movie
// section. It never calls t: a request may land after the test ends.
type reapPlexFake struct {
	mu         sync.Mutex
	dir        string
	movies     []*reapMovie
	deletes    []string // "ratingKey/mediaID"
	refreshes  []string
	unexpected []string
	requests   int
	// hold, when set, keeps /library/sections waiting until it is closed.
	hold chan struct{}
	// playing lists the rating keys /status/sessions reports.
	playing []string
}

func (p *reapPlexFake) movie(rk string) *reapMovie {
	for _, m := range p.movies {
		if m.ratingKey == rk {
			return m
		}
	}
	return nil
}

func (m *reapMovie) json() map[string]any {
	media := []map[string]any{
		{"id": m.liveID, "Part": []map[string]any{{"id": m.liveID, "file": m.live, "size": 10}}},
	}
	if !m.gone {
		media = append(media, map[string]any{
			"id": m.staleID, "deletedAt": 1789454321,
			"Part": []map[string]any{{"id": m.staleID, "file": m.stale, "size": 5}},
		})
	}
	return map[string]any{
		"ratingKey": m.ratingKey, "type": "movie", "title": "Movie " + m.ratingKey, "year": 2026,
		"guid":  "plex://movie/" + m.ratingKey,
		"Guid":  []map[string]any{{"id": "tmdb://" + strconv.Itoa(m.tmdb)}},
		"Media": media,
	}
}

func (p *reapPlexFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	p.requests++
	hold := p.hold
	p.mu.Unlock()
	if r.Header.Get("X-Plex-Token") != "tok" {
		p.mu.Lock()
		p.unexpected = append(p.unexpected, "no token: "+r.Method+" "+r.URL.String())
		p.mu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	path := r.URL.Path
	if hold != nil && r.Method == http.MethodGet && path == "/library/sections" {
		<-hold
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	write := func(v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	switch {
	case r.Method == http.MethodGet && path == "/library/sections":
		write(map[string]any{"MediaContainer": map[string]any{"Directory": []map[string]any{
			{"key": "36", "type": "movie", "title": "Movies", "Location": []map[string]any{{"id": 67, "path": p.dir}}},
		}}})
	case r.Method == http.MethodGet && path == "/library/sections/36/all":
		var md []any
		for _, m := range p.movies {
			md = append(md, m.json())
		}
		write(map[string]any{"MediaContainer": map[string]any{"size": len(md), "totalSize": len(md), "Metadata": md}})
	case r.Method == http.MethodGet && path == "/library/sections/36/refresh":
		p.refreshes = append(p.refreshes, r.URL.Query().Get("path"))
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/library/metadata/") && p.movie(strings.TrimPrefix(path, "/library/metadata/")) != nil:
		m := p.movie(strings.TrimPrefix(path, "/library/metadata/"))
		write(map[string]any{"MediaContainer": map[string]any{"Metadata": []any{m.json()}}})
	case r.Method == http.MethodGet && path == "/status/sessions":
		var md []any
		for _, rk := range p.playing {
			md = append(md, map[string]any{"ratingKey": rk, "type": "movie"})
		}
		write(map[string]any{"MediaContainer": map[string]any{"Metadata": md}})
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/library/metadata/"):
		rest := strings.TrimPrefix(path, "/library/metadata/")
		rk, id, ok := strings.Cut(rest, "/media/")
		m := p.movie(rk)
		if !ok || m == nil {
			p.unexpected = append(p.unexpected, r.Method+" "+r.URL.String())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		p.deletes = append(p.deletes, rk+"/"+id)
		if id == strconv.FormatInt(m.staleID, 10) {
			m.gone = true
		}
	default:
		p.unexpected = append(p.unexpected, r.Method+" "+r.URL.String())
		w.WriteHeader(http.StatusNotFound)
	}
}

func (p *reapPlexFake) snapshot() (deletes, refreshes, unexpected []string, requests int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.deletes), slices.Clone(p.refreshes), slices.Clone(p.unexpected), p.requests
}

// plexReapFixture is a manager whose Plex points at reapPlexFake and whose
// one Radarr owns every movie, with three reapable movies: 100, 200, 300.
type plexReapFixture struct {
	mgr    *manager.Manager
	server *Server
	plex   *reapPlexFake
	// radarrWrites are the Radarr calls that were not GETs.
	radarrMu     sync.Mutex
	radarrWrites []string
}

func newPlexReapFixture(t *testing.T) *plexReapFixture {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	dir := t.TempDir()
	fp := &reapPlexFake{dir: dir}
	for i, rk := range []string{"100", "200", "300"} {
		folder := filepath.Join(dir, fmt.Sprintf("Movie %s (2026)", rk))
		if err := os.MkdirAll(folder, 0o755); err != nil {
			t.Fatal(err)
		}
		m := &reapMovie{
			ratingKey: rk, tmdb: 50 + i, folder: folder,
			live:   filepath.Join(folder, "Movie [Bluray-1080p].mkv"),
			stale:  filepath.Join(folder, "Movie [WEBDL-1080p].mkv"),
			liveID: int64(1000 + i), staleID: int64(2000 + i),
		}
		if err := os.WriteFile(m.live, []byte("live"), 0o644); err != nil {
			t.Fatal(err)
		}
		fp.movies = append(fp.movies, m)
	}
	plexSrv := httptest.NewServer(fp)
	t.Cleanup(plexSrv.Close)

	f := &plexReapFixture{plex: fp}
	radarr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			f.radarrMu.Lock()
			f.radarrWrites = append(f.radarrWrites, r.Method+" "+r.URL.String())
			f.radarrMu.Unlock()
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		byTmdb := func(id int) *reapMovie {
			for _, m := range fp.movies {
				if m.tmdb == id {
					return m
				}
			}
			return nil
		}
		switch r.URL.Path {
		case "/api/v3/movie":
			var out []map[string]any
			if q := r.URL.Query().Get("tmdbId"); q != "" {
				id, _ := strconv.Atoi(q)
				if m := byTmdb(id); m != nil {
					out = append(out, map[string]any{"id": m.tmdb, "title": "Movie " + m.ratingKey, "path": m.folder, "movieFile": map[string]any{"path": m.live}})
				}
			}
			if out == nil {
				out = []map[string]any{}
			}
			_ = json.NewEncoder(w).Encode(out)
		case "/api/v3/moviefile":
			id, _ := strconv.Atoi(r.URL.Query().Get("movieId"))
			out := []map[string]any{}
			if m := byTmdb(id); m != nil {
				out = append(out, map[string]any{"path": m.live})
			}
			_ = json.NewEncoder(w).Encode(out)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(radarr.Close)

	config.Get().Plex = config.PlexConfig{URL: plexSrv.URL + "/", Token: "tok", ReapMode: config.PlexReapDryRun}
	f.mgr = newTestManager(t)
	f.mgr.Arr().AddOrUpdate(arr.New("radarr", radarr.URL, "key", false, nil, "", "manual"))
	f.server = &Server{logger: zerolog.Nop(), manager: f.mgr}
	return f
}

func (f *plexReapFixture) post(t *testing.T, h http.HandlerFunc, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(http.MethodPost, path, nil)
	} else {
		req = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	}
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec
}

// wait polls the reaper until neither a scan nor an apply is running.
func (f *plexReapFixture) wait(t *testing.T) manager.PlexReapStatus {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st := f.mgr.PlexReaper().Status()
		if !st.Scan.Running && !st.Scan.Applying {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("reaper still busy: %+v", st.Scan)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (f *plexReapFixture) scan(t *testing.T) manager.PlexReapStatus {
	t.Helper()
	if rec := f.post(t, f.server.handlePlexReapScan, "/api/plex/reap/scan", ""); rec.Code != http.StatusAccepted {
		t.Fatalf("scan: status %d (%s)", rec.Code, rec.Body.String())
	}
	st := f.wait(t)
	if st.Scan.Error != "" {
		t.Fatalf("scan error: %s", st.Scan.Error)
	}
	return st
}

func candidateStatus(st manager.PlexReapStatus) map[string]string {
	out := map[string]string{}
	for _, c := range st.Scan.Candidates {
		out[c.RatingKey] = c.Status + "/" + c.Reason
	}
	return out
}

// In dry_run an apply still removes the chosen old versions (it is the
// user's explicit action), re-checks every guard against fresh data and
// leaves every other item, the live versions, the disk and Radarr alone.
func TestPlexReapApplyRemovesOnlyChosenStaleVersions(t *testing.T) {
	f := newPlexReapFixture(t)
	st := f.scan(t)
	if st.Mode != config.PlexReapDryRun {
		t.Fatalf("mode = %q, want dry_run", st.Mode)
	}
	want := map[string]string{"100": "reapable/", "200": "reapable/", "300": "reapable/"}
	if got := candidateStatus(st); !maps.Equal(got, want) {
		t.Fatalf("scan candidates = %v, want %v", got, want)
	}
	if d, _, _, _ := f.plex.snapshot(); len(d) != 0 {
		t.Fatalf("scan deleted %v", d)
	}

	// 200's old file comes back between scan and apply: the apply must
	// re-check the disk and leave it.
	m200 := f.plex.movie("200")
	if err := os.WriteFile(m200.stale, []byte("back"), 0o644); err != nil {
		t.Fatal(err)
	}

	rec := f.post(t, f.server.handlePlexReapApply, "/api/plex/reap/apply", `{"rating_keys":["100","200"]}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("apply: status %d (%s)", rec.Code, rec.Body.String())
	}
	st = f.wait(t)
	res := st.Scan.Applied
	if res == nil || res.Reaped != 1 || res.Skipped != 1 || res.Failed != 0 {
		t.Fatalf("applied = %+v, want 1 reaped, 1 skipped", res)
	}
	deletes, refreshes, unexpected, _ := f.plex.snapshot()
	if !slices.Equal(deletes, []string{"100/2000"}) {
		t.Fatalf("plex deletes = %v, want only 100's old version (100/2000)", deletes)
	}
	want = map[string]string{"100": "reaped/", "200": "skipped/old_file_still_on_disk", "300": "reapable/"}
	if got := candidateStatus(st); !maps.Equal(got, want) {
		t.Fatalf("candidates after apply = %v, want %v", got, want)
	}

	// An empty body means every reapable candidate: only 300 is left.
	rec = f.post(t, f.server.handlePlexReapApply, "/api/plex/reap/apply", "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("apply all: status %d (%s)", rec.Code, rec.Body.String())
	}
	st = f.wait(t)
	if res := st.Scan.Applied; res == nil || res.Reaped != 1 || res.Skipped != 0 || res.Failed != 0 {
		t.Fatalf("apply all = %+v, want 1 reaped", res)
	}
	deletes, refreshes, unexpected, _ = f.plex.snapshot()
	if !slices.Equal(deletes, []string{"100/2000", "300/2002"}) {
		t.Fatalf("plex deletes = %v, want 100/2000 then 300/2002", deletes)
	}

	// Nothing outside the targets changed.
	if len(refreshes) != 0 || len(unexpected) != 0 {
		t.Fatalf("plex refreshes=%v unexpected=%v, want none", refreshes, unexpected)
	}
	f.plex.mu.Lock()
	gone200 := m200.gone
	f.plex.mu.Unlock()
	if gone200 {
		t.Fatal("200's old version was removed")
	}
	for _, m := range f.plex.movies {
		if _, err := os.Stat(m.live); err != nil {
			t.Fatalf("live file of %s: %v", m.ratingKey, err)
		}
	}
	if _, err := os.Stat(m200.stale); err != nil {
		t.Fatalf("200's old file: %v", err)
	}
	f.radarrMu.Lock()
	writes := slices.Clone(f.radarrWrites)
	f.radarrMu.Unlock()
	if len(writes) != 0 {
		t.Fatalf("radarr writes = %v, want none", writes)
	}
	if len(st.Pending) != 0 {
		t.Fatalf("pending jobs = %+v, want none", st.Pending)
	}
}

// Without a Plex URL the apply is refused before the reaper is asked, and
// Plex hears nothing.
func TestPlexReapApplyRefusedWithoutPlex(t *testing.T) {
	f := newPlexReapFixture(t)
	config.Get().Plex.URL = ""
	rec := f.post(t, f.server.handlePlexReapApply, "/api/plex/reap/apply", `{"rating_keys":["100"]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d (%s), want 400", rec.Code, rec.Body.String())
	}
	st := f.wait(t)
	if st.Scan.Applied != nil {
		t.Fatalf("an apply ran: %+v", st.Scan.Applied)
	}
	if _, _, _, n := f.plex.snapshot(); n != 0 {
		t.Fatalf("plex got %d requests, want 0", n)
	}
}

// A body that is not JSON is refused and nothing is removed (it must not
// fall back to "every reapable one").
func TestPlexReapApplyRefusesBadBody(t *testing.T) {
	f := newPlexReapFixture(t)
	f.scan(t)
	rec := f.post(t, f.server.handlePlexReapApply, "/api/plex/reap/apply", `{"rating_keys":`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d (%s), want 400", rec.Code, rec.Body.String())
	}
	st := f.wait(t)
	if st.Scan.Applied != nil {
		t.Fatalf("an apply ran: %+v", st.Scan.Applied)
	}
	if d, _, _, _ := f.plex.snapshot(); len(d) != 0 {
		t.Fatalf("plex deletes = %v, want none", d)
	}
}

// While a scan runs the apply is refused with 409 and nothing is removed.
func TestPlexReapApplyRefusedWhileScanning(t *testing.T) {
	f := newPlexReapFixture(t)
	f.scan(t) // candidates to act on, were the apply let through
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
		t.Fatalf("scan: status %d", rec.Code)
	}
	rec := f.post(t, f.server.handlePlexReapApply, "/api/plex/reap/apply", `{"rating_keys":["100"]}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d (%s), want 409", rec.Code, rec.Body.String())
	}
	release()
	st := f.wait(t)
	if st.Scan.Applied != nil {
		t.Fatalf("an apply ran: %+v", st.Scan.Applied)
	}
	if d, _, _, _ := f.plex.snapshot(); len(d) != 0 {
		t.Fatalf("plex deletes = %v, want none", d)
	}
}

// The apply is refused with 409 and nothing is removed while the post-restore
// hold is on, or when the safety snapshot fails and is set to refuse. A held
// request takes no snapshot; an allowed one takes one.
func TestPlexReapApplyHoldAndSafetySnapshot(t *testing.T) {
	cases := []struct {
		name          string
		hold, refused bool
		code          int
		body          string
		preActions    []string
	}{
		{name: "post-restore hold", hold: true, code: http.StatusConflict, body: "post-restore hold"},
		{name: "snapshot refused", refused: true, code: http.StatusConflict, body: "safety snapshot",
			preActions: []string{backup.ActionPlexReapApply}},
		{name: "allowed", code: http.StatusAccepted, preActions: []string{backup.ActionPlexReapApply}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newPlexReapFixture(t)
			fake := backuptest.NewService()
			if tc.refused {
				fake.PreActionFn = func(context.Context, string) (string, error) {
					return "", fmt.Errorf("%w: disk full", backup.ErrPreActionRefused)
				}
			}
			f.mgr.SetBackup(fake)
			f.scan(t) // candidates to act on, were the apply let through
			if tc.hold {
				hold := filepath.Join(config.GetMainPath(), backup.PostRestoreHoldFile)
				if err := os.WriteFile(hold, []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			rec := f.post(t, f.server.handlePlexReapApply, "/api/plex/reap/apply", `{"rating_keys":["100"]}`)
			if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.body) {
				t.Errorf("apply = %d %s, want %d containing %q", rec.Code, rec.Body.String(), tc.code, tc.body)
			}
			st := f.wait(t)
			if got := fake.PreActions(); !slices.Equal(got, tc.preActions) {
				t.Errorf("pre-actions = %v, want %v", got, tc.preActions)
			}
			deletes, _, _, _ := f.plex.snapshot()
			if tc.code == http.StatusAccepted {
				if !slices.Equal(deletes, []string{"100/2000"}) {
					t.Errorf("plex deletes = %v, want [100/2000]", deletes)
				}
				return
			}
			if st.Scan.Applied != nil {
				t.Errorf("a refused apply ran: %+v", st.Scan.Applied)
			}
			if len(deletes) != 0 {
				t.Errorf("plex deletes = %v, want none", deletes)
			}
		})
	}
}
