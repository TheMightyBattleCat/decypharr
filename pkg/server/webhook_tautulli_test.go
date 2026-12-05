package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// lookupArr is a fake Arr that answers system/status as app and records the
// media-id lookups it serves. Like the real apps, Radarr has no series route
// and Sonarr no movie route.
type lookupArr struct {
	app string
	mu  sync.Mutex
	got []string
}

func (f *lookupArr) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.URL.Path == "/api/v3/system/status":
		_, _ = w.Write([]byte(`{"appName":"` + f.app + `"}`))
		return
	case r.URL.Path == "/api/v3/movie" && f.app == "Radarr":
		if id := r.URL.Query().Get("tmdbId"); id != "" {
			f.record("tmdbId=" + id)
		}
	case r.URL.Path == "/api/v3/series" && f.app == "Sonarr":
		if id := r.URL.Query().Get("tvdbId"); id != "" {
			f.record("tvdbId=" + id)
		}
	default:
		http.NotFound(w, r)
		return
	}
	_, _ = w.Write([]byte(`[]`))
}

func (f *lookupArr) record(s string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, s)
}

func (f *lookupArr) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	got := f.got
	f.got = nil
	return got
}

// A Tautulli tmdb_id is looked up only by Radarr and a tvdb_id only by
// Sonarr, whatever the Arrs are called; a bare media_id goes to the named Arr
// and is refused without one.
func TestTautulliAsksOnlyTheArrItsIDBelongsTo(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	radarr, sonarr := &lookupArr{app: "Radarr"}, &lookupArr{app: "Sonarr"}
	radarrSrv, sonarrSrv := httptest.NewServer(radarr), httptest.NewServer(sonarr)
	t.Cleanup(radarrSrv.Close)
	t.Cleanup(sonarrSrv.Close)
	// Neither name nor host says which app these are.
	if _, err := config.Update(func(c *config.Config) error {
		c.Arrs = []config.Arr{
			{Name: "films", Host: radarrSrv.URL, Token: "token"},
			{Name: "shows", Host: sonarrSrv.URL, Token: "token"},
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })
	if mgr.Repair() == nil {
		t.Fatal("setup: no repair service")
	}
	s := &Server{manager: mgr}

	idle := func() {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for mgr.Repair().Status().ActiveRun != nil {
			if time.Now().After(deadline) {
				t.Fatal("repair run still active")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	for _, c := range []struct {
		name, ids      string
		status         int
		radarr, sonarr []string
	}{
		{"tvdb_id", `"tvdb_id":"550"`, 200, nil, []string{"tvdbId=550"}},
		{"tmdb_id", `"tmdb_id":"550"`, 200, []string{"tmdbId=550"}, nil},
		{"blank tmdb_id", `"tmdb_id":" ","tvdb_id":"551"`, 200, nil, []string{"tvdbId=551"}},
		{"bare media_id", `"media_id":"550"`, 400, nil, nil},
		{"media_id for radarr", `"media_id":"550","arr":"films"`, 200, []string{"tmdbId=550"}, nil},
		{"media_id for sonarr", `"media_id":"550","arr":"shows"`, 200, nil, []string{"tvdbId=550"}},
		{"tvdb_id naming radarr", `"tvdb_id":"550","arr":"films"`, 400, nil, nil},
		{"tmdb_id naming sonarr", `"tmdb_id":"550","arr":"shows"`, 400, nil, nil},
	} {
		// The map order GetAll walks varies, so ask each more than once.
		for range 5 {
			rec := httptest.NewRecorder()
			s.handleTautulli(rec, httptest.NewRequest(http.MethodPost, "/webhooks/tautulli",
				strings.NewReader(`{"topic":"tautulli","fix":true,`+c.ids+`}`)))
			idle()
			gotR, gotS := radarr.take(), sonarr.take()
			if rec.Code != c.status || !slices.Equal(gotR, c.radarr) || !slices.Equal(gotS, c.sonarr) {
				t.Errorf("%s: status %d (%q), radarr asked %v, sonarr asked %v; want %d, %v, %v",
					c.name, rec.Code, strings.TrimSpace(rec.Body.String()), gotR, gotS, c.status, c.radarr, c.sonarr)
				break
			}
		}
	}
}

// With Auto-repair off (check-only mode) a Tautulli fix=true only rechecks:
// the run is started with fix off and one warning says so, once. With
// Auto-repair on, fix=true is passed on as sent.
func TestTautulliFixFollowsAutoRepair(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	tautulliWarnedCheckOnly.Store(false)
	t.Cleanup(func() { tautulliWarnedCheckOnly.Store(false) })

	radarr := &lookupArr{app: "Radarr"}
	radarrSrv := httptest.NewServer(radarr)
	t.Cleanup(radarrSrv.Close)
	if _, err := config.Update(func(c *config.Config) error {
		c.Arrs = []config.Arr{{Name: "films", Host: radarrSrv.URL, Token: "token"}}
		c.Repair.AutoRepair = false
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })
	if mgr.Repair() == nil {
		t.Fatal("setup: no repair service")
	}
	var logs bytes.Buffer
	s := &Server{manager: mgr, logger: zerolog.New(zerolog.SyncWriter(&logs))}

	post := func() []map[string]any {
		t.Helper()
		logs.Reset()
		rec := httptest.NewRecorder()
		s.handleTautulli(rec, httptest.NewRequest(http.MethodPost, "/webhooks/tautulli",
			strings.NewReader(`{"topic":"tautulli","tmdb_id":"550","fix":true}`)))
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d (%q), want 200", rec.Code, strings.TrimSpace(rec.Body.String()))
		}
		deadline := time.Now().Add(30 * time.Second)
		for mgr.Repair().Status().ActiveRun != nil {
			if time.Now().After(deadline) {
				t.Fatal("repair run still active")
			}
			time.Sleep(10 * time.Millisecond)
		}
		var lines []map[string]any
		for _, l := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			var m map[string]any
			if json.Unmarshal([]byte(l), &m) == nil {
				lines = append(lines, m)
			}
		}
		return lines
	}
	check := func(name string, wantFix bool, wantWarns int) {
		t.Helper()
		lines := post()
		warns, fix, triggered := 0, false, false
		for _, m := range lines {
			msg, _ := m["message"].(string)
			if m["level"] == "warn" && strings.Contains(msg, "Auto-repair is off") {
				warns++
			}
			if msg == "Tautulli webhook: media recheck triggered" {
				triggered = true
				fix, _ = m["fix"].(bool)
			}
		}
		if !triggered || fix != wantFix || warns != wantWarns {
			t.Errorf("%s: triggered %v, fix %v, %d check-only warnings; want true, %v, %d",
				name, triggered, fix, warns, wantFix, wantWarns)
		}
	}

	check("auto_repair off, first call", false, 1)
	check("auto_repair off, second call", false, 0)
	if _, err := config.Update(func(c *config.Config) error { c.Repair.AutoRepair = true; return nil }); err != nil {
		t.Fatal(err)
	}
	check("auto_repair on", true, 0)
}
