package manager

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// fakePlexGate is a Plex server for the session gate: mode picks how
// /status/sessions answers, and it counts how many of those requests run at
// once.
type fakePlexGate struct {
	srv      *httptest.Server
	mode     string
	listed   string // the path "odd_playing" lists as playing
	release  chan struct{}
	sessions atomic.Int64
	inflight atomic.Int64
	maxIn    atomic.Int64
}

func newFakePlexGate(t *testing.T, mode, listed string) *fakePlexGate {
	f := &fakePlexGate{mode: mode, listed: listed, release: make(chan struct{})}
	hang := func(r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-f.release:
		}
	}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/library/metadata/") {
			if f.mode == "nofile_metahang" {
				hang(r)
			}
			fmt.Fprint(w, `{"MediaContainer":{"Metadata":[]}}`)
			return
		}
		if r.URL.Path != "/status/sessions" {
			http.NotFound(w, r)
			return
		}
		f.sessions.Add(1)
		n := f.inflight.Add(1)
		defer f.inflight.Add(-1)
		for {
			m := f.maxIn.Load()
			if n <= m || f.maxIn.CompareAndSwap(m, n) {
				break
			}
		}
		switch f.mode {
		case "empty":
			fmt.Fprint(w, `{"MediaContainer":{"size":0}}`)
		case "hang":
			hang(r)
		case "500":
			w.WriteHeader(http.StatusInternalServerError)
		case "html":
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, "<html><body>Plex is starting</body></html>")
		case "badjson":
			fmt.Fprint(w, `{"MediaContainer":{"Metadata":{"oops":1}}}`)
		case "nofile_metahang":
			fmt.Fprint(w, `{"MediaContainer":{"Metadata":[{"ratingKey":"42","Player":{"state":"playing"},"Media":[{"Part":[{}]}]},{"ratingKey":43,"Player":{"state":"playing"},"Media":[]}]}}`)
		case "odd_playing":
			fmt.Fprintf(w, `{"MediaContainer":{"size":"1","Metadata":[{"ratingKey":123,"viewOffset":"abc","duration":null,"Player":{"state":"playing"},"Media":[{"Part":[{"file":%q}]}]}]}}`, f.listed)
		}
	}))
	// Unblock hanging handlers first, or Close waits for them.
	t.Cleanup(func() {
		close(f.release)
		f.srv.Close()
	})
	return f
}

func withPlexGate(t *testing.T, url string, ttl time.Duration) *config.Config {
	t.Helper()
	cfg := config.Get()
	prev, prevMount := cfg.Plex, cfg.Mount.MountPath
	t.Cleanup(func() { cfg.Plex, cfg.Mount.MountPath = prev, prevMount })
	cfg.Plex.URL, cfg.Plex.Token, cfg.Plex.SessionCacheTTL = url, "tok", ttl
	cfg.Mount.MountPath = "/mnt"
	return cfg
}

func (p *Precache) hasTriggered(key string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.triggered[key]
	return ok
}

// Observe runs inside every playback read that reaches Stream. Its Plex gate
// must answer from the cached session list and never wait on Plex: a hung,
// failing or garbled Plex stalls no read, the session list is fetched by one
// request at a time, a "don't know" starts no burst and claims no mark, and
// a session list listing the file opens the gate once its fetch has landed.
func TestObservePlexGateNeverWaitsOnPlex(t *testing.T) {
	for _, mode := range []string{"hang", "500", "html", "badjson", "nofile_metahang", "empty", "odd_playing"} {
		t.Run(mode, func(t *testing.T) {
			config.SetConfigPath(t.TempDir())
			withPrecacheReadAhead(t)
			entry := &storage.Entry{InfoHash: "h", Name: "Film.2020"}
			cfg := withPlexGate(t, "", 100*time.Millisecond)
			m := &Manager{config: cfg}
			plex := newFakePlexGate(t, mode, filepath.Join(m.GetTorrentMountPath(entry), "film.mkv"))
			cfg.Plex.URL = plex.srv.URL
			p := NewPrecache(m)
			// No burst starts, so a claimed mark stays to be looked at: a
			// read-ahead that cannot run gives it back.
			p.stopping = true
			const key = "h:film.mkv"
			const size = 1000

			var wg sync.WaitGroup
			var mu sync.Mutex
			var slowest time.Duration
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					st := time.Now()
					p.Observe(entry, "film.mkv", int64(300+i*50), size)
					d := time.Since(st)
					mu.Lock()
					slowest = max(slowest, d)
					mu.Unlock()
				}(i)
			}
			wg.Wait()
			if slowest > 100*time.Millisecond {
				t.Fatalf("Plex %s: a playback read waited %s on the session gate, want under 100 ms", mode, slowest.Round(time.Millisecond))
			}
			if mode != "odd_playing" && p.hasTriggered(key) {
				t.Fatalf("Plex %s: a read the gate could not confirm claimed the trigger", mode)
			}

			// Let the first fetch land (a hang never does), then read again
			// through the next TTL so more refreshes are started.
			time.Sleep(700 * time.Millisecond)
			for i := 0; i < 4; i++ {
				st := time.Now()
				p.Observe(entry, "film.mkv", 500, size)
				if d := time.Since(st); d > 100*time.Millisecond {
					t.Fatalf("Plex %s: a later read waited %s, want under 100 ms", mode, d.Round(time.Millisecond))
				}
				time.Sleep(150 * time.Millisecond)
			}

			if n := plex.maxIn.Load(); n > 1 {
				t.Fatalf("Plex %s: %d session fetches ran at once, want at most one", mode, n)
			}
			if n := plex.sessions.Load(); n < 1 {
				t.Fatalf("Plex %s: the session list was never fetched", mode)
			}
			switch mode {
			case "odd_playing":
				if !p.hasTriggered(key) {
					t.Fatal("odd but valid JSON listing the file as playing did not open the gate once fetched")
				}
			default:
				if p.hasTriggered(key) {
					t.Fatalf("Plex %s: a burst started though Plex did not list the file", mode)
				}
			}
		})
	}
}

// A read below the threshold, near the end, or of a file already burst and
// walked could start nothing, so it never asks Plex.
func TestObserveCheapChecksBeforePlexGate(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	withPrecacheReadAhead(t)
	plex := newFakePlexGate(t, "empty", "")
	withPlexGate(t, plex.srv.URL, time.Millisecond)
	p := NewPrecache(&Manager{config: config.Get()})
	entry := &storage.Entry{InfoHash: "h", Name: "Film.2020"}
	p.triggered["h:done.mkv"] = time.Now()
	p.walked["h:done.mkv"] = time.Now()

	p.Observe(entry, "film.mkv", 50, 1000)  // below the 10% threshold
	p.Observe(entry, "film.mkv", 990, 1000) // near the end
	p.Observe(entry, "done.mkv", 500, 1000) // burst and walked already
	time.Sleep(100 * time.Millisecond)
	if n := plex.sessions.Load(); n != 0 {
		t.Fatalf("reads that could start nothing asked Plex %d times, want 0", n)
	}

	p.Observe(entry, "film.mkv", 500, 1000)
	deadline := time.Now().Add(2 * time.Second)
	for plex.sessions.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if plex.sessions.Load() == 0 {
		t.Fatal("a read that could start a burst never asked Plex")
	}
}
