package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// quietPrecache builds a Precache inside a synctest bubble with its loggers
// silenced: the first write through logger.New starts the log file's
// background goroutine, which would then belong to the bubble and never end.
// Stop runs at cleanup, inside the bubble, so a test that fails part-way
// leaves no goroutine behind.
func quietPrecache(t *testing.T, m *Manager) *Precache {
	p := NewPrecache(m)
	p.logger = zerolog.Nop()
	p.plexChecker.logger = zerolog.Nop()
	t.Cleanup(p.Stop)
	return p
}

// rewarmCalls records what rewarmDue's seams were asked, from the loop's
// goroutine.
type rewarmCalls struct {
	mu      sync.Mutex
	lookups []int
	bursts  []int
}

func (c *rewarmCalls) counts() (lookups, bursts int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.lookups), len(c.bursts)
}

// rewarmLoopPrecache is a started Precache holding one re-grabbed episode
// (S04E03, old entry "old") whose replacement Sonarr already serves from
// entry "new", plus an unrelated readiness row.
func rewarmLoopPrecache(t *testing.T) (*Precache, *rewarmCalls) {
	p := quietPrecache(t, &Manager{})
	ref := walkIdentity{arr: &arr.Arr{Name: "sonarr"}, seriesName: "Show", seriesId: 7, seasonNumber: 4, episodeNumber: 3}
	p.storeReadiness(EpisodeReadiness{InfoHash: "old", Filename: "e03.mkv", SegmentsPending: 5})
	p.storeReadiness(EpisodeReadiness{InfoHash: "other", Filename: "x.mkv", Clean: true})
	p.addRewarm(ref, "old", "old:e03.mkv")

	calls := &rewarmCalls{}
	p.rewarmLookup = func(_ context.Context, r walkIdentity) (arr.NextEpisodeInfo, bool, error) {
		calls.mu.Lock()
		calls.lookups = append(calls.lookups, r.episodeNumber)
		calls.mu.Unlock()
		return arr.NextEpisodeInfo{EpisodeNumber: r.episodeNumber, HasFile: true, Path: "/lib/e03.mkv"}, true, nil
	}
	p.rewarmResolve = func(arr.NextEpisodeInfo) (*storage.Entry, string, bool) {
		return &storage.Entry{InfoHash: "new", Name: "Show.S04E03"}, "e03.mkv", true
	}
	p.rewarmBurst = func(_ context.Context, r walkIdentity, _ arr.NextEpisodeInfo) episodeStep {
		calls.mu.Lock()
		calls.bursts = append(calls.bursts, r.episodeNumber)
		calls.mu.Unlock()
		return stepBurst
	}
	p.Start(t.Context())
	return p, calls
}

func (p *Precache) readinessRow(key string) (EpisodeReadiness, bool) {
	p.readinessMu.Lock()
	defer p.readinessMu.Unlock()
	r, ok := p.readiness[key]
	return r, ok
}

func (p *Precache) rewarmCount() int {
	p.rewarmMu.Lock()
	defer p.rewarmMu.Unlock()
	return len(p.rewarm)
}

// The rewarm loop warms a re-grabbed episode's replacement on its own
// 2-minute tick, not before: one lookup, one burst, the old readiness row
// dropped and the target forgotten; another release's row is left alone,
// and later ticks ask nothing more. Stop ends the loop.
func TestRewarmLoopWarmsReplacementOnItsTick(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	withPrecacheReadAhead(t)
	synctest.Test(t, func(t *testing.T) {
		p, calls := rewarmLoopPrecache(t)

		time.Sleep(precacheRewarmInterval - time.Second)
		synctest.Wait()
		if l, b := calls.counts(); l != 0 || b != 0 {
			t.Fatalf("before the first tick: %d lookups, %d bursts; want none", l, b)
		}

		time.Sleep(time.Second)
		synctest.Wait()
		calls.mu.Lock()
		lookups, bursts := append([]int(nil), calls.lookups...), append([]int(nil), calls.bursts...)
		calls.mu.Unlock()
		if len(lookups) != 1 || len(bursts) != 1 || bursts[0] != 3 {
			t.Fatalf("at the tick: lookups %v, bursts %v; want one of episode 3 each", lookups, bursts)
		}
		if n := p.rewarmCount(); n != 0 {
			t.Fatalf("rewarm targets after the burst = %d, want 0", n)
		}
		if r, ok := p.readinessRow("old:e03.mkv"); ok {
			t.Fatalf("old readiness row kept: %+v", r)
		}
		if r, ok := p.readinessRow("other:x.mkv"); !ok || !r.Clean {
			t.Fatalf("another release's row = %+v, %v; want it left clean", r, ok)
		}

		time.Sleep(3 * precacheRewarmInterval)
		synctest.Wait()
		if l, b := calls.counts(); l != 1 || b != 1 {
			t.Fatalf("after later ticks: %d lookups, %d bursts; want still 1 and 1", l, b)
		}
		p.Stop()
	})
}

// While the pre-cache is paused the loop's tick asks Sonarr nothing and
// keeps the target; the first tick after resuming warms it. A tick after
// Stop does nothing.
func TestRewarmLoopHoldsWhilePaused(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	withPrecacheReadAhead(t)
	synctest.Test(t, func(t *testing.T) {
		p, calls := rewarmLoopPrecache(t)
		p.SetPaused(true)

		time.Sleep(precacheRewarmInterval + time.Second)
		synctest.Wait()
		if l, b := calls.counts(); l != 0 || b != 0 {
			t.Fatalf("paused tick: %d lookups, %d bursts; want none", l, b)
		}
		if n := p.rewarmCount(); n != 1 {
			t.Fatalf("rewarm targets while paused = %d, want 1 kept", n)
		}
		if _, ok := p.readinessRow("old:e03.mkv"); !ok {
			t.Fatal("old readiness row dropped while paused")
		}

		p.SetPaused(false)
		time.Sleep(precacheRewarmInterval)
		synctest.Wait()
		if l, b := calls.counts(); l != 1 || b != 1 {
			t.Fatalf("first tick after resuming: %d lookups, %d bursts; want 1 and 1", l, b)
		}

		// A new target after Stop is never looked at.
		p.Stop()
		p.addRewarm(walkIdentity{arr: &arr.Arr{Name: "sonarr"}, seriesId: 7, seasonNumber: 4, episodeNumber: 5}, "old5", "old5:e05.mkv")
		time.Sleep(2 * precacheRewarmInterval)
		synctest.Wait()
		if l, b := calls.counts(); l != 1 || b != 1 {
			t.Fatalf("after Stop: %d lookups, %d bursts; want still 1 and 1", l, b)
		}
	})
}

// fakePlexSessions answers /status/sessions in memory (no socket, so the
// synctest bubble's clock can advance) with the sessions set on it.
type fakePlexSessions struct {
	mu       sync.Mutex
	sessions []map[string]any
	requests atomic.Int32
}

func (f *fakePlexSessions) playing(path string, viewOffset, duration int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessions = append(f.sessions, map[string]any{
		"ratingKey": "1", "viewOffset": viewOffset, "duration": duration,
		"Player": map[string]any{"state": "playing"},
		"Media":  []any{map[string]any{"Part": []any{map[string]any{"file": path}}}},
	})
}

func (f *fakePlexSessions) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path != "/status/sessions" {
		return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(bytes.NewReader(nil)), Request: r}, nil
	}
	f.requests.Add(1)
	f.mu.Lock()
	body, _ := json.Marshal(map[string]any{"MediaContainer": map[string]any{"Metadata": f.sessions}})
	f.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(bytes.NewReader(body)), Request: r}, nil
}

// progressLoopEnv is a Precache over four stored episodes with a Plex that
// lists each as playing: e1 at 60% and e2 at 70% (inside the 50-98%
// window), e3 at 20% and e4 at 99% (outside it). e2, e3 and e4 are already
// burst-cached (triggered), so a tick that reaches them goes through the
// played-file seam; e1 is not, so a tick starts its read-ahead, which hands
// the claim back at once because there is no Usenet client.
type progressLoopEnv struct {
	p      *Precache
	plex   *fakePlexSessions
	keys   map[string]string // episode -> "infoHash:filename"
	sizes  map[string]int64
	mu     sync.Mutex
	played []string // "filename@from"
}

func (e *progressLoopEnv) playedList() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.played...)
}

func (e *progressLoopEnv) triggered(ep string) (triggered, walked bool) {
	e.p.mu.Lock()
	defer e.p.mu.Unlock()
	_, triggered = e.p.triggered[e.keys[ep]]
	_, walked = e.p.walked[e.keys[ep]]
	return
}

// setupProgressLoop sets the live config and stores the entries; call it
// outside the bubble. start (inside the bubble) builds and starts the
// Precache.
func setupProgressLoop(t *testing.T) (cfg *config.Config, store *storage.Storage, entries map[string]*storage.Entry) {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	withPrecacheReadAhead(t)
	cfg = config.Get()
	oldPlex, oldPrecache, oldMount := cfg.Plex, cfg.Precache, cfg.Mount.MountPath
	t.Cleanup(func() {
		live := config.Get()
		live.Plex, live.Precache, live.Mount.MountPath = oldPlex, oldPrecache, oldMount
	})
	cfg.Plex = config.PlexConfig{URL: "http://plex.invalid:32400", Token: "plex-token"}
	cfg.Precache.PrecacheThresholdPercent = 50
	cfg.Mount.MountPath = t.TempDir()

	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	entries = map[string]*storage.Entry{}
	for i, ep := range []string{"e1", "e2", "e3", "e4"} {
		hash := "hash-" + ep
		name := "Show.S01" + ep
		file := ep + ".mkv"
		size := int64(1000 * (i + 1))
		e := &storage.Entry{InfoHash: hash, Name: name, Protocol: config.ProtocolNZB,
			Files: map[string]*storage.File{file: {Name: file, InfoHash: hash, Size: size, AddedOn: time.Now()}}}
		if err := store.AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
		entries[ep] = e
	}
	return cfg, store, entries
}

func startProgressLoop(t *testing.T, cfg *config.Config, store *storage.Storage, entries map[string]*storage.Entry) *progressLoopEnv {
	e := &progressLoopEnv{plex: &fakePlexSessions{}, keys: map[string]string{}, sizes: map[string]int64{}}
	e.p = quietPrecache(t, &Manager{storage: store, config: cfg})
	e.p.plexChecker.client = &http.Client{Transport: e.plex, Timeout: plexSessionFetchTimeout}
	e.p.playedBurst = func(entry *storage.Entry, filename string, from int64) {
		e.mu.Lock()
		e.played = append(e.played, filename+"@"+strconv.FormatInt(from, 10))
		e.mu.Unlock()
	}
	pct := map[string]int64{"e1": 60, "e2": 70, "e3": 20, "e4": 99}
	for _, ep := range []string{"e1", "e2", "e3", "e4"} {
		entry := entries[ep]
		file := ep + ".mkv"
		e.keys[ep] = entry.InfoHash + ":" + file
		e.sizes[ep] = entry.Files[file].Size
		path := filepath.Join(cfg.Mount.MountPath, EntryAllFolder, entry.GetFolder(), file)
		e.plex.playing(path, pct[ep]*60_000, 100*60_000)
		if ep != "e1" {
			e.p.tryMarkTriggered(e.keys[ep])
		}
	}
	e.p.Start(t.Context())
	return e
}

// The progress loop polls Plex on its own 15-second tick, not before, and
// acts on each playing session by its progress: a file inside the
// threshold-98% window that is not burst-cached yet starts a read-ahead; one
// already burst-cached has its walk moved on once, from the playhead's byte
// offset; files outside the window are left alone. The next tick polls
// again but does not move the same walk twice.
func TestProgressTriggerLoopActsOnPlexProgressByTick(t *testing.T) {
	cfg, store, entries := setupProgressLoop(t)
	synctest.Test(t, func(t *testing.T) {
		e := startProgressLoop(t, cfg, store, entries)

		time.Sleep(precacheProgressPollInterval - time.Second)
		synctest.Wait()
		if n := e.plex.requests.Load(); n != 0 {
			t.Fatalf("Plex polled %d times before the first tick", n)
		}
		if got := e.playedList(); len(got) != 0 {
			t.Fatalf("played-file walks before the first tick: %v", got)
		}
		if trig, _ := e.triggered("e1"); trig {
			t.Fatal("e1 claimed before the first tick")
		}

		time.Sleep(time.Second)
		synctest.Wait()
		if n := e.plex.requests.Load(); n != 1 {
			t.Fatalf("Plex polls at the first tick = %d, want 1", n)
		}
		want := "e2.mkv@" + strconv.FormatInt(e.sizes["e2"]*70/100, 10)
		if got := e.playedList(); len(got) != 1 || got[0] != want {
			t.Fatalf("played-file walks = %v, want [%s]", got, want)
		}
		// e1's read-ahead ran and, with no Usenet client, gave its claim back.
		if trig, walked := e.triggered("e1"); trig || walked {
			t.Fatalf("e1 after its read-ahead: triggered %v, walked %v; want the claim handed back", trig, walked)
		}
		if trig, walked := e.triggered("e2"); !trig || !walked {
			t.Fatalf("e2: triggered %v, walked %v; want both", trig, walked)
		}
		for _, ep := range []string{"e3", "e4"} {
			if trig, walked := e.triggered(ep); !trig || walked {
				t.Fatalf("%s outside the window: triggered %v, walked %v; want left as it was", ep, trig, walked)
			}
		}

		time.Sleep(precacheProgressPollInterval)
		synctest.Wait()
		if n := e.plex.requests.Load(); n != 2 {
			t.Fatalf("Plex polls at the second tick = %d, want 2", n)
		}
		if got := e.playedList(); len(got) != 1 {
			t.Fatalf("played-file walks after the second tick = %v, want still 1", got)
		}
		e.p.Stop()
	})
}

// While the pre-cache is paused the tick does not even ask Plex; after
// Stop no tick runs at all.
func TestProgressTriggerLoopIdleWhilePausedAndAfterStop(t *testing.T) {
	cfg, store, entries := setupProgressLoop(t)
	synctest.Test(t, func(t *testing.T) {
		e := startProgressLoop(t, cfg, store, entries)
		e.p.SetPaused(true)

		time.Sleep(2*precacheProgressPollInterval + time.Second)
		synctest.Wait()
		if n := e.plex.requests.Load(); n != 0 {
			t.Fatalf("Plex polled %d times while paused", n)
		}
		if got := e.playedList(); len(got) != 0 {
			t.Fatalf("played-file walks while paused: %v", got)
		}
		if trig, walked := e.triggered("e2"); !trig || walked {
			t.Fatalf("e2 while paused: triggered %v, walked %v; want untouched", trig, walked)
		}

		e.p.SetPaused(false)
		e.p.Stop()
		time.Sleep(2 * precacheProgressPollInterval)
		synctest.Wait()
		if n := e.plex.requests.Load(); n != 0 {
			t.Fatalf("Plex polled %d times after Stop", n)
		}
	})
}

// A PAR2 pass that settles a still-damaged readiness row returns at once
// and persists the repaired segments in the background, after the
// re-forget delay: the file stays marked in flight (so cache cleanup leaves
// it alone) until then, and is released straight away when the service
// stops during the wait.
func TestOnPar2RepairedPersistsInTheBackgroundAfterTheDelay(t *testing.T) {
	for _, stop := range []bool{false, true} {
		name := map[bool]string{false: "delay runs out", true: "stopped during the delay"}[stop]
		t.Run(name, func(t *testing.T) {
			m, _ := newTestManagerForReap(t)
			if err := m.storage.AddOrUpdate(&storage.Entry{
				InfoHash: "h1", Name: "Show.S01E02", Protocol: config.ProtocolNZB,
				Files: map[string]*storage.File{"e02.mkv": {Name: "e02.mkv", InfoHash: "h1", Size: 100, AddedOn: time.Now()}},
			}); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				p := quietPrecache(t, m)
				p.storeReadiness(EpisodeReadiness{InfoHash: "h1", Filename: "e02.mkv", SegmentsPending: 3})

				before := time.Now()
				p.OnPar2Repaired("h1")
				if !time.Now().Equal(before) {
					t.Fatalf("OnPar2Repaired waited %v; want it to return at once", time.Since(before))
				}
				if r, _ := p.readinessRow("h1:e02.mkv"); r.SegmentsRepaired != 3 || r.SegmentsPending != 0 {
					t.Fatalf("row = %+v, want 3 repaired", r)
				}
				if !p.InflightHas("h1", "e02.mkv") {
					t.Fatal("file not marked in flight while its persist waits")
				}

				if stop {
					time.Sleep(time.Second)
					p.Stop()
					synctest.Wait()
					if p.InflightHas("h1", "e02.mkv") {
						t.Fatal("still in flight after Stop")
					}
					return
				}
				time.Sleep(repairedRangeReforgetDelay + 5*time.Second - time.Second)
				synctest.Wait()
				if !p.InflightHas("h1", "e02.mkv") {
					t.Fatal("released before the re-forget delay ran out")
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if p.InflightHas("h1", "e02.mkv") {
					t.Fatal("still in flight after the delay")
				}
				p.Stop()
			})
		})
	}
}
