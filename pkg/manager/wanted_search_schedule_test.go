package manager

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/jonboulle/clockwork"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
)

// scheduleArr is an Arr that answers system/status as appName and the
// command POST, and records every request it gets, whatever it is.
type scheduleArr struct {
	url string

	mu       sync.Mutex
	requests []string // "METHOD /path"
	commands []string // the name of each command POSTed
}

func newScheduleArr(t *testing.T, appName string) *scheduleArr {
	t.Helper()
	f := &scheduleArr{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.requests = append(f.requests, r.Method+" "+r.URL.Path)
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/system/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"appName": appName, "version": "4.0.0"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/command":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			name, _ := body["name"].(string)
			f.commands = append(f.commands, name)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": len(f.commands), "name": name, "status": "queued"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(ts.Close)
	f.url = ts.URL
	return f
}

func (f *scheduleArr) seen() (requests, commands []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests), slices.Clone(f.commands)
}

// wantedClock is a gocron scheduler on a fake clock in UTC, the zone the
// test's schedules are written in.
func wantedClock(t *testing.T, start time.Time) (*clockwork.FakeClock, gocron.Scheduler) {
	t.Helper()
	clock := clockwork.NewFakeClockAt(start)
	sched, err := gocron.NewScheduler(gocron.WithClock(clock), gocron.WithLocation(time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	sched.Start()
	t.Cleanup(func() { _ = sched.Shutdown() })
	return clock, sched
}

// advanceJobsTo moves clock to at, stopping at each job's next run on the
// way. Before each step every job has its timer armed; after it, each job
// that was due has run (or was removed by its own run).
func advanceJobsTo(t *testing.T, clock *clockwork.FakeClock, sched gocron.Scheduler, at time.Time) {
	t.Helper()
	for clock.Now().Before(at) {
		now := clock.Now()
		jobs := sched.Jobs()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := clock.BlockUntilContext(ctx, len(jobs))
		cancel()
		if err != nil {
			t.Fatalf("at %v waiting for %d armed jobs: %v", now, len(jobs), err)
		}
		next := at
		for _, j := range jobs {
			run, err := j.NextRun()
			if err != nil || !run.After(now) {
				t.Fatalf("at %v job %v next run %v, %v; want one armed after now", now, j.Tags(), run, err)
			}
			if run.Before(next) {
				next = run
			}
		}
		var due []gocron.Job
		for _, j := range jobs {
			if run, _ := j.NextRun(); !run.After(next) {
				due = append(due, j)
			}
		}
		clock.Advance(next.Sub(now))
		for _, j := range due {
			waitUntil(t, "a due wanted-search job to run", func() bool {
				if last, err := j.LastRun(); err == nil && !last.Before(next) {
					return true
				}
				return !slices.ContainsFunc(sched.Jobs(), func(o gocron.Job) bool { return o.ID() == j.ID() })
			})
		}
	}
	// Give a send a run started time to reach the fake Arr.
	time.Sleep(100 * time.Millisecond)
}

// The wanted search runs by its schedule, not on demand: each Arr is
// searched at its own clock time or cron time and not before; an Arr with
// wanted search off gets no job and is never called; a schedule that is
// neither a time nor a cron expression is refused with the Arr named, and
// the other jobs still fire on time. After Stop nothing fires.
func TestWantedSearchFiresBySchedule(t *testing.T) {
	start := time.Date(2030, 1, 14, 2, 0, 0, 0, time.UTC)
	radarr := newScheduleArr(t, "Radarr")
	sonarr := newScheduleArr(t, "Sonarr")
	off := newScheduleArr(t, "Sonarr")
	bad := newScheduleArr(t, "Sonarr")

	config.SetConfigPath(t.TempDir())
	live := config.Get()
	saved := live.Arrs
	t.Cleanup(func() { config.Get().Arrs = saved })
	disabled := wantedArr("off", off.url, "key-off", "03:00", "")
	disabled.WantedSearch.Enabled = false
	live.Arrs = []config.Arr{
		wantedArr("radarr", radarr.url, "key-r", "0 3 * * *", ""),
		wantedArr("sonarr", sonarr.url, "key-s", "12:00", ""),
		disabled,
		wantedArr("bad", bad.url, "key-b", "6h", ""),
	}

	clock, sched := wantedClock(t, start)
	w := NewWantedSearch(sched, nil)
	err := w.Start(t.Context())
	if err == nil || !strings.Contains(err.Error(), "bad") || strings.Contains(err.Error(), "sonarr") {
		t.Fatalf("Start err = %v, want one naming only bad", err)
	}
	if n := len(sched.Jobs()); n != 2 {
		t.Fatalf("jobs = %d, want 2 (radarr, sonarr)", n)
	}
	next := map[string]time.Time{}
	for _, a := range w.Status().Arrs {
		if a.NextRun != nil {
			next[a.Name] = *a.NextRun
		}
	}
	wantNext := map[string]time.Time{"radarr": start.Add(time.Hour), "sonarr": start.Add(10 * time.Hour)}
	if len(next) != 2 || !next["radarr"].Equal(wantNext["radarr"]) || !next["sonarr"].Equal(wantNext["sonarr"]) {
		t.Fatalf("next runs = %v, want %v", next, wantNext)
	}

	// Nothing before the first schedule's time.
	advanceJobsTo(t, clock, sched, start.Add(time.Hour-time.Second))
	for name, f := range map[string]*scheduleArr{"radarr": radarr, "sonarr": sonarr, "off": off, "bad": bad} {
		if req, _ := f.seen(); len(req) != 0 {
			t.Fatalf("before 03:00 %s got %v, want nothing", name, req)
		}
	}

	// 03:00: Radarr only.
	advanceJobsTo(t, clock, sched, start.Add(time.Hour))
	waitUntil(t, "radarr's 03:00 search", func() bool { _, c := radarr.seen(); return len(c) == 1 })
	if _, c := radarr.seen(); !slices.Equal(c, []string{"MissingMoviesSearch"}) {
		t.Fatalf("radarr commands at 03:00 = %v, want one MissingMoviesSearch", c)
	}
	if req, _ := sonarr.seen(); len(req) != 0 {
		t.Fatalf("sonarr called at 03:00: %v", req)
	}

	// Up to 12:00: Sonarr once, Radarr not again.
	advanceJobsTo(t, clock, sched, start.Add(10*time.Hour-time.Second))
	if req, _ := sonarr.seen(); len(req) != 0 {
		t.Fatalf("sonarr called before 12:00: %v", req)
	}
	advanceJobsTo(t, clock, sched, start.Add(10*time.Hour))
	waitUntil(t, "sonarr's 12:00 search", func() bool { _, c := sonarr.seen(); return len(c) == 1 })
	if _, c := sonarr.seen(); !slices.Equal(c, []string{"MissingEpisodeSearch"}) {
		t.Fatalf("sonarr commands at 12:00 = %v, want one MissingEpisodeSearch", c)
	}
	radarrReq, radarrCmd := radarr.seen()
	if len(radarrCmd) != 1 {
		t.Fatalf("radarr commands by 12:00 = %v, want still 1", radarrCmd)
	}

	// The disabled and the unschedulable Arr were never called.
	for name, f := range map[string]*scheduleArr{"off": off, "bad": bad} {
		if req, _ := f.seen(); len(req) != 0 {
			t.Fatalf("%s got %v, want nothing", name, req)
		}
	}
	lasts := map[string]*WantedSearchResult{}
	for _, a := range w.Status().Arrs {
		lasts[a.Name] = a.Last
	}
	for _, name := range []string{"radarr", "sonarr"} {
		if l := lasts[name]; l == nil || !l.Sent || l.Trigger != "scheduled" {
			t.Fatalf("%s last = %+v, want sent by the schedule", name, l)
		}
	}
	if lasts["off"] != nil || lasts["bad"] != nil {
		t.Fatalf("off/bad last = %+v / %+v, want none", lasts["off"], lasts["bad"])
	}
	radarrLast := *lasts["radarr"]

	// After Stop, the next day's times pass with no call at all (not even
	// the status check a firing makes before its coalesce check).
	w.Stop()
	if n := len(sched.Jobs()); n != 0 {
		t.Fatalf("jobs after Stop = %d, want 0", n)
	}
	advanceJobsTo(t, clock, sched, start.Add(34*time.Hour))
	if req, _ := radarr.seen(); len(req) != len(radarrReq) {
		t.Fatalf("radarr called after Stop: %v", req[len(radarrReq):])
	}
	if req, _ := sonarr.seen(); len(req) != 2 {
		t.Fatalf("sonarr requests after Stop = %v, want only the 12:00 status and command", req)
	}
	for _, a := range w.Status().Arrs {
		if a.Name == "radarr" && (a.Last == nil || !a.Last.At.Equal(radarrLast.At)) {
			t.Fatalf("radarr last after Stop = %+v, want the 03:00 result kept", a.Last)
		}
	}
}

// An auto-detected Arr whose API key changes in place (no settings save)
// leaves its job under the old key. When that job fires by its schedule it
// re-registers the jobs from the current Arrs and searches nothing; the next
// day's firing, under the new key, sends the search.
func TestWantedSearchScheduledFiringAfterKeyChangeReschedules(t *testing.T) {
	start := time.Date(2030, 1, 14, 11, 0, 0, 0, time.UTC)
	fake := newScheduleArr(t, "Sonarr")
	config.SetConfigPath(t.TempDir())
	live := config.Get()
	saved := live.Arrs
	t.Cleanup(func() { config.Get().Arrs = saved })
	live.Arrs = []config.Arr{wantedArr("tv", fake.url, "k1", "12:00", "auto")}

	la := arr.New("tv", fake.url, "k1", false, nil, "", "auto")
	var laMu sync.Mutex
	clock, sched := wantedClock(t, start)
	w := NewWantedSearch(sched, func(n string) *arr.Arr {
		laMu.Lock()
		defer laMu.Unlock()
		if n == "tv" {
			c := *la
			return &c
		}
		return nil
	})
	if err := w.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := len(sched.Jobs()); n != 1 {
		t.Fatalf("jobs = %d, want 1", n)
	}

	laMu.Lock()
	la.Token = "k2"
	laMu.Unlock()

	advanceJobsTo(t, clock, sched, start.Add(time.Hour))
	waitUntil(t, "the job re-registered under the new key", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		_, old := w.jobs[wantedJobKey{token: "k1", schedule: "12:00"}]
		_, cur := w.jobs[wantedJobKey{token: "k2", schedule: "12:00"}]
		return !old && cur && len(w.jobs) == 1
	})
	if req, _ := fake.seen(); len(req) != 0 {
		t.Fatalf("the firing under the old key called the Arr: %v", req)
	}
	if n := len(sched.Jobs()); n != 1 {
		t.Fatalf("scheduler jobs after re-registering = %d, want 1", n)
	}

	advanceJobsTo(t, clock, sched, start.Add(25*time.Hour))
	waitUntil(t, "the next day's search", func() bool { _, c := fake.seen(); return len(c) == 1 })
	if _, c := fake.seen(); !slices.Equal(c, []string{"MissingEpisodeSearch"}) {
		t.Fatalf("commands = %v, want one MissingEpisodeSearch", c)
	}
}
