package manager

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/jonboulle/clockwork"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// jobsDebrid is a debrid client that counts the calls the manager's jobs
// make. Any method it does not define panics (nil embedded interface), so a
// job that reaches for something else fails the test.
type jobsDebrid struct {
	debrid.Client
	cfg      config.Debrid
	linkURL  string
	links    atomic.Int32
	syncs    atomic.Int32
	getLinks atomic.Int32
	torrents atomic.Int32
}

func (c *jobsDebrid) Config() config.Debrid { return c.cfg }
func (c *jobsDebrid) RefreshDownloadLinks() error {
	c.links.Add(1)
	return nil
}
func (c *jobsDebrid) SyncAccounts() { c.syncs.Add(1) }

// GetTorrents lists nothing, so the torrent refresh ends right after it.
func (c *jobsDebrid) GetTorrents() ([]*types.Torrent, error) {
	c.torrents.Add(1)
	return nil, nil
}
func (c *jobsDebrid) GetDownloadLink(_ context.Context, _ string, file *types.File) (types.DownloadLink, error) {
	c.getLinks.Add(1)
	return types.DownloadLink{Debrid: c.cfg.Name, Filename: file.Name, Link: file.Link, Id: file.Id, DownloadLink: c.linkURL}, nil
}

func newJobsDebrid(name, linksEvery string) *jobsDebrid {
	return &jobsDebrid{cfg: config.Debrid{
		Name: name, Provider: name,
		DownloadLinksRefreshInterval: linksEvery,
		// Far past anything a test advances to, so only the torrent
		// refresh test, which sets its own, sees that job run.
		TorrentsRefreshInterval: "720h",
	}}
}

// workerEnv is a Manager whose two schedulers run on fake clocks, so a
// test starts the real StartWorker and moves time to see which jobs fire.
type workerEnv struct {
	t        *testing.T
	m        *Manager
	clock    *clockwork.FakeClock
	cetClock *clockwork.FakeClock
	submits  chan *Job
}

// newWorkerEnv builds the Manager. With withUsenet the global config gets
// a temp folder and one unreachable provider, and m.usenet is real (its
// watched folder is <config>/usenet/nzbs).
func newWorkerEnv(t *testing.T, start time.Time, withUsenet bool, clients map[string]debrid.Client) *workerEnv {
	t.Helper()
	oldPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() {
		config.SetConfigPath(oldPath)
		config.Reset()
	})
	cfg := config.Get()

	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cet, err := time.LoadLocation("CET")
	if err != nil {
		t.Fatalf("CET time zone: %v", err)
	}
	clock := clockwork.NewFakeClockAt(start)
	cetClock := clockwork.NewFakeClockAt(start)
	sched, err := gocron.NewScheduler(gocron.WithClock(clock), gocron.WithLocation(time.UTC),
		gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-manager")))
	if err != nil {
		t.Fatal(err)
	}
	cetSched, err := gocron.NewScheduler(gocron.WithClock(cetClock), gocron.WithLocation(cet),
		gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-cet")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = sched.Shutdown()
		_ = cetSched.Shutdown()
	})

	m := &Manager{
		storage:           store,
		queue:             newQueue(store, ""),
		config:            cfg,
		ctx:               t.Context(),
		arr:               arr.NewStorage(),
		logger:            zerolog.Nop(),
		clients:           xsync.NewMap[string, debrid.Client](),
		processingEntries: xsync.NewMap[string, struct{}](),
		scheduler:         sched,
		cetScheduler:      cetSched,
	}
	for name, c := range clients {
		m.clients.Store(name, c)
	}
	m.linkService = link.New(m.clients, nil, nil, nil, http.DefaultClient, 0, zerolog.Nop())
	// The torrent refresh job clears the entry cache after each run.
	m.entry = NewEntryCache(m)

	e := &workerEnv{t: t, m: m, clock: clock, cetClock: cetClock, submits: make(chan *Job, 16)}
	if withUsenet {
		oldUsenet := cfg.Usenet
		cfg.Usenet = config.Usenet{
			Providers:                []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1}},
			MaxConnections:           1,
			ProcessingMaxConnections: 1,
			DiskBufferPath:           t.TempDir(),
		}
		t.Cleanup(func() { cfg.Usenet = oldUsenet })
		u, err := usenet.New()
		if err != nil {
			t.Fatalf("usenet client: %v", err)
		}
		t.Cleanup(func() { _ = u.Close() })
		m.usenet = u
	}
	// Jobs AddNewNZB submits are recorded, not run.
	m.jobQueue = NewJobQueue(t.Context(), 1, func(_ context.Context, job *Job) { e.submits <- job })
	t.Cleanup(m.jobQueue.Close)
	return e
}

func (e *workerEnv) start() {
	e.t.Helper()
	if err := e.m.StartWorker(e.t.Context()); err != nil {
		e.t.Fatalf("StartWorker: %v", err)
	}
}

// workerTick is the shortest interval of any job StartWorker registers
// (the Arr monitor). advanceTo never moves a clock further than this at
// once, so no job misses a run.
const workerTick = 10 * time.Second

// advanceTo moves the scheduler's clock to at in steps of workerTick. Before
// each step every job has its next run armed; after it, every job that was
// due has finished. Without that wait a fast job's completion can reach
// gocron after the next step, which then drops the job's next run as
// already past (a fake-clock artefact: a real clock leaves the whole
// interval in between).
func (e *workerEnv) advanceTo(clock *clockwork.FakeClock, sched gocron.Scheduler, at time.Time) {
	e.t.Helper()
	for clock.Now().Before(at) {
		now := clock.Now()
		next := now.Add(min(workerTick, at.Sub(now)))
		jobs := sched.Jobs()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := clock.BlockUntilContext(ctx, len(jobs))
		cancel()
		if err != nil {
			e.t.Fatalf("at %v waiting for %d armed jobs: %v", now, len(jobs), err)
		}
		var due []gocron.Job
		for _, j := range jobs {
			run, err := j.NextRun()
			if err != nil || !run.After(now) {
				e.t.Fatalf("at %v job %q next run %v, %v; want one armed after now", now, j.Name(), run, err)
			}
			if !run.After(next) {
				due = append(due, j)
			}
		}
		clock.Advance(next.Sub(now))
		for _, j := range due {
			waitUntil(e.t, "job "+j.Name()+" to finish", func() bool {
				last, err := j.LastRun()
				return err == nil && !last.Before(next)
			})
		}
	}
	// Give anything a job started in the background time to show itself.
	time.Sleep(50 * time.Millisecond)
}

// nextRuns maps each named job of sched to its next run.
func nextRuns(t *testing.T, sched gocron.Scheduler) map[string]time.Time {
	t.Helper()
	out := map[string]time.Time{}
	for _, j := range sched.Jobs() {
		next, err := j.NextRun()
		if err != nil {
			t.Fatalf("job %q next run: %v", j.Name(), err)
		}
		out[j.Name()] = next
	}
	return out
}

// waitUntil polls cond for up to 5 seconds.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type debridCounts struct{ links, syncs, getLinks int32 }

func countsOf(c *jobsDebrid) debridCounts {
	return debridCounts{c.links.Load(), c.syncs.Load(), c.getLinks.Load()}
}

// Each configured debrid gets a download-link refresh job at its own
// interval and an account sync every 10 minutes, and each job calls only
// its own debrid's one method. A debrid whose link interval cannot be read
// gets no link job, but keeps its account sync; a nil client is skipped.
func TestWorkerJobsRefreshLinksAndSyncAccountsBySchedule(t *testing.T) {
	start := time.Date(2030, 1, 14, 12, 0, 0, 0, time.UTC)
	alpha := newJobsDebrid("alpha", "25m")
	beta := newJobsDebrid("beta", "not an interval")
	e := newWorkerEnv(t, start, false, map[string]debrid.Client{
		"alpha": alpha, "beta": beta, "gamma": nil,
	})
	e.start()

	// The start itself refreshes links and syncs accounts once per debrid.
	waitUntil(t, "the start's link refresh and account sync", func() bool {
		return alpha.links.Load() == 1 && alpha.syncs.Load() == 1 && beta.links.Load() == 1 && beta.syncs.Load() == 1
	})

	runs := nextRuns(t, e.m.scheduler)
	if got, want := runs["alpha-download-links"], start.Add(25*time.Minute); !got.Equal(want) {
		t.Errorf("alpha link refresh next run = %v, want %v", got, want)
	}
	for _, name := range []string{"alpha-account-syncTorrents", "beta-account-syncTorrents"} {
		if got, want := runs[name], start.Add(10*time.Minute); !got.Equal(want) {
			t.Errorf("%s next run = %v, want %v", name, got, want)
		}
	}
	for _, name := range []string{"beta-download-links", "gamma-download-links", "gamma-account-syncTorrents"} {
		if _, ok := runs[name]; ok {
			t.Errorf("job %q registered, want none", name)
		}
	}
	// No Usenet client: no NZB refresh job.
	if _, ok := runs["nzb-refresh"]; ok {
		t.Error("nzb-refresh registered without a Usenet client")
	}

	steps := []struct {
		at          time.Duration
		alpha, beta debridCounts
	}{
		{10*time.Minute - time.Second, debridCounts{1, 1, 0}, debridCounts{1, 1, 0}},
		{10 * time.Minute, debridCounts{1, 2, 0}, debridCounts{1, 2, 0}},
		{20 * time.Minute, debridCounts{1, 3, 0}, debridCounts{1, 3, 0}},
		{25*time.Minute - time.Second, debridCounts{1, 3, 0}, debridCounts{1, 3, 0}},
		{25 * time.Minute, debridCounts{2, 3, 0}, debridCounts{1, 3, 0}},
		{30 * time.Minute, debridCounts{2, 4, 0}, debridCounts{1, 4, 0}},
		{50 * time.Minute, debridCounts{3, 6, 0}, debridCounts{1, 6, 0}},
	}
	for _, s := range steps {
		e.advanceTo(e.clock, e.m.scheduler, start.Add(s.at))
		if got := countsOf(alpha); got != s.alpha {
			t.Errorf("at +%v alpha (links, syncs, link fetches) = %v, want %v", s.at, got, s.alpha)
		}
		if got := countsOf(beta); got != s.beta {
			t.Errorf("at +%v beta (links, syncs, link fetches) = %v, want %v", s.at, got, s.beta)
		}
	}
}

// A link refresh that starts after shutdown has begun calls no debrid, and
// a nil client is skipped rather than called.
func TestRefreshDebridDownloadLinksStopsAfterShutdown(t *testing.T) {
	c := newJobsDebrid("alpha", "25m")
	m := &Manager{logger: zerolog.Nop()}

	m.refreshDebridDownloadLinks(t.Context(), "alpha", c)
	if got := c.links.Load(); got != 1 {
		t.Fatalf("live context: %d link refreshes, want 1", got)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m.refreshDebridDownloadLinks(ctx, "alpha", c)
	if got := countsOf(c); got != (debridCounts{1, 0, 0}) {
		t.Fatalf("cancelled context: (links, syncs, link fetches) = %v, want {1 0 0}", got)
	}

	m.refreshDebridDownloadLinks(t.Context(), "gamma", nil)
}

// readDir returns every file in dir with its contents.
func readDir(t *testing.T, dir string) map[string]string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, ent := range ents {
		if ent.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, ent.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out[ent.Name()] = string(b)
	}
	return out
}

func keys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// An NZB dropped into the watched folder is queued by the 10-minute NZB
// refresh job, not at the start, and its source file is removed. An NZB the
// queue refuses (empty) stays claimed for the next pass and does not stop
// the ones after it; files already handled and other files are left alone.
func TestWorkerJobsNZBRefreshQueuesWatchedNZBsBySchedule(t *testing.T) {
	start := time.Date(2030, 1, 14, 12, 0, 0, 0, time.UTC)
	e := newWorkerEnv(t, start, true, nil)
	dir := e.m.usenet.NZBsDir()

	const content = "<nzb>watched</nzb>"
	seed := map[string]string{
		"Done.nzb":           "<nzb>done</nzb>",
		"Done.nzb.processed": "done-id",
		"Empty.nzb":          "",
		"Show.S01E01.nzb":    content,
		"notes.txt":          "not an nzb",
	}
	for name, body := range seed {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	e.start()

	runs := nextRuns(t, e.m.scheduler)
	if got, want := runs["nzb-refresh"], start.Add(10*time.Minute); !got.Equal(want) {
		t.Fatalf("nzb-refresh next run = %v, want %v", got, want)
	}

	// Not before its time: nothing claimed, nothing queued.
	e.advanceTo(e.clock, e.m.scheduler, start.Add(10*time.Minute-time.Second))
	if got := readDir(t, dir); len(got) != len(seed) || got["Show.S01E01.nzb"] != content || got["Empty.nzb.importing"] != "" {
		t.Fatalf("before the job's time the watched folder changed: %v", keys(got))
	}
	if q := e.m.queue.ListFilter("", config.ProtocolAll, "", nil, "", false); len(q) != 0 {
		t.Fatalf("before the job's time %d queue rows, want 0", len(q))
	}

	e.advanceTo(e.clock, e.m.scheduler, start.Add(10*time.Minute))
	var job *Job
	select {
	case job = <-e.submits:
	case <-time.After(5 * time.Second):
		t.Fatal("the NZB refresh queued no download")
	}
	waitUntil(t, "the watched source to be removed", func() bool {
		_, err := os.Stat(filepath.Join(dir, "Show.S01E01.nzb.importing"))
		return os.IsNotExist(err)
	})

	q := e.m.queue.ListFilter("", config.ProtocolAll, "", nil, "", false)
	if len(q) != 1 {
		t.Fatalf("%d queue rows, want 1", len(q))
	}
	row := q[0]
	if row.Name != "Show.S01E01.nzb" || row.Protocol != config.ProtocolNZB || row.Category != "uncategorized" ||
		row.State != storage.EntryStateDownloading || job.Entry == nil || job.Entry.InfoHash != row.InfoHash {
		t.Fatalf("queued row %q (protocol %q, category %q, state %q), job %+v", row.Name, row.Protocol, row.Category, row.State, job.Entry)
	}

	got := readDir(t, dir)
	want := map[string]string{
		"Done.nzb":               seed["Done.nzb"],
		"Done.nzb.processed":     seed["Done.nzb.processed"],
		"Empty.nzb.importing":    "",
		row.InfoHash + ".queued": content,
		"notes.txt":              seed["notes.txt"],
	}
	if len(got) != len(want) {
		t.Fatalf("watched folder holds %v, want %v", keys(got), keys(want))
	}
	for name, body := range want {
		if b, ok := got[name]; !ok || b != body {
			t.Errorf("watched folder: %s = %q (present %v), want %q", name, b, ok, body)
		}
	}
	if items := e.m.storage.GetEntryItems(); len(items) != 0 {
		t.Errorf("the refresh wrote %d entries to the main store, want 0", len(items))
	}

	// The next pass claims the refused NZB again and still refuses it.
	e.advanceTo(e.clock, e.m.scheduler, start.Add(20*time.Minute))
	select {
	case j := <-e.submits:
		t.Fatalf("second pass queued %q, want nothing", j.ID)
	default:
	}
	if got := readDir(t, dir); got["Empty.nzb.importing"] != "" || len(got) != len(want) {
		t.Fatalf("after the second pass the watched folder holds %v", keys(got))
	}
	if q := e.m.queue.ListFilter("", config.ProtocolAll, "", nil, "", false); len(q) != 1 {
		t.Fatalf("after the second pass %d queue rows, want 1", len(q))
	}
}

// At 00:00 CET the link reset forgets every validated download link, so the
// next stream of a file checks its link again; before then a link checked
// once is not checked again. The reset runs on CET, not on the main
// scheduler's zone (UTC here).
func TestWorkerJobsLinkResetAtMidnightCET(t *testing.T) {
	var heads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	// 23:00 UTC on a January day is 00:00 CET.
	start := time.Date(2030, 1, 14, 22, 52, 30, 0, time.UTC)
	midnightCET := time.Date(2030, 1, 14, 23, 0, 0, 0, time.UTC)
	alpha := newJobsDebrid("alpha", "720h")
	alpha.linkURL = srv.URL + "/dl/Film.mkv"
	e := newWorkerEnv(t, start, false, map[string]debrid.Client{"alpha": alpha})

	entry := &storage.Entry{
		InfoHash: "film-hash", Name: "Film", Protocol: config.ProtocolTorrent, ActiveProvider: "alpha",
		Files: map[string]*storage.File{"Film.mkv": {Name: "Film.mkv", Size: 1000, InfoHash: "film-hash"}},
		Providers: map[string]*storage.ProviderEntry{"alpha": {
			Provider: "alpha", ID: "t1",
			Files: map[string]*storage.ProviderFile{"Film.mkv": {Id: "f1", Link: "https://alpha.example/f1"}},
		}},
	}
	getLink := func() {
		t.Helper()
		dl, err := e.m.linkService.GetLink(t.Context(), entry, "Film.mkv")
		if err != nil || dl.DownloadLink != alpha.linkURL {
			t.Fatalf("GetLink = %q, %v", dl.DownloadLink, err)
		}
	}

	e.start()
	cetRuns := e.m.cetScheduler.Jobs()
	if len(cetRuns) != 1 {
		t.Fatalf("%d CET jobs, want 1 (the link reset)", len(cetRuns))
	}
	if next, err := cetRuns[0].NextRun(); err != nil || !next.Equal(midnightCET) {
		t.Fatalf("link reset next run = %v, %v; want %v", next, err, midnightCET)
	}

	getLink()
	getLink()
	if got := heads.Load(); got != 1 {
		t.Fatalf("two streams checked the link %d times, want 1", got)
	}

	// One second before midnight CET the link is still known good.
	e.advanceTo(e.cetClock, e.m.cetScheduler, midnightCET.Add(-time.Second))
	getLink()
	if got := heads.Load(); got != 1 {
		t.Fatalf("before 00:00 CET the link was checked again (%d checks)", got)
	}

	e.advanceTo(e.cetClock, e.m.cetScheduler, midnightCET)
	deadline := time.Now().Add(5 * time.Second)
	for heads.Load() < 2 && time.Now().Before(deadline) {
		getLink()
		time.Sleep(5 * time.Millisecond)
	}
	if got := heads.Load(); got != 2 {
		t.Fatalf("after 00:00 CET the link was checked %d times in all, want 2", got)
	}
	getLink()
	if got := heads.Load(); got != 2 {
		t.Fatalf("after the reset the link was checked %d times, want it cached again at 2", got)
	}
	if next, err := cetRuns[0].NextRun(); err != nil || !next.Equal(midnightCET.Add(24*time.Hour)) {
		t.Errorf("link reset next run after firing = %v, %v; want %v", next, err, midnightCET.Add(24*time.Hour))
	}

	// The reset touches no debrid: only the GetLink calls fetched a link,
	// and the only refresh and sync are the start's.
	if got := countsOf(alpha); got.links != 1 || got.syncs != 1 {
		t.Errorf("alpha (links, syncs) = (%d, %d), want (1, 1)", got.links, got.syncs)
	}
}

// arrCall is one request an Arr fake received.
type arrCall struct{ method, path, key, body string }

func newArrFake(t *testing.T) (*httptest.Server, func() []arrCall) {
	t.Helper()
	var mu sync.Mutex
	var calls []arrCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, arrCall{r.Method, r.URL.Path, r.Header.Get("X-Api-Key"), string(b)})
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":1}`))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []arrCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]arrCall(nil), calls...)
	}
}

// A finished download asks its own category's Arr (and no other) to
// refresh its monitored downloads. A category with no Arr asks nothing, and
// a download finishing during shutdown is not reported complete and asks
// nothing.
func TestFinishEntryRefreshesTheEntrysArr(t *testing.T) {
	oldPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() {
		config.SetConfigPath(oldPath)
		config.Reset()
	})
	cfg := config.Get()

	sonarrSrv, sonarrCalls := newArrFake(t)
	radarrSrv, radarrCalls := newArrFake(t)

	newManager := func(ctx context.Context) (*Manager, *Downloader) {
		store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		m := &Manager{
			storage: store, queue: newQueue(store, ""), config: cfg, ctx: ctx,
			arr: arr.NewStorage(), logger: zerolog.Nop(),
			clients:           xsync.NewMap[string, debrid.Client](),
			processingEntries: xsync.NewMap[string, struct{}](),
			Notifications:     notifications.New(&config.Notifications{}, zerolog.Nop()),
		}
		m.initEntryCache()
		m.arr.AddOrUpdate(arr.New("sonarr", sonarrSrv.URL, "sonarr-key", false, nil, "", "config"))
		m.arr.AddOrUpdate(arr.New("radarr", radarrSrv.URL, "radarr-key", false, nil, "", "config"))
		return m, NewDownloadManager(m)
	}
	queued := func(t *testing.T, m *Manager, hash, category string) *storage.Entry {
		t.Helper()
		e := &storage.Entry{
			InfoHash: hash, Name: "Show." + hash, Protocol: config.ProtocolNZB, Category: category,
			SavePath: filepath.Join(t.TempDir(), category), State: storage.EntryStateDownloading,
			Files:     map[string]*storage.File{"Show.mkv": {Name: "Show.mkv", Size: 1000, InfoHash: hash}},
			Providers: map[string]*storage.ProviderEntry{},
		}
		if err := m.queue.Add(e); err != nil {
			t.Fatal(err)
		}
		return e
	}
	// settle gives an async refresh that should not happen time to show.
	settle := func() { time.Sleep(200 * time.Millisecond) }

	t.Run("its category's Arr", func(t *testing.T) {
		m, d := newManager(t.Context())
		before := len(radarrCalls())
		e := queued(t, m, "h-sonarr", "sonarr")
		if err := d.finishEntry(e); err != nil {
			t.Fatalf("finishEntry: %v", err)
		}
		waitUntil(t, "the Sonarr refresh", func() bool { return len(sonarrCalls()) == 1 })
		settle()
		calls := sonarrCalls()
		if len(calls) != 1 {
			t.Fatalf("Sonarr got %d requests, want 1: %+v", len(calls), calls)
		}
		c := calls[0]
		var body struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal([]byte(c.body), &body); err != nil {
			t.Fatalf("refresh body %q: %v", c.body, err)
		}
		if c.method != http.MethodPost || c.path != "/api/v3/command" || c.key != "sonarr-key" || body.Name != "RefreshMonitoredDownloads" {
			t.Fatalf("Sonarr request = %+v, want POST /api/v3/command RefreshMonitoredDownloads with its key", c)
		}
		if got := len(radarrCalls()); got != before {
			t.Fatalf("Radarr got %d requests, want none", got-before)
		}
		row, err := m.queue.GetTorrent("h-sonarr")
		if err != nil || !row.IsComplete || row.State != storage.EntryStatePausedUP {
			t.Fatalf("queue row after finish = %+v, %v; want complete", row, err)
		}
	})

	t.Run("a category with no Arr", func(t *testing.T) {
		m, d := newManager(t.Context())
		sBefore, rBefore := len(sonarrCalls()), len(radarrCalls())
		e := queued(t, m, "h-lidarr", "lidarr")
		if err := d.finishEntry(e); err != nil {
			t.Fatalf("finishEntry: %v", err)
		}
		settle()
		if s, r := len(sonarrCalls())-sBefore, len(radarrCalls())-rBefore; s != 0 || r != 0 {
			t.Fatalf("Sonarr got %d and Radarr %d requests, want none", s, r)
		}
		if row, err := m.queue.GetTorrent("h-lidarr"); err != nil || !row.IsComplete {
			t.Fatalf("queue row after finish = %+v, %v; want complete", row, err)
		}
	})

	t.Run("during shutdown", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		m, d := newManager(ctx)
		cancel()
		sBefore := len(sonarrCalls())
		e := queued(t, m, "h-stop", "sonarr")
		if err := d.finishEntry(e); !errors.Is(err, context.Canceled) {
			t.Fatalf("finishEntry during shutdown = %v, want context.Canceled", err)
		}
		settle()
		if s := len(sonarrCalls()) - sBefore; s != 0 {
			t.Fatalf("Sonarr got %d requests during shutdown, want none", s)
		}
		row, err := m.queue.GetTorrent("h-stop")
		if err != nil || row.IsComplete || row.State != storage.EntryStateDownloading {
			t.Fatalf("queue row = %+v, %v; want it still downloading", row, err)
		}
	})
}

// waitForDownloadCompletion holds a download's worker slot while its queue
// row is downloading, and lets go once the row leaves that state, is
// deleted, or the manager stops. It only reads the row.
func TestWaitForDownloadCompletion(t *testing.T) {
	newM := func(t *testing.T) (*Manager, *storage.Entry) {
		t.Helper()
		store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		m := &Manager{storage: store, queue: newQueue(store, ""), logger: zerolog.Nop()}
		e := &storage.Entry{
			InfoHash: "wait-hash", Name: "Wait", Protocol: config.ProtocolNZB, Category: "sonarr",
			State: storage.EntryStateDownloading, Progress: 0.5,
			Files:     map[string]*storage.File{},
			Providers: map[string]*storage.ProviderEntry{},
		}
		if err := m.queue.Add(e); err != nil {
			t.Fatal(err)
		}
		return m, e
	}
	// run starts the wait and returns a channel closed when it returns.
	run := func(ctx context.Context, m *Manager, e *storage.Entry) chan struct{} {
		done := make(chan struct{})
		go func() {
			m.waitForDownloadCompletion(ctx, e)
			close(done)
		}()
		return done
	}
	returned := func(t *testing.T, done chan struct{}, what string) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("the wait did not return %s", what)
		}
	}
	// stillWaiting checks the wait is held for more than one poll and has
	// left the row as it was.
	stillWaiting := func(t *testing.T, m *Manager, done chan struct{}) {
		t.Helper()
		select {
		case <-done:
			t.Fatal("the wait returned while the row is downloading")
		case <-time.After(1500 * time.Millisecond):
		}
		row, err := m.queue.GetTorrent("wait-hash")
		if err != nil || row.State != storage.EntryStateDownloading || row.Progress != 0.5 || row.IsComplete {
			t.Fatalf("the wait changed the row: %+v, %v", row, err)
		}
	}

	t.Run("the row leaves downloading", func(t *testing.T) {
		m, e := newM(t)
		done := run(t.Context(), m, e)
		stillWaiting(t, m, done)
		row, _ := m.queue.GetTorrent("wait-hash")
		row.MarkAsCompleted("")
		if err := m.queue.Update(row); err != nil {
			t.Fatal(err)
		}
		returned(t, done, "after the row completed")
	})

	t.Run("the row is deleted", func(t *testing.T) {
		m, e := newM(t)
		done := run(t.Context(), m, e)
		stillWaiting(t, m, done)
		if err := m.queue.Delete("wait-hash", false, nil); err != nil {
			t.Fatal(err)
		}
		returned(t, done, "after the row was deleted")
	})

	t.Run("the manager stops", func(t *testing.T) {
		m, e := newM(t)
		ctx, cancel := context.WithCancel(t.Context())
		done := run(ctx, m, e)
		stillWaiting(t, m, done)
		cancel()
		returned(t, done, "after the context ended")
		if row, err := m.queue.GetTorrent("wait-hash"); err != nil || row.State != storage.EntryStateDownloading {
			t.Fatalf("row after stop = %+v, %v; want it still downloading", row, err)
		}
	})

	t.Run("no row or no entry", func(t *testing.T) {
		m, _ := newM(t)
		returned(t, run(t.Context(), m, &storage.Entry{InfoHash: "unknown"}), "for an unknown hash")
		returned(t, run(t.Context(), m, nil), "for a nil entry")
	})
}

// Each configured debrid gets a torrent refresh job at its own interval
// that lists only its own torrents; a nil client gets none, and after Stop
// the job no longer runs.
func TestWorkerJobsRefreshTorrentsBySchedule(t *testing.T) {
	start := time.Date(2030, 1, 14, 12, 0, 0, 0, time.UTC)
	alpha := newJobsDebrid("alpha", "720h")
	alpha.cfg.TorrentsRefreshInterval = "15m"
	beta := newJobsDebrid("beta", "720h")
	beta.cfg.TorrentsRefreshInterval = "20m"
	e := newWorkerEnv(t, start, false, map[string]debrid.Client{
		"alpha": alpha, "beta": beta, "gamma": nil,
	})
	e.start()

	runs := nextRuns(t, e.m.scheduler)
	if got, want := runs["alpha-torrents"], start.Add(15*time.Minute); !got.Equal(want) {
		t.Errorf("alpha torrent refresh next run = %v, want %v", got, want)
	}
	if got, want := runs["beta-torrents"], start.Add(20*time.Minute); !got.Equal(want) {
		t.Errorf("beta torrent refresh next run = %v, want %v", got, want)
	}
	if _, ok := runs["gamma-torrents"]; ok {
		t.Error("a torrent refresh job was registered for the nil client")
	}

	steps := []struct {
		at          time.Duration
		alpha, beta int32
	}{
		{0, 0, 0},
		{15*time.Minute - time.Second, 0, 0},
		{15 * time.Minute, 1, 0},
		{20 * time.Minute, 1, 1},
		{30 * time.Minute, 2, 1},
		{40 * time.Minute, 2, 2},
		{60 * time.Minute, 4, 3},
	}
	for _, s := range steps {
		e.advanceTo(e.clock, e.m.scheduler, start.Add(s.at))
		if got := alpha.torrents.Load(); got != s.alpha {
			t.Errorf("at +%v alpha torrent lists = %d, want %d", s.at, got, s.alpha)
		}
		if got := beta.torrents.Load(); got != s.beta {
			t.Errorf("at +%v beta torrent lists = %d, want %d", s.at, got, s.beta)
		}
	}

	if err := e.m.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	e.clock.Advance(2 * time.Hour)
	time.Sleep(100 * time.Millisecond)
	if a, b := alpha.torrents.Load(), beta.torrents.Load(); a != 4 || b != 3 {
		t.Errorf("after Stop torrent lists = alpha %d, beta %d; want 4 and 3 (no more runs)", a, b)
	}
}

// slotEnv runs the real processJob on a job queue with one worker and
// reports when each job starts and ends.
type slotEnv struct {
	t       *testing.T
	m       *Manager
	started chan string
	done    chan string
}

func newSlotEnv(t *testing.T) *slotEnv {
	t.Helper()
	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	m := &Manager{
		storage:           store,
		queue:             newQueue(store, ""),
		ctx:               t.Context(),
		logger:            zerolog.Nop(),
		processingEntries: xsync.NewMap[string, struct{}](),
	}
	e := &slotEnv{t: t, m: m, started: make(chan string, 8), done: make(chan string, 8)}
	m.jobQueue = NewJobQueue(t.Context(), 1, func(ctx context.Context, job *Job) {
		e.started <- job.ID
		m.processJob(ctx, job)
		e.done <- job.ID
	})
	t.Cleanup(func() { m.jobQueue.Close() })
	return e
}

// submit queues a torrent download for hash. With a debrid placement that
// is still downloading the job goes as far as the completion wait; without
// one it fails at once.
func (e *slotEnv) submit(hash string, withPlacement bool) {
	e.t.Helper()
	entry := &storage.Entry{
		InfoHash: hash, Name: hash, Protocol: config.ProtocolTorrent, Category: "sonarr",
		State: storage.EntryStateDownloading, Status: types.TorrentStatusQueued,
		Files:     map[string]*storage.File{},
		Providers: map[string]*storage.ProviderEntry{},
	}
	if err := e.m.queue.Add(entry); err != nil {
		e.t.Fatal(err)
	}
	job := &Job{ID: hash, Type: JobTypeTorrent, Entry: entry, CreatedAt: time.Now()}
	if withPlacement {
		job.DebridTorrent = &types.Torrent{
			Id: hash + "-id", InfoHash: hash, Name: hash, Debrid: "alpha",
			Status: types.TorrentStatusDownloading, Files: map[string]types.File{},
		}
	}
	if err := e.m.jobQueue.Submit(job); err != nil {
		e.t.Fatal(err)
	}
}

// expect waits up to 3 seconds for id on ch.
func (e *slotEnv) expect(ch chan string, what, id string) {
	e.t.Helper()
	select {
	case got := <-ch:
		if got != id {
			e.t.Fatalf("%s: got job %q, want %q", what, got, id)
		}
	case <-time.After(3 * time.Second):
		e.t.Fatalf("%s: job %q did not come", what, id)
	}
}

// holding checks, over more than one poll of the wait, that job held keeps
// the only slot while the one job behind it stays queued, and that held's
// row is left downloading.
func (e *slotEnv) holding(held string) {
	e.t.Helper()
	select {
	case id := <-e.started:
		e.t.Fatalf("job %q started while %q holds the only slot", id, held)
	case id := <-e.done:
		e.t.Fatalf("job %q ended while its row is downloading", id)
	case <-time.After(1500 * time.Millisecond):
	}
	if a, n := e.m.jobQueue.ActiveCount(), e.m.jobQueue.Len(); a != 1 || n != 1 {
		e.t.Fatalf("active %d, queued %d; want 1 and 1", a, n)
	}
	row, err := e.m.queue.GetTorrent(held)
	if err != nil || row.State != storage.EntryStateDownloading {
		e.t.Fatalf("held row = %+v, %v; want it downloading", row, err)
	}
}

// A new download keeps its worker slot through the completion wait, so the
// next job waits, and gives it back when its row completes or fails, or
// the manager stops. A job that fails before the wait gives it back at once.
func TestProcessJobHoldsTheWorkerSlotUntilTheDownloadEnds(t *testing.T) {
	t.Run("the download completes", func(t *testing.T) {
		e := newSlotEnv(t)
		e.submit("hash-a", true)
		e.expect(e.started, "first start", "hash-a")
		e.submit("hash-b", true)
		e.holding("hash-a")

		row, err := e.m.queue.GetTorrent("hash-a")
		if err != nil {
			t.Fatal(err)
		}
		row.MarkAsCompleted("")
		if err := e.m.queue.Update(row); err != nil {
			t.Fatal(err)
		}
		e.expect(e.done, "after completion", "hash-a")
		e.expect(e.started, "next start", "hash-b")
	})

	t.Run("the download fails", func(t *testing.T) {
		e := newSlotEnv(t)
		e.submit("hash-a", true)
		e.expect(e.started, "first start", "hash-a")
		e.submit("hash-b", true)
		e.holding("hash-a")

		row, err := e.m.queue.GetTorrent("hash-a")
		if err != nil {
			t.Fatal(err)
		}
		if err := e.m.failEntry(row, errors.New("torrent failed on the debrid")); err != nil {
			t.Fatal(err)
		}
		e.expect(e.done, "after failure", "hash-a")
		e.expect(e.started, "next start", "hash-b")
	})

	t.Run("the job fails before the wait", func(t *testing.T) {
		e := newSlotEnv(t)
		e.submit("hash-f", false)
		e.expect(e.started, "first start", "hash-f")
		e.expect(e.done, "failed job", "hash-f")
		row, err := e.m.queue.GetTorrent("hash-f")
		if err != nil || row.State != storage.EntryStateError {
			t.Fatalf("failed job's row = %+v, %v; want it in error", row, err)
		}
		e.submit("hash-b", true)
		e.expect(e.started, "next start", "hash-b")
	})

	t.Run("the manager stops", func(t *testing.T) {
		e := newSlotEnv(t)
		e.submit("hash-a", true)
		e.expect(e.started, "first start", "hash-a")
		e.submit("hash-b", true)
		e.holding("hash-a")

		stopped := make(chan error, 1)
		go func() { stopped <- e.m.Stop() }()
		select {
		case err := <-stopped:
			if err != nil {
				t.Fatalf("Stop: %v", err)
			}
		case <-time.After(5 * time.Second):
			// Stop is stuck closing the queue, before it closes the store:
			// complete the row so the worker, and then Stop, can end.
			if row, err := e.m.queue.GetTorrent("hash-a"); err == nil {
				row.MarkAsCompleted("")
				_ = e.m.queue.Update(row)
			}
			<-stopped
			t.Fatal("Stop did not return while a download held its slot")
		}
		e.expect(e.done, "after Stop", "hash-a")
		select {
		case id := <-e.started:
			t.Fatalf("job %q started after Stop", id)
		default:
		}
	})
}
