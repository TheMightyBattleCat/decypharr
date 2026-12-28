package manager

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// arrLookupFixture is a Par2Repair with one stored release and a Radarr that
// can be switched between failing, owning the release and listing nothing.
type arrLookupFixture struct {
	p       *Par2Repair
	r       *Repair
	logs    *p2eLogBuf
	entry   *storage.Entry
	file    string
	down    atomic.Bool  // every library listing fails
	empty   atomic.Bool  // the library does not hold the release
	slow    atomic.Int64 // how long a failing listing takes, in ns
	lists   atomic.Int32
	deletes atomic.Int32

	failedAt atomic.Int64 // when a listing last failed, in unix ns
}

func newArrLookupFixture(t *testing.T) *arrLookupFixture {
	t.Helper()
	f := &arrLookupFixture{file: p2eRelease + ".mkv", logs: &p2eLogBuf{}}
	f.p, f.r = newTestPar2Repair(t)
	f.r.logger = zerolog.New(f.logs).Level(zerolog.DebugLevel)
	f.p.logger = f.r.logger
	f.r.regrabGuard = newRegrabGuard()
	f.r.parentCtx = context.Background()
	f.p.manager.entry = NewEntryCache(f.p.manager)

	cfg := config.Get()
	old := cfg.Repair
	t.Cleanup(func() { cfg.Repair = old })
	cfg.Repair.Enabled, cfg.Repair.AutoRepair, cfg.Repair.RepairOnPlaybackFailure = true, true, true

	f.entry = &storage.Entry{
		InfoHash: "nzb-lookup", Name: p2eRelease, Protocol: config.ProtocolNZB, Category: "p2e",
		Files: map[string]*storage.File{f.file: {Name: f.file, InfoHash: "nzb-lookup", Size: 1 << 20}},
	}
	if err := f.p.manager.storage.AddOrUpdate(f.entry); err != nil {
		t.Fatalf("store entry: %v", err)
	}
	link := filepath.Join(t.TempDir(), "Movie.mkv")
	if err := os.Symlink(filepath.Join(t.TempDir(), f.entry.GetFolder(), f.file), link); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case req.Method == http.MethodDelete:
			f.deletes.Add(1)
			_, _ = w.Write([]byte("{}"))
		case req.URL.Path == "/api/v3/movie":
			f.lists.Add(1)
			if f.down.Load() {
				time.Sleep(time.Duration(f.slow.Load()))
				f.failedAt.Store(time.Now().UnixNano())
				http.Error(w, "busy", http.StatusBadRequest)
				return
			}
			if f.empty.Load() {
				_, _ = w.Write([]byte("[]"))
				return
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"id": 1, "title": "Movie", "movieFile": map[string]any{"id": 11, "path": link}},
			})
		case req.Method == http.MethodPost:
			_, _ = w.Write([]byte("{}"))
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(srv.Close)
	f.p.manager.arr = arr.NewStorage()
	a := arr.New("p2e", srv.URL, "token", false, nil, "", "")
	a.Type = arr.Radarr
	f.p.manager.arr.AddOrUpdate(a)
	return f
}

func setArrRetry(t *testing.T, every time.Duration, attempts int) {
	t.Helper()
	oldEvery, oldMax := par2ArrRetryEvery, par2ArrRetryMax
	par2ArrRetryEvery, par2ArrRetryMax = every, attempts
	t.Cleanup(func() { par2ArrRetryEvery, par2ArrRetryMax = oldEvery, oldMax })
}

// An Arr that cannot be read leaves the owner unknown: the re-grab reports
// that, and asks to be retried. It used to say "no Arr owns entry" and give
// up. An Arr that answers without the entry still means unowned, for good.
func TestRegrabTellsAnUnreadableArrFromAnUnownedEntry(t *testing.T) {
	f := newArrLookupFixture(t)
	ask := func() (autoRepairOutcome, error) {
		return f.r.regrabOutcome(f.r.repairPlaybackFileNow(context.Background(), p2eRelease, f.file, true, true))
	}

	f.down.Store(true)
	out, err := ask()
	if !errors.Is(err, ErrArrLookupFailed) || strings.Contains(err.Error(), "no Arr owns") || !strings.Contains(err.Error(), "p2e: ") {
		t.Errorf("Arr down: err = %v, want ErrArrLookupFailed naming the Arr", err)
	}
	if out.acted || !out.retry {
		t.Errorf("Arr down: outcome %+v, want not acted and retryable", out)
	}

	f.down.Store(false)
	f.empty.Store(true)
	out, err = ask()
	if err == nil || errors.Is(err, ErrArrLookupFailed) || !strings.Contains(err.Error(), "no Arr owns") {
		t.Errorf("Arr answers without the entry: err = %v, want no Arr owns it", err)
	}
	if out.acted || out.retry {
		t.Errorf("Arr answers without the entry: outcome %+v, want final", out)
	}
	if n := f.deletes.Load(); n != 0 {
		t.Errorf("%d Arr deletes with no owner found, want none", n)
	}
}

// The cooldown runs from when an automatic lookup failed, not from when it
// began: one that times out lasts as long as the cooldown. A manual request
// that failed the same way does not push it back.
func TestRegrabCooldownRunsFromTheFailedLookup(t *testing.T) {
	for _, auto := range []bool{true, false} {
		f := newArrLookupFixture(t)
		f.down.Store(true)
		f.slow.Store(int64(50 * time.Millisecond))
		if _, _, err := f.r.repairPlaybackFileNow(context.Background(), p2eRelease, f.file, auto, false); !errors.Is(err, ErrArrLookupFailed) {
			t.Fatalf("auto=%v: err = %v, want ErrArrLookupFailed", auto, err)
		}
		stamp := f.r.lastPlaybackRepair[normalizeCooldownKey(p2eRelease)]
		if fromFailure := stamp.UnixNano() >= f.failedAt.Load(); fromFailure != auto {
			t.Errorf("auto=%v: cooldown runs from the failure: %v", auto, fromFailure)
		}
	}
}

// The lookup covers the whole entry, so a pack asks an Arr that does not
// answer once per round, and keeps every file for the retry.
func TestPar2TerminalRegrabAsksAnUnreadableArrOncePerRound(t *testing.T) {
	f := newArrLookupFixture(t)
	f.down.Store(true)
	files := []string{f.file, "second.mkv"}
	if got := f.p.regrabTerminalFiles(p2eRelease, files); !slices.Equal(got, files) {
		t.Errorf("left for the retry: %v, want %v", got, files)
	}
	one := f.lists.Load()
	f.lists.Store(0)
	f.p.regrabTerminalFiles(p2eRelease, files[:1])
	if one != f.lists.Load() {
		t.Errorf("two files listed the Arr %d times, one file %d; want the same", one, f.lists.Load())
	}
}

// One Arr down does not matter once another one owns the entry.
func TestRegrabUsesTheOwnerWhileAnotherArrIsDown(t *testing.T) {
	f := newArrLookupFixture(t)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "busy", http.StatusBadRequest)
	}))
	t.Cleanup(bad.Close)
	f.p.manager.arr.AddOrUpdate(arr.New("other", bad.URL, "token", false, nil, "", ""))

	acted, _, err := f.r.repairPlaybackFileNow(context.Background(), p2eRelease, f.file, true, true)
	if err != nil || !acted || f.deletes.Load() != 1 {
		t.Fatalf("acted=%v err=%v deletes=%d, want one re-grab through the owner", acted, err, f.deletes.Load())
	}
}

// A terminal PAR2 verdict whose re-grab met an unreadable Arr is tried again
// after the pass, and goes through once the Arr answers.
func TestPar2TerminalRegrabRetriesAnUnreadableArr(t *testing.T) {
	pending := func(f *arrLookupFixture) map[string][]overlay.DeadSegment {
		return map[string][]overlay.DeadSegment{f.file: {{Index: 50}}}
	}
	cases := []struct {
		name        string
		during      func(t *testing.T, f *arrLookupFixture) // between the failure and the retries
		wantDeletes int32
		wantLists   bool // the retries ask the Arr again
	}{
		{"Arr answers again", func(_ *testing.T, f *arrLookupFixture) { f.down.Store(false) }, 1, true},
		{"Arr stays down", func(*testing.T, *arrLookupFixture) {}, 0, true},
		{"another handler holds the entry", func(_ *testing.T, f *arrLookupFixture) {
			f.down.Store(false)
			f.r.handlers.Set(f.entry.InfoHash, handlerPar2Running)
		}, 0, false},
		{"copy replaced meanwhile", func(t *testing.T, f *arrLookupFixture) {
			f.down.Store(false)
			if err := f.p.manager.storage.Delete(f.entry.InfoHash); err != nil {
				t.Fatalf("delete entry: %v", err)
			}
		}, 0, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newArrLookupFixture(t)
			setArrRetry(t, 300*time.Millisecond, 2)
			f.down.Store(true)

			f.p.regrabOnTerminal(f.entry, p2eRelease, pending(f))
			before := f.lists.Load()
			if before == 0 || f.deletes.Load() != 0 {
				t.Fatalf("first attempt: %d listings, %d deletes; want it to have asked and not acted", before, f.deletes.Load())
			}
			c.during(t, f)
			f.p.wg.Wait()

			if got := f.deletes.Load(); got != c.wantDeletes {
				t.Errorf("%d Arr deletes, want %d", got, c.wantDeletes)
			}
			if asked := f.lists.Load() > before; asked != c.wantLists {
				t.Errorf("retries asked the Arr: %v, want %v", asked, c.wantLists)
			}
		})
	}
}

// Each retry re-reads the settings: auto-repair turned off after the first
// attempt ends it before it asks the Arr.
func TestPar2TerminalRegrabRetryFollowsRepairSettings(t *testing.T) {
	f := newArrLookupFixture(t)
	setArrRetry(t, time.Millisecond, 2)
	config.Get().Repair.AutoRepair = false
	f.p.retryTerminalRegrab(f.entry.InfoHash, p2eRelease, []string{f.file}, false)
	if f.lists.Load() != 0 || f.deletes.Load() != 0 {
		t.Fatalf("auto-repair off: %d listings, %d deletes, want none", f.lists.Load(), f.deletes.Load())
	}
}

// Stopping the worker ends a waiting retry at once.
func TestPar2TerminalRegrabRetryEndsOnStop(t *testing.T) {
	f := newArrLookupFixture(t)
	setArrRetry(t, time.Hour, 1)
	f.p.ctx, f.p.cancel = context.WithCancel(context.Background())
	f.down.Store(true)
	f.p.regrabOnTerminal(f.entry, p2eRelease, map[string][]overlay.DeadSegment{f.file: {{Index: 50}}})

	done := make(chan struct{})
	go func() { f.p.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Stop still waits on the re-grab retry")
	}
}

// Fix names the Arr it could not read instead of claiming nothing owns the
// file, and leaves the broken record for another try.
func TestFixBrokenNamesAnUnreadableArr(t *testing.T) {
	repair := newTestRepairForFix(t)
	if err := repair.manager.storage.SaveEntryHealth(fixTestBareHealth(fixTestHash)); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "busy", http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)
	repair.manager.arr.AddOrUpdate(arr.New("radarr", srv.URL, "key", false, nil, "", ""))

	run, err := repair.FixBroken(context.Background(), []string{fixTestEntry})
	if err != nil {
		t.Fatalf("FixBroken: %v", err)
	}
	repair.runWG.Wait()
	got, err := repair.manager.storage.GetRepairRun(run.ID)
	if err != nil || got == nil {
		t.Fatalf("GetRepairRun: %v", err)
	}
	if !strings.Contains(got.Error, "could not read radarr") || strings.Contains(got.Error, "no Arr owns") {
		t.Fatalf("run error %q, want it to name the Arr that could not be read", got.Error)
	}
	if h, err := repair.manager.storage.GetEntryHealth(fixTestEntry); err != nil || h == nil || h.Status != storage.HealthBroken {
		t.Fatalf("broken record changed: %+v, %v", h, err)
	}
}
