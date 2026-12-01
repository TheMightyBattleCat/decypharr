package manager

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// stopPassHealth is one broken entry whose only broken file belongs to
// radarr movie movieID, last checked at checkedAt.
func stopPassHealth(name string, movieID int, checkedAt time.Time) *storage.EntryHealth {
	return &storage.EntryHealth{
		EntryName:     name,
		Status:        storage.HealthBroken,
		FileCount:     2, // not fully broken: the entry itself is kept
		LastCheckedAt: checkedAt,
		BrokenFiles: []storage.BrokenFile{
			{FileName: name + ".mkv", Reason: "ffprobe_unreadable", ArrName: "radarr", MediaID: movieID, ArrFileID: 100 + movieID, InfoHash: "nzb-" + name},
		},
	}
}

// When the stop schedule ends a sweep, the final pass heals only what this
// run found broken. A broken record left by an earlier sweep (check-only,
// say) that this run never reached is not acted on: the release may have
// recovered since. It stays listed broken for the next sweep to re-probe.
func TestStopScheduleFinalPassHealsOnlyThisRunsVerdicts(t *testing.T) {
	fake := &fakeRadarr{historyID: map[string]int{"1": 11, "2": 22}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	repair := newTestRepairForFix(t)
	repair.manager.arr.AddOrUpdate(arr.New("radarr", srv.URL, "token", false, nil, "", ""))

	run := &storage.RepairRun{ID: "run-stop", Status: storage.RepairRunRunning, StartedAt: time.Now()}
	if err := repair.manager.storage.SaveRepairRun(run); err != nil {
		t.Fatalf("SaveRepairRun: %v", err)
	}
	stale := stopPassHealth("Stale", 1, run.StartedAt.Add(-24*time.Hour)) // an earlier sweep's verdict
	fresh := stopPassHealth("Fresh", 2, run.StartedAt.Add(time.Second))   // probed broken by this run, heal skipped
	for _, h := range []*storage.EntryHealth{stale, fresh} {
		if err := repair.manager.storage.SaveEntryHealth(h); err != nil {
			t.Fatalf("SaveEntryHealth: %v", err)
		}
	}
	stop := &repairStopState{}
	stop.set()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the stop schedule cancelled the run

	repair.finishCancelledRepairSweep(ctx, run, stop, true, "context cancelled during probing", []string{"Fresh", "Stale"})

	if n := fake.count("POST /api/v3/history/failed/11"); n != 0 {
		t.Errorf("stale verdict healed: blocklist calls %d for Stale's grab, want 0 (calls %v)", n, fake.calls)
	}
	if n := fake.count("POST /api/v3/history/failed/22"); n != 1 {
		t.Errorf("this run's verdict: blocklist calls %d for Fresh's grab, want 1 (calls %v)", n, fake.calls)
	}
	h, err := repair.manager.storage.GetEntryHealth("Stale")
	if err != nil || h == nil || h.Status != storage.HealthBroken || len(h.BrokenFiles) != 1 {
		t.Errorf("Stale after the pass: %+v (err %v), want still listed broken for the next sweep", h, err)
	}
	got, err := repair.manager.storage.GetRepairRun(run.ID)
	if err != nil || got == nil || got.Status != storage.RepairRunCompleted {
		t.Errorf("run after the stop: %+v (err %v), want completed", got, err)
	}
}
