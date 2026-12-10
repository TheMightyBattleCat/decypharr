package manager

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/jonboulle/clockwork"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// stopJobRepair is a Repair on a fake-clock scheduler (UTC) whose config has
// the sweep at 04:00 and the stop at stopAt, started at 05:00 on 10 Dec: the
// stop is due first, so the real sweep never fires inside a test.
type stopJobRepair struct {
	r     *Repair
	strg  *storage.Storage
	clock *clockwork.FakeClock
	sched gocron.Scheduler
	start time.Time
}

func newStopJobRepair(t *testing.T, stopAt string) (*stopJobRepair, error) {
	t.Helper()
	m, strg := newTestManagerForReapVerdict(t)
	start := time.Date(2026, 12, 10, 5, 0, 0, 0, time.UTC)
	clock, sched := wantedClock(t, start)
	m.scheduler = sched
	r := &Repair{manager: m, scheduler: sched, logger: zerolog.Nop(), parentCtx: context.Background()}
	m.repair = r

	live := config.Get()
	saved := live.Repair
	t.Cleanup(func() { config.Get().Repair = saved })
	live.Repair.Enabled = true
	live.Repair.Schedule = "04:00"
	live.Repair.StopSchedule = stopAt
	return &stopJobRepair{r: r, strg: strg, clock: clock, sched: sched, start: start}, r.Start(context.Background())
}

// activeRun makes run "run-1" the running sweep, with its cancel and its
// stop-state setter counted, as runSweep sets them.
func (f *stopJobRepair) activeRun(t *testing.T) (cancels, stops *atomic.Int32) {
	t.Helper()
	run := &storage.RepairRun{ID: "run-1", Status: storage.RepairRunRunning, StartedAt: f.start}
	if err := f.strg.SaveRepairRun(run); err != nil {
		t.Fatal(err)
	}
	cancels, stops = new(atomic.Int32), new(atomic.Int32)
	f.r.mu.Lock()
	f.r.activeRunID = run.ID
	f.r.cancelRun = func() { cancels.Add(1) }
	f.r.activeStopFunc = func() { stops.Add(1) }
	f.r.mu.Unlock()
	return cancels, stops
}

// seedBystanders saves an earlier finished run and a broken entry: the stop
// job must leave both as they are.
func (f *stopJobRepair) seedBystanders(t *testing.T) {
	t.Helper()
	done := &storage.RepairRun{ID: "run-0", Status: storage.RepairRunCompleted, StartedAt: f.start.Add(-25 * time.Hour), CompletedAt: f.start.Add(-24 * time.Hour)}
	if err := f.strg.SaveRepairRun(done); err != nil {
		t.Fatal(err)
	}
	h := &storage.EntryHealth{EntryName: "Show.S01", Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
		BrokenFiles: []storage.BrokenFile{{EntryName: "Show.S01", FileName: "E01.mkv", Reason: "missing_articles"}}}
	if err := f.strg.SaveEntryHealth(h); err != nil {
		t.Fatal(err)
	}
}

func (f *stopJobRepair) checkBystanders(t *testing.T) {
	t.Helper()
	if run, err := f.strg.GetRepairRun("run-0"); err != nil || run == nil || run.Status != storage.RepairRunCompleted {
		t.Fatalf("earlier run: %+v, %v; want still completed", run, err)
	}
	if h, err := f.strg.GetEntryHealth("Show.S01"); err != nil || h == nil || h.Status != storage.HealthBroken || len(h.BrokenFiles) != 1 {
		t.Fatalf("broken entry: %+v, %v; want unchanged", h, err)
	}
}

// nextRuns maps each repair job's tag to its next run.
func (f *stopJobRepair) nextRuns(t *testing.T) map[string]time.Time {
	t.Helper()
	out := map[string]time.Time{}
	for _, j := range f.sched.Jobs() {
		next, err := j.NextRun()
		if err != nil {
			t.Fatal(err)
		}
		for _, tag := range j.Tags() {
			out[tag] = next
		}
	}
	return out
}

// The stop schedule ends the running sweep at its time and not before: it
// sets the run's stop state (the final pass then decides by Auto-repair) and
// cancels it, once. It leaves the run record to the sweep's own unwinding,
// which records it completed, not cancelled as a user's Stop does. The sweep
// job stays scheduled, and other runs and health records are untouched.
func TestRepairStopScheduleEndsTheSweepOnTime(t *testing.T) {
	f, err := newStopJobRepair(t, "06:00")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	next := f.nextRuns(t)
	wantStop := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	wantSweep := time.Date(2026, 12, 11, 4, 0, 0, 0, time.UTC)
	if len(next) != 2 || !next[repairStopSchedulerTag].Equal(wantStop) || !next[repairSchedulerTag].Equal(wantSweep) {
		t.Fatalf("jobs %v, want the stop at %v and the sweep at %v", next, wantStop, wantSweep)
	}
	f.seedBystanders(t)
	cancels, stops := f.activeRun(t)

	advanceJobsTo(t, f.clock, f.sched, wantStop.Add(-time.Minute))
	if c, s := cancels.Load(), stops.Load(); c != 0 || s != 0 {
		t.Fatalf("before 06:00: cancel %d, stop state %d; want 0 and 0", c, s)
	}

	advanceJobsTo(t, f.clock, f.sched, wantStop)
	waitUntil(t, "the stop job to cancel the sweep", func() bool { return cancels.Load() > 0 })
	time.Sleep(50 * time.Millisecond) // a second call would land by now
	if c, s := cancels.Load(), stops.Load(); c != 1 || s != 1 {
		t.Fatalf("at 06:00: cancel %d, stop state %d; want 1 and 1", c, s)
	}
	if run, err := f.strg.GetRepairRun("run-1"); err != nil || run == nil || run.Status != storage.RepairRunRunning || run.CancelReason != "" {
		t.Fatalf("run after the stop job: %+v, %v; want left to the sweep (running, no cancel reason)", run, err)
	}
	f.checkBystanders(t)
	next = f.nextRuns(t)
	if len(next) != 2 || !next[repairStopSchedulerTag].Equal(wantStop.Add(24*time.Hour)) || !next[repairSchedulerTag].Equal(wantSweep) {
		t.Fatalf("jobs after the stop %v, want tomorrow's stop and the sweep at %v", next, wantSweep)
	}

	// After Stop neither job is left to fire.
	f.r.Stop()
	if n := len(f.sched.Jobs()); n != 0 {
		t.Fatalf("jobs after Stop = %d, want 0", n)
	}
	cancels2, stops2 := f.activeRun(t)
	f.clock.Advance(48 * time.Hour)
	time.Sleep(100 * time.Millisecond)
	if c, s := cancels2.Load(), stops2.Load(); c != 0 || s != 0 {
		t.Fatalf("after Stop: cancel %d, stop state %d; want 0 and 0", c, s)
	}
}

// With no sweep running the stop job does nothing: no run is written and no
// health record changes.
func TestRepairStopScheduleWithNoSweepDoesNothing(t *testing.T) {
	f, err := newStopJobRepair(t, "06:00")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	f.seedBystanders(t)
	advanceJobsTo(t, f.clock, f.sched, time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC))
	runs, err := f.strg.ListRepairRuns()
	if err != nil || len(runs) != 1 || runs[0].ID != "run-0" {
		t.Fatalf("runs after the stop job: %d (%v), want only run-0", len(runs), err)
	}
	f.checkBystanders(t)
	f.r.mu.Lock()
	id := f.r.activeRunID
	f.r.mu.Unlock()
	if id != "" {
		t.Fatalf("active run %q after the stop job, want none", id)
	}
}

// A stop schedule that is neither a time nor an interval, or an interval of
// zero, is refused, naming it, and neither job is registered: a sweep without
// its stop would never be stopped. The same on a re-apply over a good one.
// With nothing scheduled the repair window is open, as with repair off; with
// repair off neither job is registered.
func TestRepairStopScheduleRefusals(t *testing.T) {
	for _, bad := range []string{"whenever", "0s"} {
		t.Run(bad, func(t *testing.T) {
			f, err := newStopJobRepair(t, bad)
			refused := func(when string, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "stop schedule") || !strings.Contains(err.Error(), bad) {
					t.Fatalf("%s with a bad stop schedule: %v, want it refused by name", when, err)
				}
				if next := f.nextRuns(t); len(next) != 0 {
					t.Fatalf("%s: jobs %v, want none", when, next)
				}
				f.r.mu.Lock()
				scheduled, stopScheduled := f.r.scheduled, f.r.stopScheduled
				f.r.mu.Unlock()
				if scheduled || stopScheduled {
					t.Fatalf("%s: scheduled %v, stopScheduled %v; want neither", when, scheduled, stopScheduled)
				}
				if !f.r.repairWindowOpen() {
					t.Fatalf("%s: repair window closed with nothing scheduled", when)
				}
			}
			refused("Start", err)

			config.Get().Repair.StopSchedule = "06:00"
			if err := f.r.ApplyConfig(); err != nil {
				t.Fatalf("ApplyConfig with a good stop schedule: %v", err)
			}
			if n := len(f.sched.Jobs()); n != 2 {
				t.Fatalf("jobs with a good stop schedule = %d, want 2", n)
			}
			config.Get().Repair.StopSchedule = bad
			refused("ApplyConfig", f.r.ApplyConfig())

			config.Get().Repair.StopSchedule = "06:00"
			config.Get().Repair.Enabled = false
			if err := f.r.ApplyConfig(); err != nil {
				t.Fatalf("ApplyConfig with repair off: %v", err)
			}
			if n := len(f.sched.Jobs()); n != 0 {
				t.Fatalf("jobs with repair off = %d, want 0", n)
			}
		})
	}
}
