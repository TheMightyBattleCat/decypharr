package backup

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/jonboulle/clockwork"

	"github.com/sirrobot01/decypharr/internal/config"
)

// schedEnv is a backup service on a gocron scheduler that runs on a fake
// clock, so a test moves time forward and sees which jobs the scheduler
// itself fires.
type schedEnv struct {
	*testEnv
	sched gocron.Scheduler
	fake  *clockwork.FakeClock
}

// schedStart is a Sunday, 30 seconds before the first firing in these
// tests. The date is in the future so a real-time timer built from it never
// expires during a test.
var schedStart = time.Date(2030, 3, 3, 3, 59, 30, 0, time.UTC)

func newSchedEnv(t *testing.T) *schedEnv {
	t.Helper()
	// A scheduled backup reads the global config.
	config.SetConfigPath(t.TempDir())
	fake := clockwork.NewFakeClockAt(schedStart)
	sched, err := gocron.NewScheduler(gocron.WithClock(fake), gocron.WithLocation(time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	sched.Start()
	t.Cleanup(func() { _ = sched.Shutdown() })
	e := newEnv(t, sched)
	e.mu.Lock()
	e.clock = schedStart
	e.mu.Unlock()
	return &schedEnv{testEnv: e, sched: sched, fake: fake}
}

// advanceTo waits until all n jobs have armed their timers, then moves the
// scheduler clock and the service clock to at.
func (e *schedEnv) advanceTo(n int, at time.Time) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.fake.BlockUntilContext(ctx, n); err != nil {
		e.t.Fatalf("waiting for %d armed jobs: %v", n, err)
	}
	e.mu.Lock()
	e.clock = at
	e.mu.Unlock()
	e.fake.Advance(at.Sub(e.fake.Now()))
}

// settle gives a fired job time to start (or a wrongly fired one time to
// show itself) and waits for the run slot to be free.
func (e *schedEnv) settle() {
	e.t.Helper()
	time.Sleep(50 * time.Millisecond)
	e.waitIdle()
}

func (e *schedEnv) triggers() []string {
	e.t.Helper()
	var out []string
	for _, s := range e.snapshots() {
		out = append(out, s.Trigger)
	}
	return out
}

func (e *schedEnv) lastCheckResult() *CheckResult {
	e.svc.mu.Lock()
	defer e.svc.mu.Unlock()
	return e.svc.lastCheck
}

func (e *schedEnv) linksCheckedAt() time.Time {
	e.svc.linkMu.Lock()
	defer e.svc.linkMu.Unlock()
	return e.svc.checkedAt
}

// waitFor polls cond for up to 5 seconds.
func (e *schedEnv) waitFor(what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.waitIdle()
}

// readTree returns every file under dir with its contents.
func readTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		out[rel] = string(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func sameTree(t *testing.T, before, after map[string]string) {
	t.Helper()
	for k, v := range before {
		if w, ok := after[k]; !ok {
			t.Errorf("data folder: %s removed", k)
		} else if w != v {
			t.Errorf("data folder: %s changed", k)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			t.Errorf("data folder: %s added", k)
		}
	}
}

func schedAt(h, m int) time.Time { return time.Date(2030, 3, 3, h, m, 0, 0, time.UTC) }

func TestSchedulerFiresEachJobAtItsTimeAndNotBefore(t *testing.T) {
	e := newSchedEnv(t)
	e.setCfg(func(c *config.Backup) {
		// quick: "0 */6 * * *" (06:00), full: "04:00".
		c.Check = config.BackupCheck{Enabled: true, Schedule: "04:30"}
		c.LinkCheck = config.BackupLinkCheck{Enabled: true, Schedule: "05:00"}
		c.Jobs = append(c.Jobs, config.BackupJob{Name: "off", Enabled: false, Components: []string{"config"},
			Schedule: "04:15", Retention: config.BackupRetention{Last: 1}})
	})
	// Applying twice must not register any job twice.
	if err := e.svc.ApplyConfig(); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.ApplyConfig(); err != nil {
		t.Fatal(err)
	}
	const armed = 4 // quick, full, check, links; "off" is disabled
	if n := len(e.sched.Jobs()); n != armed {
		t.Fatalf("scheduler holds %d jobs, want %d", n, armed)
	}
	st, err := e.svc.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	next := map[string]time.Time{}
	for _, j := range st.Jobs {
		if j.NextRun != nil {
			next[j.Name] = j.NextRun.UTC()
		}
	}
	if !next["full"].Equal(schedAt(4, 0)) || !next["quick"].Equal(schedAt(6, 0)) {
		t.Fatalf("next runs: %v", next)
	}
	if _, ok := next["off"]; ok {
		t.Fatal("a disabled job has a next run")
	}
	if st.Check == nil || st.Check.NextRun == nil || !st.Check.NextRun.UTC().Equal(schedAt(4, 30)) {
		t.Fatalf("check next run: %+v", st.Check)
	}
	data := readTree(t, e.data)

	// Nothing runs before its time.
	e.advanceTo(armed, schedAt(3, 59).Add(59*time.Second))
	e.settle()
	if tr := e.triggers(); len(tr) != 0 {
		t.Fatalf("ran before its time: %v", tr)
	}

	// 04:00: only full.
	e.advanceTo(armed, schedAt(4, 0))
	e.waitFor("the full backup", func() bool { return len(e.snapshots()) > 0 })
	if tr := e.triggers(); len(tr) != 1 || tr[0] != "schedule:full" {
		t.Fatalf("at 04:00: %v", tr)
	}
	if e.lastCheckResult() != nil || !e.linksCheckedAt().IsZero() {
		t.Fatal("the check or the link check ran with the backup")
	}

	// 04:15: the disabled job's time passes; nothing runs.
	e.advanceTo(armed, schedAt(4, 15))
	e.settle()
	if tr := e.triggers(); len(tr) != 1 {
		t.Fatalf("at 04:15: %v", tr)
	}

	// 04:30: the check, and no backup.
	e.advanceTo(armed, schedAt(4, 30))
	e.waitFor("the check", func() bool { return e.lastCheckResult() != nil })
	if res := e.lastCheckResult(); !res.OK || res.Trigger != "schedule:check" || res.BlobsChecked == 0 {
		t.Fatalf("check: %+v", res)
	}
	if tr := e.triggers(); len(tr) != 1 {
		t.Fatalf("at 04:30: %v", tr)
	}

	// 05:00: the link check, and no backup.
	e.advanceTo(armed, schedAt(5, 0))
	e.waitFor("the link check", func() bool { return !e.linksCheckedAt().IsZero() })
	if got := e.linksCheckedAt(); !got.Equal(schedAt(5, 0)) {
		t.Fatalf("link check at %v", got)
	}
	if tr := e.triggers(); len(tr) != 1 {
		t.Fatalf("at 05:00: %v", tr)
	}

	// 06:00: quick.
	e.advanceTo(armed, schedAt(6, 0))
	e.waitFor("the quick backup", func() bool { return len(e.snapshots()) > 1 })
	got := map[string]int{}
	for _, tr := range e.triggers() {
		got[tr]++
	}
	if len(got) != 2 || got["schedule:full"] != 1 || got["schedule:quick"] != 1 {
		t.Fatalf("at 06:00: %v", got)
	}
	if ev := e.events(); len(ev) != 0 {
		t.Errorf("notices: %v", ev)
	}
	sameTree(t, data, readTree(t, e.data))
}

func TestSchedulerRefusesABadCheckOrLinkScheduleAndKeepsTheJobs(t *testing.T) {
	e := newSchedEnv(t)
	e.setCfg(func(c *config.Backup) {
		c.Check = config.BackupCheck{Enabled: true, Schedule: "every tuesday"}
		c.LinkCheck = config.BackupLinkCheck{Enabled: true, Schedule: "25:00"}
	})
	err := e.svc.ApplyConfig()
	if err == nil {
		t.Fatal("bad check and link schedules accepted")
	}
	for _, want := range []string{"backup check", "every tuesday", "link check", "25:00"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
	const armed = 2 // quick and full only
	if n := len(e.sched.Jobs()); n != armed {
		t.Fatalf("scheduler holds %d jobs, want %d", n, armed)
	}
	st, _ := e.svc.Status(context.Background())
	if st.Check == nil || st.Check.NextRun != nil {
		t.Fatalf("a refused check schedule has a next run: %+v", st.Check)
	}
	// The good jobs still fire on time.
	e.advanceTo(armed, schedAt(4, 0))
	e.waitFor("the full backup", func() bool { return len(e.snapshots()) > 0 })
	if tr := e.triggers(); len(tr) != 1 || tr[0] != "schedule:full" {
		t.Fatalf("at 04:00: %v", tr)
	}
	if e.lastCheckResult() != nil || !e.linksCheckedAt().IsZero() {
		t.Fatal("a refused schedule ran")
	}
}

func TestSchedulerWithoutABackupFolderSchedulesNoBackup(t *testing.T) {
	e := newSchedEnv(t)
	e.setCfg(func(c *config.Backup) {
		c.Dir = ""
		c.Check = config.BackupCheck{Enabled: true, Schedule: "04:30"}
	})
	if err := e.svc.ApplyConfig(); err != nil {
		t.Fatal(err)
	}
	if n := len(e.sched.Jobs()); n != 0 {
		t.Fatalf("scheduler holds %d jobs with no backup folder", n)
	}
}

func TestStartWatchesSettingsAndStopRemovesTheJobs(t *testing.T) {
	fastResume(t)
	e := newSchedEnv(t)
	// full starts at 05:00, so the first watch run (04:00:30) passes no
	// backup time.
	e.setCfg(func(c *config.Backup) { c.Jobs[1].Schedule = "05:00" })
	if err := e.svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			e.svc.Stop()
		}
	})
	const armed = 3 // watch, quick, full
	if n := len(e.sched.Jobs()); n != armed {
		t.Fatalf("scheduler holds %d jobs after Start, want %d", n, armed)
	}

	// A settings change with no ApplyConfig call: the watch job, one minute
	// after Start, moves full to 04:02.
	e.setCfg(func(c *config.Backup) { c.Jobs[1].Schedule = "04:02" })
	e.advanceTo(armed, schedStart.Add(time.Minute))
	e.waitFor("the watch job to reschedule", func() bool {
		st, _ := e.svc.Status(context.Background())
		return st.Jobs[1].NextRun != nil && st.Jobs[1].NextRun.UTC().Equal(schedAt(4, 2))
	})
	e.advanceTo(armed, schedAt(4, 1).Add(59*time.Second))
	e.settle()
	if tr := e.triggers(); len(tr) != 0 {
		t.Fatalf("ran at the old time: %v", tr)
	}
	e.advanceTo(armed, schedAt(4, 2))
	e.waitFor("the rescheduled backup", func() bool { return len(e.snapshots()) > 0 })
	if tr := e.triggers(); len(tr) != 1 || tr[0] != "schedule:full" {
		t.Fatalf("at 04:02: %v", tr)
	}

	e.svc.Stop()
	stopped = true
	if n := len(e.sched.Jobs()); n != 0 {
		t.Fatalf("scheduler holds %d jobs after Stop", n)
	}
	e.mu.Lock()
	e.clock = schedAt(6, 0)
	e.mu.Unlock()
	e.fake.Advance(schedAt(6, 0).Sub(e.fake.Now()))
	e.settle()
	if tr := e.triggers(); len(tr) != 1 {
		t.Fatalf("ran after Stop: %v", tr)
	}
}
