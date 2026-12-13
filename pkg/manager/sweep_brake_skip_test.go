package manager

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// slowFailingFFProbe writes a fake ffprobe that waits a second, then fails
// the way a read cut off by refused BODYs does. It returns the checker and a
// func reporting how many times the binary ran.
func slowFailingFFProbe(t *testing.T) (*ffprobeChecker, func() int) {
	t.Helper()
	dir := t.TempDir()
	counter := filepath.Join(dir, "count")
	script := "#!/bin/sh\n" +
		"n=$(cat " + counter + " 2>/dev/null || echo 0)\n" +
		"echo $((n+1)) > " + counter + "\n" +
		"sleep 1\n" +
		"echo '[http @ 0x1] Stream ends prematurely at 1048576, should be 4294967296' >&2\n" +
		"echo 'http://127.0.0.1/x.mkv: Input/output error' >&2\n" +
		"exit 1\n"
	bin := filepath.Join(dir, "ffprobe")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	f := &ffprobeChecker{
		binPath:      bin,
		timeout:      10 * time.Second,
		baseURL:      "http://127.0.0.1:1/",
		logger:       zerolog.Nop(),
		tailIntactFn: func(context.Context, string, string, time.Duration) bool { return true },
	}
	runs := func() int {
		b, _ := os.ReadFile(counter)
		n, _ := strconv.Atoi(strings.TrimSpace(string(b)))
		return n
	}
	return f, runs
}

// Once the sweep brake holds, a file whose STAT check passes is not read:
// with BODYs refused the read could change nothing and costs seconds per
// file. The entry is left neither healthy nor broken, dirty with the reason
// and due again, its earlier LastOKAt and decode stamp kept, no Arr call, and
// the run counts it. With the brake not holding the read still runs.
func TestSweepBrakeHoldingSkipsTheVerificationRead(t *testing.T) {
	for _, holding := range []bool{false, true} {
		name := "brake_off"
		if holding {
			name = "brake_holding"
		}
		t.Run(name, func(t *testing.T) {
			servers, fx := newP2eEnv(t, 1)
			h := newP2eHarness(t, servers[0], fx, "brake-skip-"+name)
			h.repair.regrabGuard = newRegrabGuard()
			h.p.manager.entry = NewEntryCache(h.p.manager)
			f := fx.posted[0]

			arrSrv, arrCalls := countingArr(t)
			h.p.manager.arr.AddOrUpdate(arr.New("radarr", arrSrv.URL, "token", false, nil, "", ""))
			c := &candidate{
				name: p2eRelease,
				item: &storage.EntryItem{Name: p2eRelease, Files: map[string]*storage.File{
					f.name: {Name: f.name, InfoHash: h.nzbID, Size: int64(len(f.data))},
				}},
				arrName: "radarr",
				arrKind: storage.ArrKindRadarr,
				contentMap: map[string]arr.ContentFile{
					f.name: {Id: 7, FileId: 70, Name: f.name, Path: "/movies/" + f.name, Size: int64(len(f.data))},
				},
			}
			lastOK := time.Now().Add(-48 * time.Hour).Truncate(time.Second)
			if err := h.p.manager.storage.SaveEntryHealth(&storage.EntryHealth{
				EntryName: p2eRelease, Status: storage.HealthHealthy, FileCount: 1,
				LastCheckedAt: lastOK, LastOKAt: lastOK, NextCheckDueAt: lastOK.Add(24 * time.Hour),
				DecodeVerifiedAt: lastOK, DecodeVerifiedFingerprint: "fp",
			}); err != nil {
				t.Fatalf("SaveEntryHealth: %v", err)
			}

			// STAT answers; every BODY is refused (a provider past its BODY
			// quota).
			servers[0].quotaAfter.Store(1)
			servers[0].cmdBody.Store(1)

			checker, runs := slowFailingFFProbe(t)
			run := &storage.RepairRun{ID: "brake-skip-run"}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			ctx = h.repair.withSweepBrake(ctx, run)
			if holding {
				trip := make([]fileResult, sweepBrakeLimit)
				for i := range trip {
					trip[i] = brakeReadFailed
					trip[i].name = "earlier-" + strconv.Itoa(i) + ".mkv"
				}
				sweepBrakeFrom(ctx).observe(trip)
				if !sweepBrakeFrom(ctx).holding() {
					t.Fatal("brake did not trip")
				}
			}
			ctx = contextWithFFProbeChecker(ctx, checker)

			started := time.Now()
			if err := h.repair.probeAndHealCandidates(ctx, run, map[string]*candidate{p2eRelease: c}, []string{p2eRelease},
				newHealCache(), RepairRunOptions{}, true, &supersessionContext{}); err != nil {
				t.Fatalf("probeAndHealCandidates: %v", err)
			}
			took := time.Since(started)
			health, _ := h.p.manager.storage.GetEntryHealth(p2eRelease)
			if health == nil {
				t.Fatal("no health record written")
			}
			t.Logf("%s: took=%s ffprobe_runs=%d stats=%+v status=%s dirty=%v (%q) arr_calls=%d server=%+v",
				name, took, runs(), run.Stats, health.Status, health.Dirty, health.DirtyReason, arrCalls.Load(), servers[0].counts())

			if run.Stats.Probed != 1 {
				t.Errorf("probed %d entries, want 1", run.Stats.Probed)
			}
			if servers[0].counts().Stat == 0 {
				t.Errorf("no STAT asked: the STAT check must still run")
			}
			if arrCalls.Load() != 0 || run.WasHealed(p2eRelease) {
				t.Errorf("arr calls=%d healed=%v, want the Arr left alone", arrCalls.Load(), run.WasHealed(p2eRelease))
			}

			if !holding {
				if runs() == 0 {
					t.Errorf("ffprobe never ran with the brake off: the verification read must still run")
				}
				if run.Stats.BrakeSkipped != 0 || strings.Contains(health.DirtyReason, "brake") {
					t.Errorf("brake_skipped=%d dirty reason %q, want no brake skip with the brake off", run.Stats.BrakeSkipped, health.DirtyReason)
				}
				return
			}

			if n := runs(); n != 0 {
				t.Errorf("ffprobe ran %d time(s) with the brake holding, want none", n)
			}
			if took >= time.Second {
				t.Errorf("entry took %s with the brake holding, want well under 1 s", took)
			}
			if health.Status == storage.HealthHealthy || health.Status == storage.HealthBroken || health.BrokenCount != 0 {
				t.Errorf("status %s with %d broken file(s), want neither healthy nor broken: the file was not read", health.Status, health.BrokenCount)
			}
			if !health.Dirty || health.DirtyReason != "not checked (sweep brake holding)" || !health.IsDue(time.Now(), 24*time.Hour) {
				t.Errorf("dirty=%v (%q) due=%v, want dirty with the brake reason and due for the next sweep",
					health.Dirty, health.DirtyReason, health.IsDue(time.Now(), 24*time.Hour))
			}
			if !health.LastOKAt.Equal(lastOK) || !health.DecodeVerifiedAt.Equal(lastOK) {
				t.Errorf("LastOKAt %s decode stamp %s, want both left at %s", health.LastOKAt, health.DecodeVerifiedAt, lastOK)
			}
			if run.Stats.BrakeSkipped != 1 {
				t.Errorf("run counts %d entries skipped for the brake, want 1", run.Stats.BrakeSkipped)
			}
		})
	}
}
