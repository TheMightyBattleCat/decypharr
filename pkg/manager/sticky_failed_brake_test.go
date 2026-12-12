package manager

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// Once the sweep brake holds, the sticky-failed reconcile takes no sample
// reads either: the file is reported not checked (sweep brake holding),
// neither healthy nor broken, and its failed verdict is left as it was. With
// the brake off the sample still runs and clears a recovered file.
func TestStickyFailedReconcileSkipsSampleReadsWhileTheSweepBrakeHolds(t *testing.T) {
	for _, holding := range []bool{false, true} {
		name := "brake_off"
		if holding {
			name = "brake_holding"
		}
		t.Run(name, func(t *testing.T) {
			servers, fx := newP2eEnv(t, 1)
			h := newP2eHarness(t, servers[0], fx, "sticky-brake-"+name)
			h.repair.regrabGuard = newRegrabGuard()
			h.p.manager.entry = NewEntryCache(h.p.manager)
			f := fx.posted[0]

			// Playback recorded one dead segment and marked the file failed;
			// the article has since come back.
			h.recordDead(p2eSeg{f, 1})
			if v := h.u.OverlayVerdict(h.nzbID, f.name); v != overlay.VerdictFailed {
				t.Fatalf("verdict %q, want failed (precondition)", v)
			}
			cfg := config.Get()
			oldPar2 := cfg.Repair.Par2Repair
			off := false
			cfg.Repair.Par2Repair = &off
			t.Cleanup(func() { cfg.Repair.Par2Repair = oldPar2 })

			base, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			run := &storage.RepairRun{ID: "sticky-brake-run"}
			ctx := h.repair.withSweepBrake(base, run)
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
			ctx = contextWithSampleBudget(ctx, newSweepSampleBudget(stickyFailedSampleBudget))
			ctx = contextWithStickyRegrabAutoRepair(ctx, true)

			entry := &storage.Entry{InfoHash: h.nzbID, Name: p2eRelease, Protocol: config.ProtocolNZB}
			c := &candidate{name: p2eRelease, item: &storage.EntryItem{Name: p2eRelease, Files: map[string]*storage.File{
				f.name: {Name: f.name, InfoHash: h.nzbID, Size: int64(len(f.data))},
			}}}
			res := fileResult{name: f.name, infoHash: h.nzbID, healthy: true, protocol: config.ProtocolNZB}

			bodiesBefore := servers[0].counts().Body
			got, handled := h.repair.reconcileStickyFailed(ctx, c, entry, f.name, res)
			bodies := servers[0].counts().Body - bodiesBefore
			verdict := h.u.OverlayVerdict(h.nzbID, f.name)
			t.Logf("handled=%v reason=%q healthy=%v broken=%v bodies=%d verdict_after=%q",
				handled, got.reason, got.healthy, got.broken, bodies, verdict)

			if !holding {
				if bodies == 0 {
					t.Errorf("no BODY fetched with the brake off: the sample must still run")
				}
				if !handled || verdict != overlay.VerdictClean {
					t.Errorf("handled=%v verdict %q, want the recovered file cleared (handled, clean)", handled, verdict)
				}
				return
			}

			if bodies != 0 {
				t.Errorf("%d BODY fetch(es) with the brake holding, want none", bodies)
			}
			if !handled {
				t.Errorf("handled=false: the probe would go on to read the file")
			}
			if got.reason != reasonSweepBrakeHolding || got.healthy || got.broken {
				t.Errorf("reason %q healthy=%v broken=%v, want %q, neither healthy nor broken",
					got.reason, got.healthy, got.broken, reasonSweepBrakeHolding)
			}
			if verdict != overlay.VerdictFailed {
				t.Errorf("verdict after %q, want failed (sticky state unchanged)", verdict)
			}
		})
	}
}
