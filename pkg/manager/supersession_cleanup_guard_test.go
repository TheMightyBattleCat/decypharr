package manager

import (
	"context"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// supersededLib is a library with cleanup_superseded on: Kept is the release
// the Arr links to (checked a moment ago, so a sweep does not probe it), and
// Super is a dead release listed broken whose file no Arr references.
type supersededLib struct {
	repair *Repair
	super  *storage.Entry
}

func newSupersededLib(t *testing.T, autoRepair bool) *supersededLib {
	t.Helper()
	repair := newTestRepairWithRealDebrid(t)
	cfg := config.Get()
	old := cfg.Repair
	t.Cleanup(func() { cfg.Repair = old })
	cfg.Repair.Enabled = true
	cfg.Repair.Source = config.RepairSourceManaged
	cfg.Repair.CleanupSuperseded = true
	cfg.Repair.AutoRepair = autoRepair

	libDir, mountDir := t.TempDir(), t.TempDir()
	kept := oldNZBEntry("nzb-kept", "Kept.Movie.2026")
	super := oldNZBEntry("nzb-super", "Super.Movie.2026")
	addEntries(t, repair, kept, super)
	repair.manager.arr.AddOrUpdate(arr.New("radarr", fakeRadarrWithFile(t, libDir, mountDir, kept, "Kept.Movie.2026.mkv"), "key", false, nil, "", ""))

	now := time.Now()
	if err := repair.manager.storage.SaveEntryHealth(&storage.EntryHealth{
		EntryName: kept.GetFolder(), Status: storage.HealthHealthy, LastCheckedAt: now, LastOKAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := repair.manager.storage.SaveEntryHealth(brokenHealthFor(super)); err != nil {
		t.Fatal(err)
	}
	return &supersededLib{repair: repair, super: super}
}

// superPresent says whether Super's entry is still stored; it also checks
// the broken record went (clearing it is allowed in every mode).
func (l *supersededLib) superPresent(t *testing.T) bool {
	t.Helper()
	l.repair.runWG.Wait()
	if h, _ := l.repair.manager.storage.GetEntryHealth(l.super.GetFolder()); h != nil && h.Status == storage.HealthBroken {
		t.Errorf("Super still listed broken: %+v", h)
	}
	e, err := l.repair.manager.storage.Get(l.super.InfoHash)
	return err == nil && e != nil
}

func (l *supersededLib) sweep(t *testing.T, opts RepairRunOptions) {
	t.Helper()
	if _, err := l.repair.RunNow(opts); err != nil {
		t.Fatalf("RunNow: %v", err)
	}
}

// With cleanup_superseded on, the supersession clean-up deletes an entry
// only when the run may heal: not in a check-only sweep (config or the run's
// option), not during the post-restore hold (sweep, Fix, Clear replaced),
// and not in a Recheck without fix. Clearing the broken record stays. The
// controls (auto-repair on, no hold) still delete it.
func TestSupersessionCleanupDeletesOnlyWhenTheRunMayHeal(t *testing.T) {
	off := false
	ctx := context.Background()
	cases := []struct {
		name       string
		autoRepair bool
		hold       bool
		act        func(t *testing.T, l *supersededLib)
		wantKept   bool
	}{
		{"sweep config auto_repair off", false, false, func(t *testing.T, l *supersededLib) {
			l.sweep(t, RepairRunOptions{})
		}, true},
		{"sweep run option auto-repair off", true, false, func(t *testing.T, l *supersededLib) {
			l.sweep(t, RepairRunOptions{AutoRepair: &off})
		}, true},
		{"sweep post-restore hold", true, true, func(t *testing.T, l *supersededLib) {
			l.sweep(t, RepairRunOptions{})
		}, true},
		{"recheck fix=false", true, false, func(t *testing.T, l *supersededLib) {
			if _, err := l.repair.RecheckEntry(ctx, l.super.GetFolder(), false); err != nil {
				t.Fatalf("RecheckEntry: %v", err)
			}
		}, true},
		{"recheck fix=true post-restore hold", true, true, func(t *testing.T, l *supersededLib) {
			if _, err := l.repair.RecheckEntry(ctx, l.super.GetFolder(), true); err != nil {
				t.Fatalf("RecheckEntry: %v", err)
			}
		}, true},
		{"fix post-restore hold", true, true, func(t *testing.T, l *supersededLib) {
			if _, err := l.repair.FixBroken(ctx, []string{l.super.GetFolder()}); err != nil {
				t.Fatalf("FixBroken: %v", err)
			}
		}, true},
		{"clear replaced post-restore hold", true, true, func(t *testing.T, l *supersededLib) {
			if _, err := l.repair.ClearSuperseded(ctx); err != nil {
				t.Fatalf("ClearSuperseded: %v", err)
			}
		}, true},

		{"control: sweep auto-repair on", true, false, func(t *testing.T, l *supersededLib) {
			l.sweep(t, RepairRunOptions{})
		}, false},
		{"control: recheck fix=true", true, false, func(t *testing.T, l *supersededLib) {
			if _, err := l.repair.RecheckEntry(ctx, l.super.GetFolder(), true); err != nil {
				t.Fatalf("RecheckEntry: %v", err)
			}
		}, false},
		{"control: clear replaced", true, false, func(t *testing.T, l *supersededLib) {
			if _, err := l.repair.ClearSuperseded(ctx); err != nil {
				t.Fatalf("ClearSuperseded: %v", err)
			}
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := newSupersededLib(t, tc.autoRepair)
			holdOn(t, tc.hold)
			if got := l.repair.manager.PostRestoreHold(); got != tc.hold {
				t.Fatalf("hold %v, want %v", got, tc.hold)
			}
			tc.act(t, l)
			if got := l.superPresent(t); got != tc.wantKept {
				t.Errorf("Super entry present=%v, want %v", got, tc.wantKept)
			}
		})
	}
}
