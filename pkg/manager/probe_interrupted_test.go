package manager

import (
	"context"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A sweep stopped mid-entry (StopSchedule, StopRun) must not record the files
// it never probed as healthy, nor stamp the entry decode-verified.
func TestProbeCutShortRecordsNothing(t *testing.T) {
	results := []fileResult{
		{name: "E01", healthy: true},
		{name: "E02", healthy: true},
		{name: "E03", reason: "context_cancelled"},
		{name: "E04", reason: "context_cancelled"},
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	if !probeCutShort(cancelled, results) {
		t.Fatal("a probe stopped before E03/E04 was not detected")
	}
	if probeCutShort(context.Background(), results) {
		t.Fatal("live ctx reported as cut short")
	}
	if probeCutShort(cancelled, results[:2]) {
		t.Fatal("every file probed, then the ctx ended: not cut short")
	}

	verified := time.Now().Add(-48 * time.Hour)
	checked := time.Now().Add(-24 * time.Hour)
	h := &storage.EntryHealth{
		EntryName:        "Show.S01",
		Status:           storage.HealthRepairing,
		PreviousStatus:   storage.HealthHealthy,
		ActiveRunID:      "run-1",
		LastCheckedAt:    checked,
		DecodeVerifiedAt: verified,
	}
	markProbeInterrupted(h, storage.HealthHealthy)
	if h.Status != storage.HealthHealthy || h.ActiveRunID != "" {
		t.Fatalf("status=%v run=%q, want the previous status and no active run", h.Status, h.ActiveRunID)
	}
	if !h.Dirty || !h.IsDue(time.Now(), 7*24*time.Hour) {
		t.Fatal("an interrupted entry must be due for the next sweep")
	}
	if !h.LastCheckedAt.Equal(checked) || !h.DecodeVerifiedAt.Equal(verified) {
		t.Fatal("an interrupted probe changed LastCheckedAt or the decode stamp")
	}
}

// A Stop that lands while a file's probe is still running leaves that probe
// inconclusive, and so "healthy". The entry must keep its previous record and
// stay due, not be recorded as verified.
func TestStopMidProbeKeepsPreviousRecord(t *testing.T) {
	repair, _ := newTestRepairForBrake(t)
	const entry, file = "stopped-mid-probe", "stopped-mid-probe.mkv"
	checked := time.Now().Add(-48 * time.Hour)
	if err := repair.manager.storage.SaveEntryHealth(&storage.EntryHealth{
		EntryName:     entry,
		Status:        storage.HealthUnknown,
		LastCheckedAt: checked,
		LastOKAt:      checked,
	}); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repair.probeFileFn = func(_ context.Context, _ *candidate, name string, _ RepairRunOptions, _ bool) fileResult {
		cancel() // StopRun while the check is reading
		return fileResult{name: name, infoHash: "nzb-stop", protocol: config.ProtocolNZB, healthy: true}
	}
	c := &candidate{name: entry, item: &storage.EntryItem{
		Name:  entry,
		Files: map[string]*storage.File{file: {Name: file, InfoHash: "nzb-stop"}},
	}}
	got, _ := repair.probeEntry(ctx, "run-stop", c, newHealCache(), RepairRunOptions{}, true, &supersessionContext{})
	if got == nil || got.Status != storage.HealthUnknown || len(got.BrokenFiles) != 0 {
		t.Fatalf("returned verdict %+v, want unknown with no broken files", got)
	}

	h, err := repair.manager.storage.GetEntryHealth(entry)
	if err != nil || h == nil {
		t.Fatalf("GetEntryHealth: %v", err)
	}
	if h.Status != storage.HealthUnknown || h.ActiveRunID != "" {
		t.Fatalf("status=%v run=%q, want the previous status and no active run", h.Status, h.ActiveRunID)
	}
	if !h.LastOKAt.Equal(checked) || !h.LastCheckedAt.Equal(checked) {
		t.Fatalf("LastOKAt=%v LastCheckedAt=%v, want both left at %v", h.LastOKAt, h.LastCheckedAt, checked)
	}
	if !h.Dirty || h.DirtyReason == "" {
		t.Fatalf("dirty=%v reason=%q, want the entry due for the next sweep", h.Dirty, h.DirtyReason)
	}
}
