package storage

import (
	"reflect"
	"testing"
	"time"
)

// TestRepairRunSnapshotCopiesEveryRecordedField fills every exported field of
// a run and checks the snapshot holds the same values in a separate record,
// so a field added to RepairRun later is not left out of API responses.
func TestRepairRunSnapshotCopiesEveryRecordedField(t *testing.T) {
	now := time.Now()
	run := &RepairRun{
		ID:           "run-1",
		Trigger:      RepairTriggerManual,
		Status:       RepairRunRunning,
		Stage:        RepairStageRepairing,
		StartedAt:    now,
		UpdatedAt:    now.Add(time.Second),
		CompletedAt:  now.Add(2 * time.Second),
		Error:        "err",
		CancelReason: "cancel",
		Source:       "fix-broken:1",
	}
	run.Stats.Candidates = 3
	run.Stats.Cleared = 1
	run.MarkHealed("entry")

	rv := reflect.ValueOf(run).Elem()
	for i := 0; i < rv.NumField(); i++ {
		f := rv.Type().Field(i)
		if f.IsExported() && rv.Field(i).IsZero() {
			t.Fatalf("test leaves RepairRun.%s unset; set it so Snapshot is checked for it", f.Name)
		}
	}

	snap := run.Snapshot()
	if snap == run {
		t.Fatal("Snapshot returned the run itself")
	}
	sv := reflect.ValueOf(snap).Elem()
	for i := 0; i < rv.NumField(); i++ {
		f := rv.Type().Field(i)
		if !f.IsExported() {
			continue
		}
		if !reflect.DeepEqual(rv.Field(i).Interface(), sv.Field(i).Interface()) {
			t.Fatalf("Snapshot %s = %v, want %v", f.Name, sv.Field(i).Interface(), rv.Field(i).Interface())
		}
	}

	run.Stats.Cleared++
	run.Status = RepairRunCompleted
	if snap.Stats.Cleared != 1 || snap.Status != RepairRunRunning {
		t.Fatalf("snapshot follows later writes to the run: %+v", snap)
	}
	if snap.WasHealed("entry") {
		t.Fatal("snapshot shares the run's healed set")
	}
	if (*RepairRun)(nil).Snapshot() != nil {
		t.Fatal("nil run gave a non-nil snapshot")
	}
}
