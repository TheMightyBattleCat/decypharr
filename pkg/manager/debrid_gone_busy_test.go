package manager

import (
	"context"
	"strings"
	"testing"
)

// While another repair run holds the slot, a Fix debrid-gone batch is
// refused with "already running" (the API answers that with 409) before the
// Arr libraries are listed, and deletes and marks nothing. The batch's own
// slot is released when it ends, so the next press is not refused.
func TestFixDebridGoneRefusedWhileARunIsActive(t *testing.T) {
	repair := newTestRepairWithRealDebrid(t)
	orphan := torrentEntry("h5", "Orphan", "torbox", "torbox")
	marked := torrentEntry("h2", "TB", "torbox", "torbox")
	addEntries(t, repair, orphan, marked)
	refs := debridGoneRefs{repair: refsTo(marked), skipRepair: map[string]map[string]string{}}

	repair.mu.Lock()
	repair.activeRunID = "run-busy"
	repair.mu.Unlock()
	// No Arr is configured: a call that got past the busy check would fail
	// on the listing instead, without "already running".
	for name, call := range map[string]func() error{
		"FixDebridGone": func() error {
			_, err := repair.FixDebridGone(context.Background(), DebridGoneFixOptions{Delete: true})
			return err
		},
		"fixDebridGone": func() error {
			_, err := repair.fixDebridGone(context.Background(), refs, DebridGoneFixOptions{Delete: true})
			return err
		},
	} {
		if err := call(); err == nil || !strings.Contains(err.Error(), "already running") || !strings.Contains(err.Error(), "run-busy") {
			t.Fatalf("%s during run-busy: %v, want refused as already running", name, err)
		}
	}
	if e, err := repair.manager.GetEntry("h5"); err != nil || e == nil {
		t.Fatalf("orphan deleted while another run was active: %v", err)
	}
	if h, _ := repair.manager.storage.GetEntryHealth("TB"); h != nil && len(h.BrokenFiles) != 0 {
		t.Fatalf("entry marked while another run was active: %+v", h)
	}
	repair.mu.Lock()
	id := repair.activeRunID
	repair.mu.Unlock()
	if id != "run-busy" {
		t.Fatalf("active run %q after the refusals, want run-busy kept", id)
	}

	// Once the slot is free the batch runs and gives the slot back.
	repair.mu.Lock()
	repair.activeRunID = ""
	repair.mu.Unlock()
	fixed, err := repair.fixDebridGone(context.Background(), refs, DebridGoneFixOptions{Delete: true})
	if err != nil {
		t.Fatalf("fixDebridGone with the slot free: %v", err)
	}
	repair.runWG.Wait()
	if fixed.Deleted != 1 || fixed.Marked != 1 {
		t.Fatalf("fixed %+v, want the orphan deleted and TB marked", fixed)
	}
	repair.mu.Lock()
	id = repair.activeRunID
	repair.mu.Unlock()
	if id == debridGoneRunID {
		t.Fatal("the batch kept the run slot after it ended")
	}
}
