package overlay

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// diskManifest reads id's manifest file as it is on disk, bypassing the
// decisions the store holds in memory. ok is false when there is none.
func diskManifest(t *testing.T, s *Store, id string) (m Manifest, ok bool) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(testEntryDir(t, s, id), manifestFileName))
	if os.IsNotExist(err) {
		return Manifest{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("decode manifest on disk: %v", err)
	}
	return m, true
}

func countStatus(fe *FileEntry, st SegmentStatus) int {
	if fe == nil {
		return 0
	}
	n := 0
	for _, d := range fe.DeadSegments {
		if d.Status == st {
			n++
		}
	}
	return n
}

// abandonStore stops s's flush timers without writing anything, as a crash
// would.
func abandonStore(s *Store) {
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	for _, p := range s.pend {
		if p.timer != nil {
			p.timer.Stop()
		}
	}
}

const (
	heldID   = "nzb-held"
	heldFile = "movie.mkv"
	heldSize = 1 << 30
	heldSegs = 10000
)

// A viewer's read that meets a run of 64 newly dead segments used to wait on
// one fsynced manifest write per segment. The decisions are now held in
// memory and written together: the run costs a couple of writes (the first
// pad, and the switch to failed, which starts a repair), every load sees all
// 64 at once, and Close puts all 64 on disk.
func TestViewerPadRunWritesManifestOnlyAFewTimes(t *testing.T) {
	s := newTestStore(t)
	s.saveWindow = time.Hour // only the forced writes happen inside the test

	before := s.manifestWrites.Load()
	for i := range 64 {
		seg := 1000 + i
		gen := s.ManifestGeneration(heldID)
		if d, _ := s.DecideForViewer(heldID, heldFile, seg, "", 1000, heldSize, heldSegs); d != DecisionPad {
			t.Fatalf("viewer seg %d: %v, want pad", seg, d)
		}
		if s.ManifestGeneration(heldID) == gen {
			t.Fatalf("seg %d: the decision left the manifest generation unchanged; caches keyed on it go stale", seg)
		}
		if seg == 1004 {
			// The fifth in a row breaks the run cap: the file goes failed.
			if m, ok := diskManifest(t, s, heldID); !ok || m.Files[heldFile] == nil || m.Files[heldFile].Verdict != VerdictFailed {
				t.Fatalf("after the run cap broke: manifest on disk %+v (present %v), want verdict failed written at once", m.Files[heldFile], ok)
			}
		}
	}
	if w := s.manifestWrites.Load() - before; w > 3 {
		t.Errorf("64 pads in one read wrote the manifest %d times, want at most 3", w)
	}

	m, err := s.GetManifest(heldID)
	if err != nil {
		t.Fatal(err)
	}
	if fe := m.Files[heldFile]; countStatus(fe, StatusPadded) != 64 || fe.Verdict != VerdictFailed {
		t.Fatalf("store's view before the flush: %d padded, verdict %v; want 64, failed", countStatus(fe, StatusPadded), fe.Verdict)
	}
	if pending, err := s.PendingRepair(heldID); err != nil || len(pending[heldFile]) != 64 {
		t.Fatalf("PendingRepair before the flush: %d records, err %v; want 64", len(pending[heldFile]), err)
	}

	s.Close()
	disk, ok := diskManifest(t, s, heldID)
	if !ok {
		t.Fatal("no manifest on disk after Close")
	}
	if fe := disk.Files[heldFile]; countStatus(fe, StatusPadded) != 64 || fe.Verdict != VerdictFailed {
		t.Fatalf("manifest on disk after Close: %d padded, verdict %v; want 64, failed", countStatus(fe, StatusPadded), fe.Verdict)
	}
}

// Held decisions reach the disk when the window ends, without a Close.
func TestHeldPadDecisionsWrittenWhenWindowEnds(t *testing.T) {
	s := newTestStore(t)
	s.saveWindow = 20 * time.Millisecond

	for seg := 1000; seg < 1004; seg++ {
		if d, v := s.Decide(heldID, heldFile, seg, "", 1000, heldSize, heldSegs); d != DecisionPad || v != VerdictDegraded {
			t.Fatalf("seg %d: %v/%v, want pad/degraded", seg, d, v)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		disk, _ := diskManifest(t, s, heldID)
		if countStatus(disk.Files[heldFile], StatusPadded) == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("held decisions not written 5 s after a 20 ms window: on disk %+v", disk.Files[heldFile])
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A crash loses the decisions held in memory; the next read of those
// segments decides them again, the same way.
func TestHeldPadDecisionsLostInACrashAreDecidedAgain(t *testing.T) {
	root := t.TempDir()
	s1, err := NewStore(root, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	s1.saveWindow = time.Hour
	for seg := 1000; seg < 1004; seg++ {
		if d, _ := s1.Decide(heldID, heldFile, seg, "", 1000, heldSize, heldSegs); d != DecisionPad {
			t.Fatalf("seg %d: %v, want pad", seg, d)
		}
	}
	abandonStore(s1) // crash: no Close

	s2, err := NewStore(root, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s2.Close)
	m, err := s2.GetManifest(heldID)
	if err != nil {
		t.Fatal(err)
	}
	if got := countStatus(m.Files[heldFile], StatusPadded); got != 1 {
		t.Fatalf("after the crash: %d padded on disk, want 1 (the first decision, written at once)", got)
	}
	for seg := 1000; seg < 1004; seg++ {
		if d, v := s2.Decide(heldID, heldFile, seg, "", 1000, heldSize, heldSegs); d != DecisionPad || v != VerdictDegraded {
			t.Fatalf("seg %d after restart: %v/%v, want pad/degraded again", seg, d, v)
		}
	}
	if m, _ = s2.GetManifest(heldID); countStatus(m.Files[heldFile], StatusPadded) != 4 {
		t.Fatalf("after deciding again: %+v, want 4 padded", m.Files[heldFile])
	}
}

// Deleting an entry drops its held decisions: a later flush must not bring
// the manifest back.
func TestDeleteEntryDropsHeldPadDecisions(t *testing.T) {
	s := newTestStore(t)
	s.saveWindow = time.Hour
	for seg := 1000; seg < 1003; seg++ {
		if d, _ := s.Decide(heldID, heldFile, seg, "", 1000, heldSize, heldSegs); d != DecisionPad {
			t.Fatalf("seg %d: %v, want pad", seg, d)
		}
	}
	if err := s.DeleteEntry(heldID); err != nil {
		t.Fatal(err)
	}
	s.flush(heldID)
	s.Close()
	if s.EntryExists(heldID) {
		t.Fatal("overlay directory came back after DeleteEntry")
	}
	if m, err := s.GetManifest(heldID); err != nil || len(m.Files) != 0 {
		t.Fatalf("manifest after DeleteEntry: %+v, %v; want empty", m.Files, err)
	}
}
