package manager

import (
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func clearNamelessVerdict(t *testing.T, m *Manager, folder, file string) (*storage.RepairRun, *storage.EntryHealth) {
	t.Helper()
	r := &Repair{manager: m, logger: zerolog.Nop()}
	h := &storage.EntryHealth{
		EntryName: folder, Protocol: config.ProtocolNZB, Status: storage.HealthBroken,
		BrokenFiles: []storage.BrokenFile{{EntryName: folder, FileName: file, Protocol: config.ProtocolNZB, Reason: "playback body missing (430)"}},
	}
	healths := xsync.NewMap[string, *storage.EntryHealth]()
	healths.Store(folder, h)
	run := &storage.RepairRun{}
	r.clearBroken(t.Context(), run, healths)
	return run, h
}

func assertEntryFileLive(t *testing.T, m *Manager, hash, file string) {
	t.Helper()
	e, err := m.GetEntry(hash)
	if err != nil || e == nil {
		t.Fatalf("entry %s is gone: %v", hash, err)
	}
	if f := e.Files[file]; f == nil || f.Deleted {
		t.Errorf("entry %s no longer serves %s: %+v", hash, file, f)
	}
}

// A verdict with no InfoHash (made before verdicts carried one) does not
// say which copy it was made on. With a same-name twin stored, Clear broken
// refuses it: both copies stay, and the verdict stays listed as failed
// rather than counted cleared.
func TestClearBrokenNamelessVerdictWithTwinRefuses(t *testing.T) {
	m := newTestManager(t)
	oldHash, newHash, folder, file := addSameNameTwins(t, m)

	run, h := clearNamelessVerdict(t, m, folder, file)

	if run.Stats.Cleared != 0 || run.Stats.RepairFailed != 1 {
		t.Errorf("cleared %d failed %d, want 0 and 1", run.Stats.Cleared, run.Stats.RepairFailed)
	}
	if len(h.BrokenFiles) != 1 || h.BrokenFiles[0].FileName != file {
		t.Errorf("the refused verdict is no longer listed: %+v", h.BrokenFiles)
	}
	assertEntryFileLive(t, m, oldHash, file)
	assertEntryFileLive(t, m, newHash, file)
	if item, err := m.storage.GetEntryItem(folder); err != nil || item.Files[file] == nil || item.Files[file].Deleted || item.Files[file].InfoHash != newHash {
		t.Errorf("the name no longer serves the newer copy: %+v %v", item, err)
	}
}

// With one stored entry of that name the copy is not in doubt, so the
// nameless verdict still clears.
func TestClearBrokenNamelessVerdictSingleEntryClears(t *testing.T) {
	m := newTestManager(t)
	oldHash, newHash, folder, file := addSameNameTwins(t, m)
	if err := m.DeleteEntry(oldHash, false); err != nil {
		t.Fatal(err)
	}

	run, h := clearNamelessVerdict(t, m, folder, file)

	if run.Stats.Cleared != 1 || run.Stats.RepairFailed != 0 {
		t.Errorf("cleared %d failed %d, want 1 and 0", run.Stats.Cleared, run.Stats.RepairFailed)
	}
	if len(h.BrokenFiles) != 0 {
		t.Errorf("the verdict is still listed: %+v", h.BrokenFiles)
	}
	if ok, _ := m.storage.Exists(newHash); ok {
		t.Errorf("the only copy's single file was cleared but its entry is still stored")
	}
}

// Deleting one twin forgets only the library paths that twin recorded; the
// other's stay resolvable. A record made before records kept an InfoHash is
// kept while a same-name entry is left, and goes with the last one.
func TestDeleteEntryKeepsTwinLibraryPaths(t *testing.T) {
	m := newTestManager(t)
	oldHash, newHash, folder, file := addSameNameTwins(t, m)
	oldPath := "/library/movies/Twin Movie (2021)/old.mkv"
	newPath := "/library/movies/Twin Movie (2021)/new.mkv"
	legacyPath := "/library/movies/Twin Movie (2021)/legacy.mkv"
	m.arrLibraryMap.record(arrLibraryMapEntry{EntryName: folder, FileName: file, InfoHash: oldHash}, oldPath)
	m.arrLibraryMap.record(arrLibraryMapEntry{EntryName: folder, FileName: file, InfoHash: newHash}, newPath)
	m.arrLibraryMap.record(arrLibraryMapEntry{EntryName: folder, FileName: file}, legacyPath)

	if err := m.DeleteEntry(oldHash, false); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.arrLibraryMap.lookup(oldPath); ok {
		t.Errorf("the deleted twin's own path is still recorded")
	}
	if rec, ok := m.arrLibraryMap.lookup(newPath); !ok || rec.InfoHash != newHash {
		t.Errorf("the other twin's path was forgotten: %+v %v", rec, ok)
	}
	if _, ok := m.arrLibraryMap.lookup(legacyPath); !ok {
		t.Errorf("a nameless record was dropped while a same-name entry is left")
	}

	if err := m.DeleteEntry(newHash, false); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{newPath, legacyPath} {
		if _, ok := m.arrLibraryMap.lookup(p); ok {
			t.Errorf("%s is still recorded after the last entry of the name went", p)
		}
	}
}
