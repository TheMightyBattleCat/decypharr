package storage

import (
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"google.golang.org/protobuf/proto"
)

// At start the name index is brought in step with the entries store: an
// interrupted save or delete must not leave a folder listed that opens empty,
// nor a name no entry backs.

func reconcileOpen(t *testing.T, dir string) *Storage {
	t.Helper()
	s, err := NewStorage(dir)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	return s
}

func reconcileEntry(hash, name string, files ...string) *Entry {
	e := &Entry{InfoHash: hash, Name: name, Protocol: config.ProtocolNZB, Category: "sonarr", IsComplete: true,
		AddedOn: time.Unix(1700000000, 0), Files: map[string]*File{}}
	for i, f := range files {
		e.Files[f] = &File{Name: f, Size: int64(100 + i), InfoHash: hash, AddedOn: time.Unix(1700000000, 0)}
	}
	return e
}

// putEntryOnly writes the entry record without its name-index record, as an
// interrupted save leaves it. folder is the folder name saved with it.
func putEntryOnly(t *testing.T, s *Storage, key string, e *Entry, folder string) {
	t.Helper()
	data, err := proto.Marshal(EntryToProto(e))
	if err != nil {
		t.Fatal(err)
	}
	opts := entryPutOptions(e)
	opts.Attributes[attributeName] = folder
	if err := s.entries.Put(key, data, opts); err != nil {
		t.Fatal(err)
	}
}

func itemFileNames(t *testing.T, s *Storage, folder string) map[string]string {
	t.Helper()
	item, err := s.GetEntryItem(folder)
	if err != nil {
		return nil
	}
	out := map[string]string{}
	for n, f := range item.Files {
		out[n] = f.InfoHash
	}
	return out
}

func TestStartRefilesAnEntryMissingFromTheNameIndex(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	dir := t.TempDir()
	s := reconcileOpen(t, dir)
	e := reconcileEntry("h-lost", "Lost.Release", "a.mkv", "b.mkv")
	putEntryOnly(t, s, e.InfoHash, e, e.GetFolder())
	if itemFileNames(t, s, "Lost.Release") != nil {
		t.Fatal("setup: the name index already has the folder")
	}
	_ = s.Close()

	s = reconcileOpen(t, dir)
	defer s.Close()
	got := itemFileNames(t, s, "Lost.Release")
	if got["a.mkv"] != "h-lost" || got["b.mkv"] != "h-lost" {
		t.Errorf("after restart the folder record = %v, want a.mkv and b.mkv from h-lost", got)
	}
}

func TestStartRefilesALiveFileMissingFromItsFolder(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	dir := t.TempDir()
	s := reconcileOpen(t, dir)
	if err := s.AddOrUpdate(reconcileEntry("h-part", "Part.Release", "a.mkv")); err != nil {
		t.Fatal(err)
	}
	// The entry gains b.mkv; the name-index write of that save was lost.
	e := reconcileEntry("h-part", "Part.Release", "a.mkv", "b.mkv")
	putEntryOnly(t, s, e.InfoHash, e, e.GetFolder())
	// A deleted file missing from its folder is not a reason to refile.
	g := reconcileEntry("h-gone", "Gone.Release", "a.mkv")
	if err := s.AddOrUpdate(g); err != nil {
		t.Fatal(err)
	}
	g.Files["old.mkv"] = &File{Name: "old.mkv", Size: 1, InfoHash: "h-gone", Deleted: true}
	putEntryOnly(t, s, g.InfoHash, g, g.GetFolder())
	_ = s.Close()

	s = reconcileOpen(t, dir)
	defer s.Close()
	if got := itemFileNames(t, s, "Part.Release"); got["b.mkv"] != "h-part" || got["a.mkv"] != "h-part" {
		t.Errorf("after restart Part.Release = %v, want a.mkv and b.mkv", got)
	}
	if got := itemFileNames(t, s, "Gone.Release"); len(got) != 1 || got["a.mkv"] != "h-gone" {
		t.Errorf("after restart Gone.Release = %v, want only a.mkv (a deleted file must not be filed again)", got)
	}
}

func TestStartDropsAFolderRecordNoEntryBacks(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	dir := t.TempDir()
	s := reconcileOpen(t, dir)
	// Left by a delete whose name-index write failed.
	if err := s.UpdateItem(&EntryItem{Name: "Stale.Release", Files: map[string]*File{
		"s.mkv": {Name: "s.mkv", Size: 1, InfoHash: "h-stale"}}}); err != nil {
		t.Fatal(err)
	}
	// A season split out of a pack: its rows carry the pack's id, which is
	// not stored; the season entry lists the folder.
	season := reconcileEntry("h-season2", "Show.S02", "e1.mkv")
	season.Files["e1.mkv"].InfoHash = "h-pack"
	if err := s.AddOrUpdate(season); err != nil {
		t.Fatal(err)
	}
	// A folder no entry lists by name, whose row names a stored entry.
	if err := s.AddOrUpdate(reconcileEntry("h-other", "Other.Release", "o.mkv")); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateItem(&EntryItem{Name: "Other.Alias", Files: map[string]*File{
		"o.mkv": {Name: "o.mkv", Size: 1, InfoHash: "h-other"}}}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s = reconcileOpen(t, dir)
	defer s.Close()
	if got := itemFileNames(t, s, "Stale.Release"); got != nil {
		t.Errorf("after restart the orphan folder record is still there: %v", got)
	}
	if got := itemFileNames(t, s, "Show.S02"); got["e1.mkv"] != "h-pack" {
		t.Errorf("after restart the split season's folder = %v, want e1.mkv carrying the pack id", got)
	}
	if got := itemFileNames(t, s, "Other.Alias"); got["o.mkv"] != "h-other" {
		t.Errorf("after restart a folder whose row names a stored entry was dropped: %v", got)
	}
}

func TestStartLeavesEntriesSavedUnderAnotherNamingAndSpecialKeys(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	dir := t.TempDir()
	s := reconcileOpen(t, dir)
	// Saved while another folder naming was set: its folder is not the one
	// the running naming gives.
	e := reconcileEntry("h-renamed", "New.Name", "a.mkv")
	putEntryOnly(t, s, e.InfoHash, e, "Old.Folder")
	special := reconcileEntry("h-special", "Special", "x.mkv")
	putEntryOnly(t, s, "__marker", special, "Special")
	_ = s.Close()

	s = reconcileOpen(t, dir)
	defer s.Close()
	if got := itemFileNames(t, s, "New.Name"); got != nil {
		t.Errorf("an entry saved under another naming was filed under the running naming: %v", got)
	}
	if got := itemFileNames(t, s, "Special"); got != nil {
		t.Errorf("a special key was filed in the name index: %v", got)
	}
}

// A restore's staging and check opens compare the stores with what the
// import wrote: OpenStaged leaves the name index as it found it. The pass
// names each folder it drops, for the start-up log.
func TestOpenStagedLeavesTheNameIndexAlone(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	dir := t.TempDir()
	s := reconcileOpen(t, dir)
	e := reconcileEntry("h-lost", "Lost.Release", "a.mkv")
	putEntryOnly(t, s, e.InfoHash, e, e.GetFolder())
	if err := s.UpdateItem(&EntryItem{Name: "Stale.Release", Files: map[string]*File{
		"s.mkv": {Name: "s.mkv", Size: 1, InfoHash: "h-stale"}}}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s, err := OpenStaged(dir)
	if err != nil {
		t.Fatalf("OpenStaged: %v", err)
	}
	defer s.Close()
	if got := itemFileNames(t, s, "Lost.Release"); got != nil {
		t.Errorf("OpenStaged refiled the entry: %v", got)
	}
	if got := itemFileNames(t, s, "Stale.Release"); got["s.mkv"] != "h-stale" {
		t.Errorf("OpenStaged dropped the orphan folder record: %v", got)
	}

	refiled, dropped, err := s.reconcileEntryItems()
	if err != nil {
		t.Fatal(err)
	}
	if refiled != 1 || len(dropped) != 1 || dropped[0] != "Stale.Release" {
		t.Errorf("pass refiled %d and dropped %v, want 1 and [Stale.Release]", refiled, dropped)
	}
}
