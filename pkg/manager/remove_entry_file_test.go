package manager

import (
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// addSameNameTwins stores an old copy and a newer same-name re-grab of one
// release (different NZB ids). The merged item names the newer copy.
func addSameNameTwins(t *testing.T, m *Manager) (oldHash, newHash, folder, file string) {
	t.Helper()
	folder, file = "Twin.Movie.2021.1080p", "Twin.Movie.2021.1080p.mkv"
	oldHash, newHash = "old-copy-hash", "new-copy-hash"
	addTestEntry(t, m, &storage.Entry{
		InfoHash: oldHash, Name: folder, Protocol: config.ProtocolNZB,
		CreatedAt: time.Now().Add(-time.Hour),
		Files:     map[string]*storage.File{file: {Name: file, Size: 100, InfoHash: oldHash, AddedOn: time.Now().Add(-time.Hour)}},
	})
	addTestEntry(t, m, &storage.Entry{
		InfoHash: newHash, Name: folder, Protocol: config.ProtocolNZB,
		CreatedAt: time.Now(),
		Files:     map[string]*storage.File{file: {Name: file, Size: 200, InfoHash: newHash, AddedOn: time.Now()}},
	})
	item, err := m.storage.GetEntryItem(folder)
	if err != nil || item.Files[file] == nil || item.Files[file].InfoHash != newHash {
		t.Fatalf("setup: the merged item does not name the newer copy: %+v %v", item, err)
	}
	return
}

func assertNewCopyServed(t *testing.T, m *Manager, oldHash, newHash, folder, file string) {
	t.Helper()
	if ok, _ := m.storage.Exists(oldHash); ok {
		t.Errorf("the old copy the delete named is still stored")
	}
	if ok, _ := m.storage.Exists(newHash); !ok {
		t.Fatalf("the newer same-name copy was deleted")
	}
	item, err := m.storage.GetEntryItem(folder)
	if err != nil {
		t.Fatalf("the newer copy's item is gone: %v", err)
	}
	f := item.Files[file]
	if f == nil || f.InfoHash != newHash || f.Deleted {
		t.Errorf("the name no longer serves the newer copy: %+v", f)
	}
	if got, err := m.GetEntryByName(folder, file); err != nil || got.InfoHash != newHash {
		t.Errorf("GetEntryByName = %v, %v; want the newer copy", got, err)
	}
}

// An Arr delete for the old copy of a release (resolved by its id) removes
// that copy only; the same-name re-grab the merged item names stays served.
func TestArrWebhookDeleteOfOldCopyKeepsSameNameRegrab(t *testing.T) {
	m := newTestManager(t)
	oldHash, newHash, folder, file := addSameNameTwins(t, m)

	action, _, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: oldHash, DeleteReason: "upgrade", FileName: file})
	if action != "entry-deleted" && action != "cache-kept-twin" {
		t.Errorf("action = %q, want the old copy torn down", action)
	}
	assertNewCopyServed(t, m, oldHash, newHash, folder, file)
}

// Clear broken removes the copy the verdict was made on: a re-grab that
// landed under the same name before the clear stays served, and the broken
// copy's entry goes.
func TestClearBrokenKeepsSameNameRegrab(t *testing.T) {
	m := newTestManager(t)
	oldHash, newHash, folder, file := addSameNameTwins(t, m)
	r := &Repair{manager: m, logger: zerolog.Nop()}

	healths := xsync.NewMap[string, *storage.EntryHealth]()
	healths.Store(folder, &storage.EntryHealth{
		EntryName: folder, Protocol: config.ProtocolNZB, Status: storage.HealthBroken,
		BrokenFiles: []storage.BrokenFile{{EntryName: folder, FileName: file, InfoHash: oldHash, Protocol: config.ProtocolNZB, Reason: "dead"}},
	})
	run := &storage.RepairRun{}
	r.clearBroken(t.Context(), run, healths)

	if run.Stats.Cleared != 1 || run.Stats.RepairFailed != 0 {
		t.Errorf("cleared %d failed %d, want 1 and 0", run.Stats.Cleared, run.Stats.RepairFailed)
	}
	assertNewCopyServed(t, m, oldHash, newHash, folder, file)
}

// addSplitPack stores a two-season pack split into seasons the way
// convertToMultiSeason does: each season has a generated InfoHash, its files
// carry the pack's id, and the pack entry stays stored with every file.
func addSplitPack(t *testing.T, m *Manager) (parent, s1, s2 *storage.Entry) {
	t.Helper()
	const id = "multi-pack-nzb-id"
	at := time.Now().Add(-time.Hour)
	f := func(name string) *storage.File {
		return &storage.File{Name: name, Size: 10, InfoHash: id, AddedOn: at}
	}
	eps := map[int][]string{
		1: {"Multi.Show.S01E01.mkv", "Multi.Show.S01E02.mkv"},
		2: {"Multi.Show.S02E01.mkv", "Multi.Show.S02E02.mkv"},
	}
	parent = &storage.Entry{InfoHash: id, Name: "Multi.Show.S01-S02", Protocol: config.ProtocolNZB, IsComplete: true, Files: map[string]*storage.File{}}
	seasons := map[int]*storage.Entry{}
	for n, names := range eps {
		season := &storage.Entry{InfoHash: generateSeasonHash(id, n), Name: map[int]string{1: "Multi.Show.S01", 2: "Multi.Show.S02"}[n],
			Protocol: config.ProtocolNZB, IsComplete: true, Files: map[string]*storage.File{}}
		for _, name := range names {
			season.Files[name] = f(name)
			parent.Files[name] = f(name)
		}
		seasons[n] = season
	}
	addTestEntry(t, m, parent)
	addTestEntry(t, m, seasons[1])
	addTestEntry(t, m, seasons[2])
	if SplitSeasonParentID(seasons[1]) != id {
		t.Fatalf("setup: season 1 is not a split season of the pack")
	}
	return parent, seasons[1], seasons[2]
}

func assertSeasonServed(t *testing.T, m *Manager, season *storage.Entry) {
	t.Helper()
	if ok, _ := m.storage.Exists(season.InfoHash); !ok {
		t.Fatalf("season %s was deleted", season.Name)
	}
	item, err := m.storage.GetEntryItem(season.Name)
	if err != nil {
		t.Fatalf("season %s's item is gone: %v", season.Name, err)
	}
	for name := range season.Files {
		if f := item.Files[name]; f == nil || f.Deleted {
			t.Errorf("season %s file %s no longer served: %+v", season.Name, name, f)
		}
		if _, err := m.GetEntryByName(season.Name, name); err != nil {
			t.Errorf("season %s file %s does not resolve: %v", season.Name, name, err)
		}
	}
}

func assertSplitSeasonDelete(t *testing.T, m *Manager, remove func(season *storage.Entry, file string) error) {
	t.Helper()
	parent, s1, s2 := addSplitPack(t, m)
	for name := range s1.Files {
		if err := remove(s1, name); err != nil {
			t.Fatalf("remove %s: %v", name, err)
		}
	}
	if ok, _ := m.storage.Exists(s1.InfoHash); ok {
		t.Errorf("season 1's entry is still stored after both its files were removed")
	}
	if _, err := m.storage.GetEntryItem(s1.Name); err == nil {
		t.Errorf("season 1's folder is still in the name index")
	}
	if ok, _ := m.storage.Exists(parent.InfoHash); !ok {
		t.Fatalf("the pack entry went while season 2 still serves its files")
	}
	assertSeasonServed(t, m, s2)

	for name := range s2.Files {
		if err := remove(s2, name); err != nil {
			t.Fatalf("remove %s: %v", name, err)
		}
	}
	if ok, _ := m.storage.Exists(s2.InfoHash); ok {
		t.Errorf("season 2's entry is still stored after both its files were removed")
	}
	if ok, _ := m.storage.Exists(parent.InfoHash); ok {
		t.Errorf("the pack entry is still stored after its last season went")
	}
}

// Deleting one season's files through the mount (WebDAV/FUSE) removes that
// season's entry only; the pack stays until its last season goes.
func TestRemoveTorrentFileSplitSeasonKeepsOtherSeason(t *testing.T) {
	m := newTestManager(t)
	assertSplitSeasonDelete(t, m, func(season *storage.Entry, file string) error {
		return m.RemoveTorrentFile(season.Name, file)
	})
}

// The same through the Arr webhook, resolved by the season's id.
func TestArrWebhookSplitSeasonDeleteKeepsOtherSeason(t *testing.T) {
	m := newTestManager(t)
	assertSplitSeasonDelete(t, m, func(season *storage.Entry, file string) error {
		if action, _, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: season.InfoHash, FileName: file}); action == "already-gone" || action == "no-match" {
			t.Errorf("webhook delete of %s: %q", file, action)
		}
		return nil
	})
}

// The Arr knows only the pack's id: a webhook naming it for a season's
// episode removes the file from the season that serves it, not from the
// pack's record, and the pack goes with its last season.
func TestArrWebhookPackIDDeletesFromTheSplitSeason(t *testing.T) {
	m := newTestManager(t)
	parent, s1, s2 := addSplitPack(t, m)
	const ep = "Multi.Show.S02E01.mkv"

	action, name, matchedBy := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: parent.InfoHash, FileName: ep})
	if action != "file-removed" || name != s2.Name || matchedBy != "downloadId" {
		t.Errorf("webhook = %q %q %q, want file-removed on %s by downloadId", action, name, matchedBy, s2.Name)
	}
	got, err := m.GetEntry(s2.InfoHash)
	if err != nil {
		t.Fatalf("season 2 is gone: %v", err)
	}
	if f := got.Files[ep]; f == nil || !f.Deleted {
		t.Errorf("season 2's record still serves %s: %+v", ep, f)
	}
	item, err := m.storage.GetEntryItem(s2.Name)
	if err != nil {
		t.Fatalf("season 2's item is gone: %v", err)
	}
	if f := item.Files[ep]; f == nil || !f.Deleted {
		t.Errorf("season 2's folder still serves %s: %+v", ep, f)
	}
	if f := item.Files["Multi.Show.S02E02.mkv"]; f == nil || f.Deleted {
		t.Errorf("season 2's other episode is no longer served: %+v", f)
	}
	assertSeasonServed(t, m, s1)
	pack, err := m.GetEntry(parent.InfoHash)
	if err != nil {
		t.Fatalf("the pack entry went while its seasons still serve files: %v", err)
	}
	for n, f := range pack.Files {
		if f == nil || f.Deleted {
			t.Errorf("the pack's record marks %s deleted; the season owns it", n)
		}
	}

	// A repeat delivery finds the season's copy already gone.
	if action, _, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: parent.InfoHash, FileName: ep}); action != "already-gone" {
		t.Errorf("repeat webhook = %q, want already-gone", action)
	}
}

// Every episode deleted through webhooks naming the pack's id: each season
// goes with its last file, and the pack with its last season.
func TestArrWebhookPackIDSplitSeasonDeleteKeepsOtherSeason(t *testing.T) {
	m := newTestManager(t)
	assertSplitSeasonDelete(t, m, func(season *storage.Entry, file string) error {
		pack := SplitSeasonParentID(season)
		if action, name, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: pack, FileName: file}); action == "already-gone" || action == "no-match" || name != season.Name {
			t.Errorf("webhook delete of %s by the pack id: %q on %q, want %q", file, action, name, season.Name)
		}
		return nil
	})
}

// Control: a webhook naming an unsplit entry's id removes the file from
// that entry; its other file stays served.
func TestArrWebhookUnsplitEntryRemovesItsOwnFile(t *testing.T) {
	m := newTestManager(t)
	const hash, folder = "plain-pack-hash", "Plain.Show.S01"
	e1, e2 := "Plain.Show.S01E01.mkv", "Plain.Show.S01E02.mkv"
	addTestEntry(t, m, &storage.Entry{InfoHash: hash, Name: folder, Protocol: config.ProtocolNZB, Files: map[string]*storage.File{
		e1: {Name: e1, InfoHash: hash, AddedOn: time.Now()},
		e2: {Name: e2, InfoHash: hash, AddedOn: time.Now()},
	}})
	action, name, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: hash, FileName: e1})
	if action != "file-removed" || name != folder {
		t.Errorf("webhook = %q on %q, want file-removed on %s", action, name, folder)
	}
	got, err := m.GetEntry(hash)
	if err != nil {
		t.Fatalf("the entry went with a file still live: %v", err)
	}
	if f := got.Files[e1]; f == nil || !f.Deleted {
		t.Errorf("%s still served: %+v", e1, f)
	}
	if f := got.Files[e2]; f == nil || f.Deleted {
		t.Errorf("%s no longer served: %+v", e2, f)
	}
}

// Clear broken on a season's files (the verdict records the pack's id, the
// files' InfoHash) removes the season, not the pack.
func TestClearBrokenSplitSeasonKeepsOtherSeason(t *testing.T) {
	m := newTestManager(t)
	r := &Repair{manager: m, logger: zerolog.Nop()}
	assertSplitSeasonDelete(t, m, func(season *storage.Entry, file string) error {
		healths := xsync.NewMap[string, *storage.EntryHealth]()
		healths.Store(season.Name, &storage.EntryHealth{EntryName: season.Name, Protocol: config.ProtocolNZB, Status: storage.HealthBroken,
			BrokenFiles: []storage.BrokenFile{{EntryName: season.Name, FileName: file, InfoHash: season.Files[file].InfoHash, Protocol: config.ProtocolNZB}}})
		run := &storage.RepairRun{}
		r.clearBroken(t.Context(), run, healths)
		if run.Stats.Cleared != 1 || run.Stats.RepairFailed != 0 {
			t.Errorf("clear %s: cleared %d failed %d", file, run.Stats.Cleared, run.Stats.RepairFailed)
		}
		return nil
	})
}

// Control: an unsplit release whose only file is removed is deleted with its
// name-index row.
func TestRemoveTorrentFileUnsplitReleaseDeletesEntry(t *testing.T) {
	m := newTestManager(t)
	addTestEntry(t, m, &storage.Entry{InfoHash: "solo-hash", Name: "Solo.Movie.2020", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{"Solo.Movie.2020.mkv": {Name: "Solo.Movie.2020.mkv", InfoHash: "solo-hash", AddedOn: time.Now()}}})
	if err := m.RemoveTorrentFile("Solo.Movie.2020", "Solo.Movie.2020.mkv"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := m.storage.Exists("solo-hash"); ok {
		t.Errorf("the release's entry is still stored")
	}
	if _, err := m.storage.GetEntryItem("Solo.Movie.2020"); err == nil {
		t.Errorf("the release's folder is still in the name index")
	}
	if err := m.RemoveTorrentFile("Solo.Movie.2020", "Solo.Movie.2020.mkv"); !isAlreadyClearedFileError(err) {
		t.Errorf("a second delete = %v, want an already-cleared error", err)
	}
}

// Clear broken on a file of a multi-file entry that was already removed (the
// Arr's delete webhook came first) counts it cleared and keeps the entry and
// its other file.
func TestClearBrokenFileAlreadyRemovedCountsCleared(t *testing.T) {
	m := newTestManager(t)
	const hash, folder = "pack-hash", "Show.S01"
	e1, e2 := "Show.S01E01.mkv", "Show.S01E02.mkv"
	addTestEntry(t, m, &storage.Entry{InfoHash: hash, Name: folder, Protocol: config.ProtocolNZB, Files: map[string]*storage.File{
		e1: {Name: e1, InfoHash: hash, AddedOn: time.Now()},
		e2: {Name: e2, InfoHash: hash, AddedOn: time.Now()},
	}})
	if err := m.RemoveEntryFile(hash, e1); err != nil {
		t.Fatal(err)
	}
	r := &Repair{manager: m, logger: zerolog.Nop()}
	healths := xsync.NewMap[string, *storage.EntryHealth]()
	healths.Store(folder, &storage.EntryHealth{EntryName: folder, Protocol: config.ProtocolNZB, Status: storage.HealthBroken,
		BrokenFiles: []storage.BrokenFile{{EntryName: folder, FileName: e1, InfoHash: hash, Protocol: config.ProtocolNZB}}})
	run := &storage.RepairRun{}
	r.clearBroken(t.Context(), run, healths)
	if run.Stats.Cleared != 1 || run.Stats.RepairFailed != 0 {
		t.Errorf("cleared %d failed %d, want 1 and 0", run.Stats.Cleared, run.Stats.RepairFailed)
	}
	if ok, _ := m.storage.Exists(hash); !ok {
		t.Fatalf("the entry was deleted")
	}
	if _, err := m.GetEntryByName(folder, e2); err != nil {
		t.Errorf("the other file no longer resolves: %v", err)
	}
}

// With the Arr's renaming on, the payload names the library file, which no
// entry holds: the pack id still resolves the pack, but the downloadId tier
// must not answer already-gone for a name it does not hold. The recorded
// library path finds the stored episode, in the season that serves it.
func TestArrWebhookPackIDRenamedEpisodeFoundByLibraryPath(t *testing.T) {
	m := newTestManager(t)
	parent, s1, s2 := addSplitPack(t, m)
	const ep = "Multi.Show.S02E01.mkv"
	const libPath = "/tv/Multi Show/Season 02/Multi Show - S02E01 - Pilot.mkv"
	m.arrLibraryMap.record(arrLibraryMapEntry{EntryName: s2.Name, FileName: ep, InfoHash: parent.InfoHash}, libPath)

	ev := ArrWebhookEvent{DownloadID: parent.InfoHash, FileName: "Multi Show - S02E01 - Pilot.mkv", LibraryPath: libPath}
	action, name, matchedBy := m.HandleArrWebhookCleanup(ev)
	if action != "file-removed" || name != s2.Name || matchedBy != "symlink_path" {
		t.Fatalf("webhook = %q %q %q, want file-removed on %s by symlink_path", action, name, matchedBy, s2.Name)
	}
	got, err := m.GetEntry(s2.InfoHash)
	if err != nil {
		t.Fatalf("season 2 is gone: %v", err)
	}
	if f := got.Files[ep]; f == nil || !f.Deleted {
		t.Errorf("season 2 still serves the renamed episode's file %s: %+v", ep, f)
	}
	if f := got.Files["Multi.Show.S02E02.mkv"]; f == nil || f.Deleted {
		t.Errorf("season 2's other episode is no longer served: %+v", f)
	}
	assertSeasonServed(t, m, s1)

	// A repeat delivery is a quiet no-op: the recorded path's file is
	// deleted, so no tier resolves it.
	if action, _, _ := m.HandleArrWebhookCleanup(ev); action != "no-match" && action != "already-gone" {
		t.Errorf("repeat webhook = %q, want no-match or already-gone", action)
	}
	assertSeasonServed(t, m, s1)
	if item, err := m.storage.GetEntryItem(s2.Name); err != nil {
		t.Errorf("season 2's item is gone after the repeat delivery: %v", err)
	} else if f := item.Files["Multi.Show.S02E02.mkv"]; f == nil || f.Deleted {
		t.Errorf("repeat delivery removed season 2's other episode: %+v", f)
	}
}

// A renamed name that no tier can place is no match: nothing is removed,
// and the pack id alone does not make it already-gone.
func TestArrWebhookPackIDRenamedEpisodeWithNoRecordIsNoMatch(t *testing.T) {
	m := newTestManager(t)
	parent, s1, s2 := addSplitPack(t, m)
	action, _, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: parent.InfoHash, FileName: "Multi Show - S02E01 - Pilot.mkv"})
	if action != "no-match" {
		t.Errorf("webhook = %q, want no-match", action)
	}
	assertSeasonServed(t, m, s1)
	assertSeasonServed(t, m, s2)
}

// Control: an episode the Arr did not rename still resolves by downloadId,
// even with a library path that would also find it.
func TestArrWebhookPackIDUnrenamedEpisodeStillByDownloadID(t *testing.T) {
	m := newTestManager(t)
	parent, _, s2 := addSplitPack(t, m)
	const ep = "Multi.Show.S02E01.mkv"
	const libPath = "/tv/Multi Show/Season 02/" + ep
	m.arrLibraryMap.record(arrLibraryMapEntry{EntryName: s2.Name, FileName: ep, InfoHash: parent.InfoHash}, libPath)

	action, name, matchedBy := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: parent.InfoHash, FileName: ep, LibraryPath: libPath})
	if action != "file-removed" || name != s2.Name || matchedBy != "downloadId" {
		t.Errorf("webhook = %q %q %q, want file-removed on %s by downloadId", action, name, matchedBy, s2.Name)
	}
}

// A renamed file whose downloadId resolves stays with that download: the
// lower tiers resolve the merged item by name, which names a same-name
// re-grab, and that copy's file must not go in its place.
func TestArrWebhookRenamedFileNeverRemovesAnotherDownloadsFile(t *testing.T) {
	m := newTestManager(t)
	oldHash, newHash, folder, file := addSameNameTwins(t, m)
	newer, err := m.GetEntry(newHash)
	if err != nil {
		t.Fatal(err)
	}
	newer.CreatedAt = time.Now().Add(-30 * time.Minute) // past the fresh-entry guard
	addTestEntry(t, m, newer)
	const libPath = "/library/movies/Twin Movie (2021)/Twin Movie (2021).mkv"
	m.arrLibraryMap.record(arrLibraryMapEntry{EntryName: folder, FileName: file, InfoHash: oldHash}, libPath)

	action, name, matchedBy := m.HandleArrWebhookCleanup(ArrWebhookEvent{
		DownloadID: oldHash, FileName: "Twin Movie (2021).mkv", LibraryPath: libPath,
	})
	if action != "no-match" {
		t.Errorf("webhook = %q %q %q, want no-match", action, name, matchedBy)
	}
	got, err := m.GetEntry(newHash)
	if err != nil {
		t.Fatalf("the same-name re-grab was deleted: %v", err)
	}
	if f := got.Files[file]; f == nil || f.Deleted {
		t.Errorf("the same-name re-grab's file was removed: %+v", f)
	}
}
