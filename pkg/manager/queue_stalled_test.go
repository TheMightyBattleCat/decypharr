package manager

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// newStalledQueue is a queue over a fresh store with remove_stalled_after
// set to setting.
func newStalledQueue(t *testing.T, setting string) *Queue {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("create storage: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return newQueue(store, setting)
}

// remove_stalled_after removes a download that made no progress for the set
// time (counted from its last progress change) and deletes its provider
// copy; it keeps a download that moved inside the window, never removes a
// row whose import runs, and removes nothing before the queue restore ends.
func TestQueueDeleteStalledDownloads(t *testing.T) {
	q := newStalledQueue(t, "1h")
	now := time.Now()
	old := now.Add(-3 * time.Hour)
	rows := map[string]*storage.Entry{
		// On the provider at 0% with no seeders for two hours.
		"stalled": {Status: debridTypes.TorrentStatusDownloading, AddedOn: old, LastProgressAt: now.Add(-2 * time.Hour)},
		// Added long ago, but its progress changed five minutes ago.
		"moving": {Status: debridTypes.TorrentStatusDownloading, Progress: 0.3, AddedOn: old, LastProgressAt: now.Add(-5 * time.Minute)},
		// A cached release whose import waits for the mount: Progress was
		// never raised on the instant path.
		"importing": {Status: debridTypes.TorrentStatusDownloaded, IsDownloading: true, AddedOn: old},
		// Complete on the provider, import not started yet.
		"downloaded": {Status: debridTypes.TorrentStatusDownloaded, AddedOn: old},
		// Failed on the provider long ago.
		"dead": {Status: debridTypes.TorrentStatusError, State: storage.EntryStateError, AddedOn: old},
	}
	for name, e := range rows {
		e.InfoHash = "hash-" + name
		e.Name = name
		e.Category = "sonarr"
		e.ActiveProvider = "rd"
		if err := q.Add(e); err != nil {
			t.Fatalf("add %s: %v", name, err)
		}
	}
	listed := func() map[string]bool {
		out := map[string]bool{}
		for name, e := range rows {
			if _, err := q.GetTorrent(e.InfoHash); err == nil {
				out[name] = true
			}
		}
		return out
	}
	var providerDeletes []string
	sweep := func(restored bool) {
		t.Helper()
		err := q.DeleteStalled(restored, func(string) bool { return false }, func(e *storage.Entry) {
			providerDeletes = append(providerDeletes, e.Name)
		})
		if err != nil {
			t.Fatalf("delete stalled: %v", err)
		}
	}

	sweep(false)
	if got := listed(); len(got) != len(rows) {
		t.Fatalf("before the restore finished: rows left %v, want all %d", got, len(rows))
	}
	if len(providerDeletes) != 0 {
		t.Fatalf("before the restore finished: provider deletes %v, want none", providerDeletes)
	}

	sweep(true)
	sweep(true)
	got := listed()
	want := map[string]bool{"moving": true, "importing": true, "downloaded": true}
	for name := range rows {
		if got[name] != want[name] {
			t.Errorf("%s: listed=%v after the sweep, want %v", name, got[name], want[name])
		}
	}
	if len(providerDeletes) != 1 || providerDeletes[0] != "stalled" {
		t.Errorf("provider deletes %v, want one for the stalled download", providerDeletes)
	}
}

// Rows a status pass never followed: an NZB being parsed, and a season
// split waiting for its import (it shares its pack's placement), are never
// stalled downloads, however old. An error row with no progress time is
// measured from AddedOn.
func TestQueueDeleteStalledOnlyTracksPolledTorrents(t *testing.T) {
	q := newStalledQueue(t, "1h")
	old := time.Now().Add(-3 * time.Hour)
	rows := map[string]*storage.Entry{
		"season split": {Status: debridTypes.TorrentStatusDownloading, AddedOn: old},
		"nzb parsing": {Protocol: config.ProtocolNZB, Status: debridTypes.TorrentStatusDownloading, AddedOn: old,
			LastProgressAt: old},
		"error fresh": {Status: debridTypes.TorrentStatusError, State: storage.EntryStateError, AddedOn: time.Now()},
		"error stale": {Status: debridTypes.TorrentStatusError, State: storage.EntryStateError, AddedOn: old},
	}
	for name, e := range rows {
		e.InfoHash, e.Name, e.ActiveProvider = "hash-"+name, name, "rd"
		if err := q.Add(e); err != nil {
			t.Fatal(err)
		}
	}
	var providerDeletes []string
	if err := q.DeleteStalled(true, func(string) bool { return false }, func(e *storage.Entry) {
		providerDeletes = append(providerDeletes, e.Name)
	}); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"season split": true, "nzb parsing": true, "error fresh": true}
	for name, e := range rows {
		_, err := q.GetTorrent(e.InfoHash)
		if listed := err == nil; listed != want[name] {
			t.Errorf("%s: listed=%v, want %v", name, listed, want[name])
		}
	}
	if len(providerDeletes) != 0 {
		t.Errorf("provider deletes %v, want none", providerDeletes)
	}
}

// An unparseable or non-positive remove_stalled_after leaves the job off;
// read as 0 it would remove a failed row the moment it is listed, before
// the Arr has seen it.
func TestQueueDeleteStalledBadDurationIsOff(t *testing.T) {
	for _, setting := range []string{"1 hour", "0s", "-5m"} {
		t.Run(setting, func(t *testing.T) {
			q := newStalledQueue(t, setting)
			if q.RemovesStalled() {
				t.Fatalf("%q turned the job on (%s)", setting, q.removeStalledAfter)
			}
			dead := &storage.Entry{InfoHash: "hash-dead", Name: "dead", Status: debridTypes.TorrentStatusError,
				State: storage.EntryStateError, AddedOn: time.Now().Add(-time.Second)}
			if err := q.Add(dead); err != nil {
				t.Fatal(err)
			}
			if err := q.DeleteStalled(true, func(string) bool { return false }, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := q.GetTorrent(dead.InfoHash); err != nil {
				t.Errorf("an error row a second old was removed with remove_stalled_after %q", setting)
			}
		})
	}
}

// The instant path marks a cached release fully downloaded on the entry, not
// only on its placement: a row at 0% reads as a stalled download.
func TestInstantPathSetsEntryProgress(t *testing.T) {
	e := &storage.Entry{InfoHash: "hash-p", Files: map[string]*storage.File{}}
	applyDebridTorrentToEntry(e, &debridTypes.Torrent{Debrid: "rd", Id: "1", Name: "Cached.Release", Status: debridTypes.TorrentStatusDownloaded})
	if e.Progress != 1 {
		t.Errorf("cached release: entry progress %v, want 1", e.Progress)
	}
}

// A status pass records when the provider's progress last changed, and only
// then; the time survives the queue store.
func TestStatusPassRecordsProgressTime(t *testing.T) {
	m, entry, _ := newEntrySaveTestManager(t)
	pass := func(progress float64) time.Time {
		t.Helper()
		row, err := m.queue.GetTorrent(entry.InfoHash)
		if err != nil {
			t.Fatal(err)
		}
		row.Providers = map[string]*storage.ProviderEntry{}
		applyDebridTorrentToEntry(row, &debridTypes.Torrent{Id: "pid", Debrid: "provider", InfoHash: row.InfoHash,
			Name: row.Name, Status: debridTypes.TorrentStatusDownloading})
		m.clients.Store("provider", completedTorrentProvider{torrent: &debridTypes.Torrent{Id: "pid", Debrid: "provider",
			InfoHash: row.InfoHash, Name: row.Name, Status: debridTypes.TorrentStatusDownloading, Progress: progress}})
		m.processingEntries.Store(row.InfoHash, struct{}{})
		m.processQueuedTorrent(row)
		stored, err := m.queue.GetTorrent(entry.InfoHash)
		if err != nil {
			t.Fatal(err)
		}
		return stored.LastProgressAt
	}
	row, err := m.queue.GetTorrent(entry.InfoHash)
	if err != nil {
		t.Fatal(err)
	}
	row.Progress, row.LastProgressAt = 0, time.Time{}
	if err := m.queue.Update(row); err != nil {
		t.Fatal(err)
	}
	first := pass(0)
	if first.IsZero() {
		t.Fatal("first status pass left no progress time")
	}
	backdate := func() {
		row, _ := m.queue.GetTorrent(entry.InfoHash)
		row.LastProgressAt = time.Now().Add(-time.Hour)
		if err := m.queue.Update(row); err != nil {
			t.Fatal(err)
		}
	}
	backdate()
	if got := pass(0); time.Since(got) < 50*time.Minute {
		t.Errorf("unchanged progress moved the progress time to %v", got)
	}
	if got := pass(30); time.Since(got) > time.Minute {
		t.Errorf("progress 0%% -> 30%% left the progress time at %v", got)
	}
}
