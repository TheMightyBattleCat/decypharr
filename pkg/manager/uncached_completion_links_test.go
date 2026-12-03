package manager

import (
	"testing"

	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// An uncached torrent is stored with the file list the provider gave at
// submission, without links. When the provider reports it downloaded,
// the queue pass stores the finished torrent's files and links before
// the release is reported complete, so the first read has a link to
// unrestrict instead of waiting for the torrent refresh job.
func TestUncachedCompletionStoresTheProviderLinks(t *testing.T) {
	m, entry, _ := newEntrySaveTestManager(t)
	const name = "Movie.2020.1080p.mkv"
	const link = "https://real-debrid.com/d/ABCDEFGHIJKLM"

	// The row as the uncached submission left it: downloading, files
	// known by ID only.
	row, err := m.queue.GetTorrent(entry.InfoHash)
	if err != nil {
		t.Fatal(err)
	}
	row.Providers = map[string]*storage.ProviderEntry{}
	row.Files = map[string]*storage.File{}
	applyDebridTorrentToEntry(row, &types.Torrent{
		Id: "provider-id", Debrid: "provider", InfoHash: row.InfoHash, Name: row.Name,
		Status: types.TorrentStatusDownloading, Progress: 0,
		Files: map[string]types.File{name: {Name: name, Id: "1", Size: 5}},
	})
	if err := m.queue.Update(row); err != nil {
		t.Fatal(err)
	}
	if f := row.Providers["provider"].Files[name]; f.Link != "" {
		t.Fatalf("set-up: submitted file already has link %q", f.Link)
	}

	m.clients.Store("provider", completedTorrentProvider{torrent: &types.Torrent{
		Id: "provider-id", Debrid: "provider", InfoHash: row.InfoHash, Name: row.Name,
		Status: types.TorrentStatusDownloaded, Progress: 100,
		Files: map[string]types.File{name: {Name: name, Id: "1", Size: 5, Link: link}},
	}})
	m.processingEntries.Store(row.InfoHash, struct{}{})
	m.processQueuedTorrent(row)
	m.downloadTasks.Wait()

	done, err := m.queue.GetTorrent(entry.InfoHash)
	if err != nil {
		t.Fatalf("queue row: %v", err)
	}
	if !done.IsComplete || done.State == storage.EntryStateError {
		t.Fatalf("queue row state %s, complete %v, last error %q; want the import complete", done.State, done.IsComplete, done.LastError)
	}
	stored, err := m.storage.Get(entry.InfoHash)
	if err != nil || stored == nil {
		t.Fatalf("entry not in the main store: %v", err)
	}
	placement := stored.Providers["provider"]
	if placement == nil || placement.Files[name] == nil {
		t.Fatalf("stored entry has no placement file for %s: %#v", name, placement)
	}
	if got := placement.Files[name].Link; got != link {
		t.Errorf("stored link = %q, want the provider's link %q", got, link)
	}
	if placement.DownloadedAt == nil || placement.Progress != 1 {
		t.Errorf("placement downloaded at %v, progress %v; want set and 1", placement.DownloadedAt, placement.Progress)
	}
}
