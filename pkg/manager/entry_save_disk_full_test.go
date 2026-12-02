package manager

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// newEntrySaveTestManager builds a manager with one finished torrent
// download in its queue, its file present on the mount, ready for
// processAction (symlink action).
func newEntrySaveTestManager(t *testing.T) (*Manager, *storage.Entry, *types.Torrent) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.Mount.MountPath = t.TempDir()
	cfg.SkipPreCache = true
	store, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	m := &Manager{
		storage: store, config: cfg, ctx: ctx, cancelDownloads: cancel,
		queue: newQueue(store, ""), arr: arr.NewStorage(), logger: zerolog.Nop(),
		clients: xsync.NewMap[string, debrid.Client](), processingEntries: xsync.NewMap[string, struct{}](),
		Notifications: notifications.New(&cfg.Notifications, zerolog.Nop()),
		mountManager:  shutdownMount{stop: func() error { return nil }},
	}
	t.Cleanup(func() { _ = m.Stop() })
	m.initEntryCache()
	m.downloader = NewDownloadManager(m)
	entry := &storage.Entry{
		InfoHash: "abcdefabcdefabcdefabcdefabcdefabcdefabcd", Name: "Movie.2020.1080p",
		Protocol: config.ProtocolTorrent, State: storage.EntryStateDownloading,
		ActiveProvider: "provider", Action: config.DownloadActionSymlink, SkipMultiSeason: true,
		SavePath: t.TempDir(), Files: map[string]*storage.File{}, Providers: map[string]*storage.ProviderEntry{},
	}
	torrent := &types.Torrent{
		Id: "provider-id", Debrid: "provider", InfoHash: entry.InfoHash, Name: entry.Name,
		Status: types.TorrentStatusDownloaded, Progress: 100,
		Files: map[string]types.File{"Movie.2020.1080p.mkv": {Name: "Movie.2020.1080p.mkv", Id: "1", Size: 5}},
	}
	applyDebridTorrentToEntry(entry, torrent)
	m.clients.Store("provider", completedTorrentProvider{torrent: torrent})
	if err := m.queue.Add(entry); err != nil {
		t.Fatal(err)
	}
	mountPath := m.GetTorrentMountPath(entry)
	if err := os.MkdirAll(mountPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mountPath, "Movie.2020.1080p.mkv"), []byte("media"), 0o644); err != nil {
		t.Fatal(err)
	}
	return m, entry, torrent
}

// failEntrySave makes the finished download's entry save fail with err
// while fail() is true, and counts the tries.
func failEntrySave(t *testing.T, err error, fail func() bool) *atomic.Int32 {
	t.Helper()
	var tries atomic.Int32
	orig := saveCompletedEntry
	saveCompletedEntry = func(m *Manager, entry *storage.Entry, callback func(t *storage.Entry)) error {
		tries.Add(1)
		if fail() {
			return err
		}
		return orig(m, entry, callback)
	}
	t.Cleanup(func() { saveCompletedEntry = orig })
	return &tries
}

// TestFullDiskAtEntrySaveKeepsTheJobQueued: when the data disk refuses the
// finished download's entry save, the queue row must not become an error
// row (the SABnzbd history shows an error row as Failed, and the Arr
// blocklists the release and searches again). The job stays queued, the
// dashboard flag is set, the save is tried again after a back-off, and
// the import completes once the disk has room.
func TestFullDiskAtEntrySaveKeepsTheJobQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, entry, torrent := newEntrySaveTestManager(t)
		var full atomic.Bool
		full.Store(true)
		diskErr := fmt.Errorf("failed to append to log: %w",
			&fs.PathError{Op: "write", Path: "/data/db/entries.db", Err: syscall.EFBIG})
		tries := failEntrySave(t, diskErr, full.Load)

		run := func() {
			m.downloadTasks.Wait()
			synctest.Wait()
		}
		queued := func(when string) *storage.Entry {
			t.Helper()
			saved, err := m.queue.GetTorrent(entry.InfoHash)
			if err != nil {
				t.Fatalf("%s: queue row gone: %v", when, err)
			}
			if saved.State != storage.EntryStateDownloading || saved.Status == types.TorrentStatusError || saved.LastError != "" || saved.IsDownloading {
				t.Fatalf("%s: queue row = state %q status %q last error %q downloading %v; want a queued job, not a failed one",
					when, saved.State, saved.Status, saved.LastError, saved.IsDownloading)
			}
			return saved
		}

		m.processNewTorrent(entry, torrent)
		run()
		if got := tries.Load(); got != 1 {
			t.Fatalf("entry save tries after the import = %d, want 1", got)
		}
		queued("after the failed save")
		if since, msg := m.DataDiskFull(); since.IsZero() || msg == "" {
			t.Fatalf("dashboard disk-full flag not set: since %v, error %q", since, msg)
		}

		// A queue pass inside the back-off leaves the disk alone.
		m.processQueuedEntries()
		run()
		if got := tries.Load(); got != 1 {
			t.Fatalf("entry save tried %d times inside the back-off, want 1", got)
		}

		// After the back-off the pass tries again; the disk is still full.
		time.Sleep(entrySaveRetryFirst + time.Second)
		m.processQueuedEntries()
		run()
		if got := tries.Load(); got != 2 {
			t.Fatalf("entry save tries after the back-off = %d, want 2", got)
		}
		queued("after the second failed save")

		// The disk has room again: the next pass after the back-off
		// completes the import.
		full.Store(false)
		time.Sleep(entrySaveRetryMax + time.Second)
		m.processQueuedEntries()
		run()
		saved, err := m.queue.GetTorrent(entry.InfoHash)
		if err != nil || !saved.IsComplete || saved.State == storage.EntryStateError {
			t.Fatalf("import not completed once the disk had room: %#v, %v", saved, err)
		}
		if e, err := m.storage.Get(entry.InfoHash); err != nil || e == nil {
			t.Fatalf("entry not in the main store after the retry: %v", err)
		}
		if since, _ := m.DataDiskFull(); !since.IsZero() {
			t.Fatalf("disk-full flag still set after a good save (since %v)", since)
		}
	})
}

// TestEntrySaveEncodeErrorStillFailsTheJob: an entry save error that is
// not the disk refusing a write keeps the old path (the job is failed).
func TestEntrySaveEncodeErrorStillFailsTheJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, entry, torrent := newEntrySaveTestManager(t)
		failEntrySave(t, errors.New("failed to marshal entry: bad field"), func() bool { return true })
		m.processNewTorrent(entry, torrent)
		m.downloadTasks.Wait()
		synctest.Wait()
		saved, err := m.queue.GetTorrent(entry.InfoHash)
		if err != nil || saved.State != storage.EntryStateError {
			t.Fatalf("queue row = %#v, %v; want the error state", saved, err)
		}
		if since, _ := m.DataDiskFull(); !since.IsZero() {
			t.Fatal("an encode error set the disk-full flag")
		}
	})
}
