package manager

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// With download action none, an Arr's grab must end in the client's history
// as Completed (the SABnzbd history and the qBittorrent list are built from
// queue rows in state pausedUP), so the Arr sees it finish; the Arr's own
// history delete then removes the row and no files. A download no Arr
// tracks (no category, such as a watched NZB) still leaves the queue.
func TestDownloadActionNoneKeepsArrGrabInHistory(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.DownloadFolder = t.TempDir()
	store, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	m := &Manager{
		storage: store, config: cfg, ctx: ctx, cancelDownloads: cancel,
		queue: newQueue(store, ""), arr: arr.NewStorage(), logger: zerolog.Nop(),
		Notifications: notifications.New(&cfg.Notifications, zerolog.Nop()),
		clients:       xsync.NewMap[string, debrid.Client](), processingEntries: xsync.NewMap[string, struct{}](),
	}
	m.downloader = NewDownloadManager(m)

	catDir := filepath.Join(cfg.DownloadFolder, "radarr")
	if err := os.MkdirAll(catDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Another download's folder in the same category must survive the
	// Arr's delete of this one.
	other := filepath.Join(catDir, "Other.Movie.2021", "Other.Movie.2021.mkv")
	if err := os.MkdirAll(filepath.Dir(other), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, release, id, category, savePath string
		protocol                              config.Protocol
		wantRow                               bool
	}{
		{"sabnzbd grab", "None.Movie.2022.1080p", "None.Movie.2022.1080p-nzo", "radarr", catDir, config.ProtocolNZB, true},
		{"qbittorrent grab", "None.Film.2023.720p", "0123456789012345678901234567890123456789", "radarr", catDir, config.ProtocolTorrent, true},
		{"watched nzb", "Watched.Movie.2022", "Watched.Movie.2022-nzo", "", cfg.DownloadFolder, config.ProtocolNZB, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := &storage.Entry{
				InfoHash: tc.id, Name: tc.release, Category: tc.category,
				Protocol: tc.protocol, State: storage.EntryStateDownloading, IsDownloading: true,
				Action: config.DownloadActionNone, SavePath: tc.savePath,
				Files: map[string]*storage.File{}, Providers: map[string]*storage.ProviderEntry{},
			}
			if err := m.queue.Add(entry); err != nil {
				t.Fatal(err)
			}
			if err := m.downloader.process(entry, ""); err != nil {
				t.Fatalf("process: %v", err)
			}
			saved, err := m.queue.GetTorrent(tc.id)
			if !tc.wantRow {
				if err == nil {
					t.Fatalf("a download no Arr tracks kept its queue row (state %s)", saved.State)
				}
				return
			}
			if err != nil {
				t.Fatalf("the Arr's grab left the queue with no history row: %v", err)
			}
			if !saved.IsComplete || saved.State != storage.EntryStatePausedUP {
				t.Fatalf("row after completion: complete %v state %s, want complete and %s", saved.IsComplete, saved.State, storage.EntryStatePausedUP)
			}
			history := m.queue.ListFilter(tc.category, tc.protocol, storage.EntryStatePausedUP, []string{tc.id}, "added_on", false)
			if len(history) != 1 {
				t.Fatalf("history for %s lists %d rows, want 1", tc.category, len(history))
			}

			// The Arr's history delete (del_files) removes the row and no
			// files: action none made none.
			if err := m.queue.Delete(tc.id, true, nil); err != nil {
				t.Fatalf("Arr delete: %v", err)
			}
			if _, err := m.queue.GetTorrent(tc.id); err == nil {
				t.Fatal("row still queued after the Arr's delete")
			}
			if _, err := os.Stat(other); err != nil {
				t.Fatalf("the Arr's delete removed another download's file: %v", err)
			}
		})
	}
}
