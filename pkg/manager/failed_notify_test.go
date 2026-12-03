package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

// Every path that fails a download sends one download_failed, not only a
// failed download action.
func TestEveryFailedDownloadNotifiesOnce(t *testing.T) {
	gone := fmt.Errorf("NNTP ARTICLE_NOT_FOUND (code 430): no such article: %w", parser.ErrReleaseUnavailable)

	for _, tc := range []struct {
		name   string
		reason string
		fail   func(t *testing.T, m *Manager, entry *storage.Entry)
	}{
		{
			name:   "release unavailable",
			reason: "430",
			fail: func(_ *testing.T, m *Manager, entry *storage.Entry) {
				m.rejectDamagedNZB(&Job{Type: JobTypeNZB, Entry: entry}, gone)
			},
		},
		{
			name:   "NZB parse",
			reason: usenet.ErrInvalidNZB.Error(),
			fail: func(t *testing.T, m *Manager, entry *storage.Entry) {
				oldParse, oldReady := parseQueuedNZB, nzbProvidersReady
				t.Cleanup(func() { parseQueuedNZB, nzbProvidersReady = oldParse, oldReady })
				parseQueuedNZB = func(*Manager, context.Context, string, string, []byte, string) (*storage.NZB, map[string]*parser.FileGroup, error) {
					return nil, nil, usenet.ErrInvalidNZB
				}
				nzbProvidersReady = func(*Manager, context.Context) (bool, string) { return true, "" }

				entry.Magnet = filepath.Join(t.TempDir(), "staged.nzb")
				if err := os.WriteFile(entry.Magnet, []byte("<nzb/>"), 0o600); err != nil {
					t.Fatal(err)
				}
				m.processJob(t.Context(), &Job{
					ID: entry.InfoHash, Type: JobTypeNZB, Entry: entry,
					Request: &ImportRequest{Name: entry.Name, Arr: &arr.Arr{Name: entry.Category}},
				})
			},
		},
		{
			name:   "queued torrent",
			reason: "no active placement found",
			fail: func(_ *testing.T, m *Manager, entry *storage.Entry) {
				entry.Protocol = config.ProtocolTorrent
				m.processQueuedTorrent(entry)
			},
		},
		{
			// A queued-entry pass and the job can each fail their own
			// copy of one download.
			name:   "two paths, one download",
			reason: "430",
			fail: func(t *testing.T, m *Manager, entry *storage.Entry) {
				second, err := m.queue.GetTorrent(entry.InfoHash)
				if err != nil {
					t.Fatal(err)
				}
				m.rejectDamagedNZB(&Job{Type: JobTypeNZB, Entry: entry}, gone)
				m.rejectDamagedNZB(&Job{Type: JobTypeNZB, Entry: second}, gone)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu     sync.Mutex
				events []notifications.CallbackPayload
			)
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				var pl notifications.CallbackPayload
				_ = json.NewDecoder(r.Body).Decode(&pl)
				mu.Lock()
				defer mu.Unlock()
				events = append(events, pl)
			}))
			t.Cleanup(srv.Close)

			store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			m := &Manager{
				storage: store, config: config.Get(), ctx: t.Context(), queue: newQueue(store, ""),
				logger: zerolog.Nop(), processingEntries: xsync.NewMap[string, struct{}](),
				Notifications: notifications.New(&config.Notifications{Enabled: true, CallbackURL: srv.URL}, zerolog.Nop()),
			}
			entry := &storage.Entry{
				InfoHash: "failed-notify", Name: "Gone.Release.2021.1080p", Category: "radarr",
				Protocol: config.ProtocolNZB, State: storage.EntryStateDownloading,
				Files: map[string]*storage.File{},
			}
			if err := m.queue.Add(entry); err != nil {
				t.Fatal(err)
			}

			tc.fail(t, m, entry)

			row, err := m.queue.GetTorrent(entry.InfoHash)
			if err != nil || row.State != storage.EntryStateError {
				t.Fatalf("queue row: %v, %v, want it failed", row, err)
			}
			count := func() int {
				mu.Lock()
				defer mu.Unlock()
				return len(events)
			}
			for deadline := time.Now().Add(5 * time.Second); count() == 0 && time.Now().Before(deadline); {
				time.Sleep(10 * time.Millisecond)
			}
			// Sends are asynchronous: give a second one time to arrive.
			time.Sleep(300 * time.Millisecond)

			mu.Lock()
			defer mu.Unlock()
			if len(events) != 1 {
				t.Fatalf("notifications = %d (%+v), want 1", len(events), events)
			}
			got := events[0]
			if got.Event != string(config.EventDownloadFailed) || got.Status != "error" ||
				got.Name != entry.Name || !strings.Contains(got.Error, tc.reason) {
				t.Errorf("notification = %+v, want download_failed, status error, name %q, reason %q", got, entry.Name, tc.reason)
			}
		})
	}
}
