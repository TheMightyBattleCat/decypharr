package manager

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A local fault never becomes a Failed row (what the Arr blocklists) and
// sends no download_failed; it is logged with its cause, and the row stays
// as the caller left it. A release fault and an error nobody classed fail
// the row as before, and so does a local error a caller wrapped again as
// unknown (the partial-outage wait at its bound).
func TestFailEntryKeepsALocalFaultQueued(t *testing.T) {
	cause := errors.New("write db/entries: no space left on device")
	for _, tc := range []struct {
		name     string
		err      error
		wantFail bool
	}{
		{"local", customerror.WithClass(cause, customerror.ClassLocal), false},
		{"local, wrapped", fmt.Errorf("save entry: %w", customerror.WithClass(cause, customerror.ClassLocal)), false},
		{"release", customerror.WithClass(cause, customerror.ClassRelease), true},
		{"unknown", customerror.WithClass(cause, customerror.ClassUnknown), true},
		{"not classed", cause, true},
		{"local, then unknown at a bound", customerror.WithClass(
			fmt.Errorf("gave up: %w", customerror.WithClass(cause, customerror.ClassLocal)), customerror.ClassUnknown), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu     sync.Mutex
				events int
			)
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				var pl notifications.CallbackPayload
				_ = json.NewDecoder(r.Body).Decode(&pl)
				mu.Lock()
				defer mu.Unlock()
				events++
			}))
			t.Cleanup(srv.Close)

			store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			var logs bytes.Buffer
			m := &Manager{
				queue: newQueue(store, ""), logger: zerolog.New(&logs),
				Notifications: notifications.New(&config.Notifications{Enabled: true, CallbackURL: srv.URL}, zerolog.Nop()),
			}
			entry := &storage.Entry{
				InfoHash: "class-1", Name: "Some.Release.2021.1080p", Category: "radarr",
				Protocol: config.ProtocolNZB, State: storage.EntryStateDownloading,
				Files: map[string]*storage.File{},
			}
			if err := m.queue.Add(entry); err != nil {
				t.Fatal(err)
			}

			if err := m.failEntry(entry, tc.err); err != nil {
				t.Fatalf("failEntry: %v", err)
			}

			row, err := m.queue.GetTorrent(entry.InfoHash)
			if err != nil {
				t.Fatalf("read row back: %v", err)
			}
			if failed := row.State == storage.EntryStateError; failed != tc.wantFail {
				t.Fatalf("row state = %s (LastError %q), want failed = %v", row.State, row.LastError, tc.wantFail)
			}
			if tc.wantFail {
				if !strings.Contains(row.LastError, cause.Error()) {
					t.Errorf("LastError = %q, want the cause", row.LastError)
				}
			} else {
				if row.LastError != "" || entry.State != storage.EntryStateDownloading {
					t.Errorf("local fault touched the entry: row LastError %q, entry state %s", row.LastError, entry.State)
				}
				if got := logs.String(); !strings.Contains(got, `"level":"error"`) || !strings.Contains(got, cause.Error()) {
					t.Errorf("log = %q, want one ERROR naming the cause", got)
				}
			}

			want := 0
			if tc.wantFail {
				want = 1
			}
			count := func() int {
				mu.Lock()
				defer mu.Unlock()
				return events
			}
			for deadline := time.Now().Add(5 * time.Second); count() < want && time.Now().Before(deadline); {
				time.Sleep(10 * time.Millisecond)
			}
			// Sends are asynchronous: give one that should not come time to arrive.
			time.Sleep(300 * time.Millisecond)
			if got := count(); got != want {
				t.Errorf("download_failed notifications = %d, want %d", got, want)
			}
		})
	}
}
