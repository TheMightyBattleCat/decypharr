package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// pollFaultProvider answers CheckStatus with answer and counts deletes.
type pollFaultProvider struct {
	debrid.Client
	answer  func(ctx context.Context, t *types.Torrent) (*types.Torrent, error)
	deletes *atomic.Int32
}

func (p pollFaultProvider) CheckStatus(ctx context.Context, t *types.Torrent) (*types.Torrent, error) {
	return p.answer(ctx, t)
}

func (p pollFaultProvider) DeleteTorrent(string) error {
	p.deletes.Add(1)
	return nil
}

// A status poll of a downloading torrent that gets no complete answer
// (an outage, an unreadable body, a stuck file selection, shutdown) keeps
// the row downloading and the provider's copy; the next good poll
// carries on. Only a complete answer (the torrent is gone, or reported
// failed) ends the download, and no poll error deletes the provider's
// copy.
func TestQueuedTorrentPollFailureKeepsTheDownload(t *testing.T) {
	transient := func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error) {
		return tr, customerror.NewProviderTransientError(fmt.Errorf("realdebrid API error: Status: %d", http.StatusServiceUnavailable))
	}
	for _, tc := range []struct {
		name     string
		answer   func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error)
		cancel   bool // the manager is shutting down during the poll
		wantDone bool // a complete answer: the row becomes an error row
		wantText string
	}{
		{name: "provider outage", answer: transient, wantText: "Status: 503"},
		{name: "file selection stuck", answer: func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error) {
			tr.Status = types.TorrentStatusDownloading
			return tr, customerror.NewError(errors.New("file selection did not take"), http.StatusBadGateway, "file_selection_stuck", false, false)
		}, wantText: "file selection did not take"},
		{name: "too many active downloads", answer: func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error) {
			return nil, customerror.TooManyActiveDownloadsError
		}, wantText: "too many active downloads"},
		{name: "shutdown", cancel: true, answer: func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error) {
			<-ctx.Done()
			return tr, ctx.Err()
		}},
		{name: "torrent gone", wantDone: true, answer: func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error) {
			return tr, customerror.TorrentNotFoundError
		}, wantText: "torrent not found"},
		{name: "torrent dead", wantDone: true, answer: func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error) {
			tr.Status = types.TorrentStatusError
			return tr, fmt.Errorf("torrent: %s has error status: dead", tr.Name)
		}, wantText: "dead"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, entry, _ := newEntrySaveTestManager(t)
			var deletes atomic.Int32
			m.clients.Store("provider", pollFaultProvider{answer: tc.answer, deletes: &deletes})
			if tc.cancel {
				m.cancelDownloads()
			}
			poll := func() *storage.Entry {
				t.Helper()
				row, err := m.queue.GetTorrent(entry.InfoHash)
				if err != nil {
					t.Fatalf("queue row: %v", err)
				}
				m.processingEntries.Store(row.InfoHash, struct{}{})
				m.processQueuedTorrent(row)
				// The old code deleted the provider's copy from a goroutine.
				time.Sleep(100 * time.Millisecond)
				after, err := m.queue.GetTorrent(entry.InfoHash)
				if err != nil {
					t.Fatalf("queue row after the poll: %v", err)
				}
				return after
			}

			after := poll()
			if n := deletes.Load(); n != 0 {
				t.Errorf("provider copy deleted %d times after a failed poll", n)
			}
			if tc.wantDone {
				if after.State != storage.EntryStateError || !strings.Contains(after.LastError, tc.wantText) {
					t.Fatalf("state %s, last error %q; want an error row naming %q", after.State, after.LastError, tc.wantText)
				}
				return
			}
			if after.State != storage.EntryStateDownloading || after.Status == types.TorrentStatusError || after.IsDownloading {
				t.Fatalf("state %s, status %s, downloading %v; want the row still downloading", after.State, after.Status, after.IsDownloading)
			}
			if tc.cancel {
				if after.ErrorCount != 0 || after.LastError != "" {
					t.Fatalf("shutdown counted as a failed poll: count %d, last error %q", after.ErrorCount, after.LastError)
				}
				return
			}
			if after.ErrorCount != 1 || !strings.Contains(after.LastError, tc.wantText) || after.LastErrorTime == nil {
				t.Fatalf("failed poll recorded as count %d, last error %q; want 1 naming %q", after.ErrorCount, after.LastError, tc.wantText)
			}

			// The provider answers again: the download carries on.
			m.clients.Store("provider", pollFaultProvider{deletes: &deletes, answer: func(ctx context.Context, tr *types.Torrent) (*types.Torrent, error) {
				tr.Status = types.TorrentStatusDownloading
				tr.Progress = 40
				return tr, nil
			}})
			after = poll()
			if after.State != storage.EntryStateDownloading || after.Progress != 0.4 {
				t.Fatalf("after recovery: state %s, progress %v; want downloading at 0.4", after.State, after.Progress)
			}
			if n := deletes.Load(); n != 0 {
				t.Errorf("provider copy deleted %d times", n)
			}
		})
	}
}
