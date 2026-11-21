package manager

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// readinessCallbacks collects the notifications a test Precache sends.
type readinessCallbacks struct {
	mu   sync.Mutex
	msgs []string
}

func (c *readinessCallbacks) list() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.msgs...)
}

// newSettleTestPrecache returns a Precache over one stored NZB entry
// (h1 / e02.mkv) with an empty overlay, so the readiness wait sees 0
// pending on its first poll, and notifications sent to a local callback.
func newSettleTestPrecache(t *testing.T) (*Precache, *storage.Entry, *readinessCallbacks) {
	t.Helper()
	m, _ := newTestManagerForReap(t)
	entry := &storage.Entry{
		InfoHash: "h1", Name: "Show.S01E02", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{"e02.mkv": {Name: "e02.mkv", InfoHash: "h1", Size: 100, AddedOn: time.Now()}},
	}
	if err := m.storage.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	got := &readinessCallbacks{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var pl notifications.CallbackPayload
		_ = json.NewDecoder(r.Body).Decode(&pl)
		got.mu.Lock()
		got.msgs = append(got.msgs, pl.Message)
		got.mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	m.Notifications = notifications.New(&config.Notifications{Enabled: true, CallbackURL: srv.URL}, zerolog.Nop())

	p := NewPrecache(m)
	ctx, cancel := context.WithCancel(context.Background())
	p.ctx, p.cancel = ctx, cancel
	t.Cleanup(cancel) // ends any delayed persist
	return p, entry, got
}

// startAwait stores the pending row the way recordReadiness does and runs
// awaitReadiness beside the test; the channel closes when it returns.
func startAwait(p *Precache, entry *storage.Entry, n int) <-chan struct{} {
	p.storeReadiness(EpisodeReadiness{EntryName: entry.Name, InfoHash: "h1", Filename: "e02.mkv", SegmentsPending: n})
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.awaitReadiness(walkIdentity{}, entry, "e02.mkv", 100, n)
	}()
	return done
}

// waitMsgs waits until at least want notifications arrived (or one poll
// plus 3 s), then a short settle so a late extra one is seen too.
func waitMsgs(got *readinessCallbacks, want int) []string {
	deadline := time.Now().Add(precacheRepairPollInterval + 3*time.Second)
	for len(got.list()) < want && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	return got.list()
}

// A stop during the wait settles nothing: no "still damaged" notification,
// and the row keeps its pre-wait state.
func TestAwaitReadinessStopSendsNothing(t *testing.T) {
	p, entry, got := newSettleTestPrecache(t)
	p.cancel()
	before := time.Now()
	p.storeReadiness(EpisodeReadiness{EntryName: entry.Name, InfoHash: "h1", Filename: "e02.mkv", SegmentsPending: 3, ReadyAt: before})

	p.awaitReadiness(walkIdentity{}, entry, "e02.mkv", 100, 3)

	time.Sleep(500 * time.Millisecond) // sends are asynchronous
	if msgs := got.list(); len(msgs) != 0 {
		t.Fatalf("notifications after a stop = %q, want none", msgs)
	}
	row := p.readiness["h1:e02.mkv"]
	if !row.ReadyAt.Equal(before) || row.SegmentsPending != 3 || row.SegmentsRepaired != 0 {
		t.Fatalf("row after a stop = %+v, want the pre-wait row left as it was", row)
	}
}

// A PAR2 pass that lands while the wait is between polls is announced once,
// by OnPar2Repaired; the wait's next poll neither notifies nor persists
// again (it returns at once instead of entering persistRepaired's delay).
func TestAwaitReadinessRepairAnnouncedByPar2Once(t *testing.T) {
	if testing.Short() {
		t.Skip("waits one 5 s readiness poll")
	}
	p, entry, got := newSettleTestPrecache(t)
	done := startAwait(p, entry, 3)

	p.OnPar2Repaired("h1")
	if msgs := waitMsgs(got, 1); len(msgs) != 1 {
		t.Fatalf("notifications after OnPar2Repaired = %q, want 1", msgs)
	}

	select {
	case <-done:
	case <-time.After(precacheRepairPollInterval + 3*time.Second):
		t.Fatal("wait still running after its poll: it entered a second persistRepaired")
	}
	if msgs := waitMsgs(got, 2); len(msgs) != 1 {
		t.Fatalf("notifications = %q, want exactly 1 repaired", msgs)
	}
	if row := p.readiness["h1:e02.mkv"]; row.SegmentsRepaired != 3 || row.SegmentsPending != 0 {
		t.Fatalf("row = %+v, want 3 repaired, 0 pending", row)
	}
}

// A pass the wait sees first is announced once by the wait; OnPar2Repaired
// arriving after it sends nothing more.
func TestAwaitReadinessRepairSeenByWaitOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("waits one 5 s readiness poll")
	}
	p, entry, got := newSettleTestPrecache(t)
	_ = startAwait(p, entry, 3)

	deadline := time.Now().Add(precacheRepairPollInterval + 3*time.Second)
	for len(got.list()) == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	p.OnPar2Repaired("h1")
	if msgs := waitMsgs(got, 2); len(msgs) != 1 {
		t.Fatalf("notifications = %q, want exactly 1 repaired", msgs)
	}
	if row := p.readiness["h1:e02.mkv"]; row.SegmentsRepaired != 3 || row.SegmentsPending != 0 {
		t.Fatalf("row = %+v, want 3 repaired, 0 pending", row)
	}
}

// A Repair-page refresh that marks the row repaired before either path
// looks (refreshReadinessDamage) must not silence the announcement: the
// wait still announces it once.
func TestAwaitReadinessRepairAfterSummaryRefreshOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("waits one 5 s readiness poll")
	}
	p, entry, got := newSettleTestPrecache(t)
	_ = startAwait(p, entry, 3)

	_ = p.Summary()
	p.OnPar2Repaired("h1") // skips: the refresh left 0 pending
	if msgs := waitMsgs(got, 1); len(msgs) != 1 {
		t.Fatalf("notifications = %q, want exactly 1 repaired", msgs)
	}
}
