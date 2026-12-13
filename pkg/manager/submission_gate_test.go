package manager

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// inQueue is the held answer for a release whose queue row is still there.
func inQueue() bool { return true }

func TestTorrentSubmissionGateSubmitsAfterRowRemoved(t *testing.T) {
	now := time.Date(2026, time.August, 25, 12, 0, 0, 0, time.UTC)
	gate := newTorrentSubmissionGate(5 * time.Minute)
	gate.clock = func() time.Time { return now }

	held := true
	var calls int
	add := func() {
		t.Helper()
		err := gate.Do(t.Context(), "torbox:hash", func() bool { return held }, func() error {
			calls++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	add()
	now = now.Add(time.Minute)
	add()
	if calls != 1 {
		t.Fatalf("submit calls = %d, want 1 while the queue holds the release", calls)
	}

	held = false
	now = now.Add(time.Minute)
	add()
	if calls != 2 {
		t.Fatalf("submit calls = %d, want 2 for a re-add after the row was removed", calls)
	}

	// The re-add starts a new window of its own.
	held = true
	now = now.Add(4 * time.Minute)
	add()
	if calls != 2 {
		t.Fatalf("submit calls = %d, want 2 inside the window of the re-add", calls)
	}
}

func TestTorrentSubmissionGateUsesSlidingWindow(t *testing.T) {
	now := time.Date(2026, time.August, 25, 12, 0, 0, 0, time.UTC)
	gate := newTorrentSubmissionGate(5 * time.Minute)
	gate.clock = func() time.Time { return now }

	var calls int
	submit := func() error {
		calls++
		return nil
	}

	if err := gate.Do(t.Context(), "torbox:hash", inQueue, submit); err != nil {
		t.Fatal(err)
	}
	now = now.Add(4 * time.Minute)
	if err := gate.Do(t.Context(), "torbox:hash", inQueue, submit); err != nil {
		t.Fatal(err)
	}
	now = now.Add(4 * time.Minute)
	if err := gate.Do(t.Context(), "torbox:hash", inQueue, submit); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("submit calls = %d, want 1 while duplicate requests keep the window active", calls)
	}

	now = now.Add(5 * time.Minute)
	if err := gate.Do(t.Context(), "torbox:hash", inQueue, submit); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("submit calls = %d, want 2 after a quiet window", calls)
	}
}

func TestTorrentSubmissionGateDoesNotCacheFailures(t *testing.T) {
	gate := newTorrentSubmissionGate(time.Minute)
	wantErr := errors.New("provider unavailable")
	var calls int

	err := gate.Do(t.Context(), "torbox:hash", inQueue, func() error {
		calls++
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("first submission error = %v, want %v", err, wantErr)
	}
	if err := gate.Do(t.Context(), "torbox:hash", inQueue, func() error {
		calls++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("submit calls = %d, want failed submission to remain retryable", calls)
	}
}

func TestTorrentSubmissionGateCoalescesConcurrentCalls(t *testing.T) {
	gate := newTorrentSubmissionGate(time.Minute)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64

	submit := func() error {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return nil
	}

	const workers = 20
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			errs <- gate.Do(t.Context(), "torbox:hash", inQueue, submit)
		})
	}
	<-started
	close(release)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("submit calls = %d, want 1", got)
	}
}

func TestTorrentSubmissionKeyNormalizesProviderAndHash(t *testing.T) {
	req := NewTorrentRequest(
		" TorBox ",
		"/downloads",
		&utils.Magnet{InfoHash: " ABCDEF "},
		arr.New("sonarr", "", "", false, nil, "", ""),
		"",
		nil,
		"",
		ImportTypeQBit,
		false,
	)
	if got := torrentSubmissionKey(req); got != "torbox:abcdef" {
		t.Fatalf("submission key = %q, want %q", got, "torbox:abcdef")
	}
}

// AddNewTorrent answers success without submitting only while the queue has
// the row. With no debrid configured, a submission that is attempted fails,
// which tells the two apart.
func TestAddNewTorrentResubmitsOnceTheRowIsGone(t *testing.T) {
	m := newTestManager(t)
	m.queue = newQueue(m.storage, "")
	m.clients = xsync.NewMap[string, common.Client]()
	m.torrentSubmissions = newTorrentSubmissionGate(5 * time.Minute)

	const hash = "0123456789abcdef0123456789abcdef01234567"
	req := NewTorrentRequest("", t.TempDir(), &utils.Magnet{InfoHash: hash, Name: "release"},
		arr.New("sonarr", "", "", false, nil, "", ""), "", nil, "", ImportTypeQBit, false)
	m.torrentSubmissions.mark(torrentSubmissionKey(req), time.Now())

	if err := m.queue.Add(newTorrentQueueEntry(req, t.TempDir(), debridTypes.TorrentStatusQueued)); err != nil {
		t.Fatal(err)
	}
	if err := m.AddNewTorrent(t.Context(), req); err != nil {
		t.Fatalf("add while the row exists = %v, want it deduplicated", err)
	}

	if err := m.queue.Delete(hash, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.AddNewTorrent(t.Context(), req); err == nil {
		t.Fatal("add after the row was removed answered success without submitting")
	}

	// A store that cannot be read says nothing about the row: the add stays
	// deduplicated.
	m.torrentSubmissions.mark(torrentSubmissionKey(req), time.Now())
	if err := m.storage.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.AddNewTorrent(t.Context(), req); err != nil {
		t.Fatalf("add with an unreadable store = %v, want it deduplicated", err)
	}
}
