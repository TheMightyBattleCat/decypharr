package reader

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// waitedDeadReader is refetchTestReader with caps a background read is past
// and a viewer's read is not: a read-ahead or pre-cache burst that finds
// segment 120 gone leaves it Failed with a 430, a playback read pads it.
func waitedDeadReader(t *testing.T, nzbID string) (*StreamingReader, *overlay.Store) {
	t.Helper()
	const deadID = "<dead-normal-read@test>" // forceMissingMessageIDs is read once per test binary
	t.Setenv("DECYPHARR_FORCE_MISSING_SEGMENTS", deadID+",<dead-verification-read@test>")
	sr, store := refetchTestReader(t, nzbID, 120, deadID)
	store.SetPolicy(overlay.Policy{MaxRunSegments: 10, MaxTotalSegments: 10, MaxByteRatio: 0.001})
	return sr, store
}

// The other fetch ends the way a read-ahead past the caps does in doFetch:
// the slot Failed with the article-not-found, waiters woken.
func failWaitedSlot(sr *StreamingReader, segIdx int) error {
	err := &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Message: "430 seen by the read-ahead"}
	sr.cache.MarkFailed(segIdx, err)
	return err
}

type waitedReadResult struct {
	n   int
	err error
	buf []byte
}

// A playback read that waits for a segment another fetch holds, when that
// fetch finds the article gone without padding it, must get the overlay's
// decision (here a viewer pad: zeros, recorded dead), as a later read of the
// Failed slot does, not the other fetch's 430. Each wait a read can be
// parked in is covered.
func TestPlaybackReadWaitingOnAnotherFetchOfADeadArticlePads(t *testing.T) {
	const seg = 120
	cases := []struct {
		name string
		// hold puts the slot under another fetch before the read starts;
		// release ends that fetch with a 430 once the read is parked.
		hold    func(sr *StreamingReader) (release func())
		readAll bool // through ReadAtContext; else readFromCache alone
	}{
		{
			// The read-ahead worker is the in-flight leader: the read joins
			// its promise in fetch.
			name: "in_flight_promise",
			hold: func(sr *StreamingReader) func() {
				sr.cache.MarkFetching(seg)
				p := &fetchPromise{done: make(chan struct{})}
				sr.fetcher.inFlightMu.Lock()
				sr.fetcher.inFlight[seg] = p
				sr.fetcher.inFlightMu.Unlock()
				return func() {
					p.err = failWaitedSlot(sr, seg)
					close(p.done)
				}
			},
			readAll: true,
		},
		{
			// The slot is Fetching with no promise to join: the read leads
			// its own fetch and waits in doFetch.
			name: "dofetch_state_fetching",
			hold: func(sr *StreamingReader) func() {
				sr.cache.MarkFetching(seg)
				return func() { failWaitedSlot(sr, seg) }
			},
			readAll: true,
		},
		{
			// The span was fetched, but the slot is under another fetch by
			// the time the read copies it out.
			name: "read_from_cache",
			hold: func(sr *StreamingReader) func() {
				sr.cache.MarkFetching(seg)
				return func() { failWaitedSlot(sr, seg) }
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nzbID := "nzb-waited-" + tc.name
			sr, store := waitedDeadReader(t, nzbID)
			release := tc.hold(sr)

			done := make(chan waitedReadResult, 1)
			go func() {
				ctx := ContextForPlayback(context.Background())
				buf := bytes.Repeat([]byte{0xEE}, 1024)
				var r waitedReadResult
				if tc.readAll {
					r.n, r.err = sr.ReadAtContext(ctx, buf, seg*1024)
				} else {
					r.n, r.err = sr.readFromCache(ctx, buf, seg*1024, seg, seg)
				}
				r.buf = buf
				done <- r
			}()
			select {
			case r := <-done:
				t.Fatalf("read returned before the other fetch ended: n=%d err=%v", r.n, r.err)
			case <-time.After(200 * time.Millisecond): // parked in its wait
			}
			release()

			var r waitedReadResult
			select {
			case r = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("read still waiting 10 s after the other fetch ended")
			}
			sr.fetcher.inFlightMu.Lock()
			delete(sr.fetcher.inFlight, seg)
			sr.fetcher.inFlightMu.Unlock()

			if r.err != nil || r.n != 1024 {
				t.Fatalf("playback read: n=%d err=%v, want 1024 padded bytes", r.n, r.err)
			}
			if !bytes.Equal(r.buf, make([]byte, 1024)) {
				t.Fatal("playback read: bytes are not the zero-fill")
			}
			if got := sr.cache.GetState(seg); got != StateOnDisk || !sr.fetcher.isPadded(seg) {
				t.Fatalf("slot state = %v padded = %v, want the pad on disk", got, sr.fetcher.isPadded(seg))
			}
			m, err := store.GetManifest(nzbID)
			if err != nil {
				t.Fatalf("GetManifest: %v", err)
			}
			fe := m.Files["movie.mkv"]
			if fe == nil || len(fe.DeadSegments) != 1 || fe.DeadSegments[0].Index != seg ||
				fe.DeadSegments[0].Status != overlay.StatusPadded {
				t.Fatalf("overlay record = %+v, want segment %d recorded padded", fe, seg)
			}
		})
	}
}

// A background read waiting on the same fetch keeps its 430: it never pads,
// and nothing is recorded for it.
func TestBackgroundReadWaitingOnAnotherFetchOfADeadArticleFails(t *testing.T) {
	const seg = 120
	sr, store := waitedDeadReader(t, "nzb-waited-background")
	sr.cache.MarkFetching(seg)
	p := &fetchPromise{done: make(chan struct{})}
	sr.fetcher.inFlightMu.Lock()
	sr.fetcher.inFlight[seg] = p
	sr.fetcher.inFlightMu.Unlock()

	done := make(chan error, 1)
	go func() {
		done <- sr.fetcher.Fetch(ContextForBurstDownload(context.Background()), seg)
	}()
	time.Sleep(200 * time.Millisecond)
	p.err = failWaitedSlot(sr, seg)
	close(p.done)

	select {
	case err := <-done:
		if !nntp.IsArticleNotFoundError(err) {
			t.Fatalf("burst read: err=%v, want the 430", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("burst read still waiting")
	}
	if got := sr.cache.GetState(seg); got != StateFailed {
		t.Fatalf("slot state = %v, want Failed", got)
	}
	m, err := store.GetManifest("nzb-waited-background")
	if err != nil {
		t.Fatalf("GetManifest: %v", err)
	}
	if fe := m.Files["movie.mkv"]; fe != nil && len(fe.DeadSegments) != 0 {
		t.Fatalf("overlay record = %+v, want nothing recorded", fe)
	}
}
