package reader

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

// Readers that meet one Failed slot race for it: a playback read resets
// the slot to take the overlay decision, and every other read that saw it
// Failed (in fetch or in doFetch) must then get the data or an error. With
// playback padding off and no patch the article is never served, so a nil
// from Fetch can only be a read that lost the slot and reported success
// with nothing on disk.
func TestReadsRacingForAFailedSlotNeverReturnNilWithoutData(t *testing.T) {
	const deadID = "<dead-normal-read@test>" // forceMissingMessageIDs is read once per test binary
	t.Setenv("DECYPHARR_FORCE_MISSING_SEGMENTS", deadID+",<dead-verification-read@test>")
	const seg = 120
	sr, _ := paddingOffReader(t, "nzb-failed-slot-race", seg, deadID, nil)

	if err := sr.fetcher.Fetch(ContextForBurstDownload(context.Background()), seg); err == nil {
		t.Fatal("setup: read of the dead segment succeeded")
	}
	if got := sr.cache.GetState(seg); got != StateFailed {
		t.Fatalf("setup: state = %v, want Failed", got)
	}

	const readers, rounds = 8, 300
	var nilNoData atomic.Int64
	var wg sync.WaitGroup
	for r := range readers {
		ctx := ContextForPlayback(context.Background())
		if r%2 == 1 {
			ctx = ContextForBurstDownload(context.Background())
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds {
				if err := sr.fetcher.Fetch(ctx, seg); err == nil {
					if _, ok := sr.cache.Get(seg); !ok {
						nilNoData.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()

	if n := nilNoData.Load(); n != 0 {
		t.Fatalf("%d of %d reads of a dead, unpaddable segment returned nil with nothing on disk", n, readers*rounds)
	}
	if _, ok := sr.cache.Get(seg); ok {
		t.Fatal("dead segment cached with padding off")
	}
}
