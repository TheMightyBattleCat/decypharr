package reader

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// A read whose MarkFetching fails because the slot is Failed can find it
// Empty a moment later: another read's ResetFailed landed in between. That
// read must take the slot before it downloads; one that goes on with the
// slot Empty fetches without owning it, so a third read can mark it and
// download the same article too.
func TestReadThatFindsTheSlotEmptyAfterLosingMarkFetchingOwnsItBeforeFetching(t *testing.T) {
	const seg = 40
	sr, _ := paddingOffReader(t, "nzb-empty-slot-race", seg, "<empty-slot-race@test>", nil)
	sf, cache := sr.fetcher, sr.cache

	cache.MarkFailed(seg, errors.New("earlier read failed"))

	// Another read resets the slot between this read's failed MarkFetching
	// and its state check.
	var fired atomic.Bool
	sf.lostMarkFetching = func(segIdx int) {
		if segIdx == seg && fired.CompareAndSwap(false, true) {
			cache.ResetFailed(segIdx)
		}
	}

	// Every connection slot is taken, so the read parks before it reaches
	// the network and the slot's state can be checked while it waits.
	for range cap(sf.semaphore) {
		sf.semaphore <- struct{}{}
	}
	t.Cleanup(func() {
		for range cap(sf.semaphore) {
			<-sf.semaphore
		}
	})

	ctx, cancel := context.WithCancel(ContextForBurstDownload(context.Background()))
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- sf.doFetch(ctx, seg) }()

	deadline := time.Now().Add(2 * time.Second)
	for cache.GetState(seg) != StateFetching && time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("read returned before taking a connection: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	if !fired.Load() {
		t.Fatal("setup: the read never lost MarkFetching")
	}
	if got := cache.GetState(seg); got != StateFetching {
		t.Fatalf("slot state while the read waits to download = %v, want Fetching (read owns the slot)", got)
	}
	if cache.MarkFetching(seg) {
		t.Fatal("a second read took the slot while the first was about to download it")
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled read returned %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read did not return after its context was cancelled")
	}
	if got := cache.GetState(seg); got != StateEmpty {
		t.Fatalf("slot state after the cancelled read = %v, want Empty (released)", got)
	}
}
