package nntp

import (
	"context"
	"testing"
	"time"
)

// Playback goes ahead of urgent repair, which goes ahead of normal work;
// within one priority the earlier waiter goes first.
func TestSlotWaitersPlaybackFirstThenUrgentThenArrival(t *testing.T) {
	c, release := slotOrderClient(t)
	order := make(chan string, 4)
	queueCheckout(c, PriorityNormal, "normal-1", order)
	queueCheckout(c, PriorityUrgent, "urgent", order)
	queueCheckout(c, PriorityNormal, "normal-2", order)
	queueCheckout(c, PriorityHigh, "playback", order)
	release()

	want := []string{"playback", "urgent", "normal-1", "normal-2"}
	for i, w := range want {
		if got := <-order; got != w {
			t.Fatalf("checkout %d was %q, want %q (order %v)", i+1, got, w, want)
		}
	}
}

// waitSlotWaiters waits until n requests are queued for a slot of pp.
func waitSlotWaiters(t *testing.T, pp *ProviderPool, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		pp.slotMu.Lock()
		got := len(pp.slotWaiters)
		pp.slotMu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d slot waiter(s) queued, want %d", got, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// A normal waiter is passed over by playback only until it has waited
// slotWaitMaxAge: from then on it is served next, so a steady stream of
// playback reads cannot starve background work.
func TestSlotWaiterServedOnceItWaitedTheAgeBound(t *testing.T) {
	old := slotWaitMaxAge
	slotWaitMaxAge = 100 * time.Millisecond
	t.Cleanup(func() { slotWaitMaxAge = old })

	pp := &ProviderPool{slots: make(chan struct{}, 1), max: 1}
	if !pp.tryAcquireSlot() {
		t.Fatal("a fresh pool has no free slot")
	}
	got := make(chan string, 8)
	wait := func(p Priority, name string) {
		go func() {
			if err := pp.acquireSlot(context.Background(), p); err != nil {
				got <- name + ": " + err.Error()
				return
			}
			got <- name
		}()
	}

	// Playback keeps arriving while a normal request waits: before the
	// bound the newest playback read goes first ...
	wait(PriorityNormal, "normal")
	waitSlotWaiters(t, pp, 1)
	wait(PriorityHigh, "playback-1")
	waitSlotWaiters(t, pp, 2)
	pp.releaseSlot()
	if first := <-got; first != "playback-1" {
		t.Fatalf("before the age bound %q was served, want playback-1", first)
	}

	// ... and once the normal request has waited the bound it goes ahead
	// of the playback read queued behind it.
	time.Sleep(2 * slotWaitMaxAge)
	wait(PriorityHigh, "playback-2")
	waitSlotWaiters(t, pp, 2)
	pp.releaseSlot()
	if next := <-got; next != "normal" {
		t.Fatalf("after waiting the age bound %q was served, want normal", next)
	}
	pp.releaseSlot()
	if last := <-got; last != "playback-2" {
		t.Fatalf("last served %q, want playback-2", last)
	}
	pp.releaseSlot()
	if n := len(pp.slots); n != 0 {
		t.Fatalf("%d slot(s) still taken after every holder released", n)
	}
}

// A waiter whose context ends leaves the queue holding nothing.
func TestSlotWaiterGivingUpHoldsNoSlot(t *testing.T) {
	pp := &ProviderPool{slots: make(chan struct{}, 1), max: 1}
	if !pp.tryAcquireSlot() {
		t.Fatal("a fresh pool has no free slot")
	}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- pp.acquireSlot(ctx, PriorityHigh) }()
	waitSlotWaiters(t, pp, 1)
	cancel()
	if err := <-errc; err == nil {
		t.Fatal("a cancelled waiter reported a slot")
	}
	waitSlotWaiters(t, pp, 0)
	pp.releaseSlot()
	if n := len(pp.slots); n != 0 {
		t.Fatalf("%d slot(s) taken after the only holder released", n)
	}
}
