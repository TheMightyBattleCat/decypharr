package nntp

import (
	"context"
	"time"
)

// Priority is a per-request hint carried on a request's context. Everything
// implicitly requests PriorityNormal by simply not setting one. It orders the
// wait for a connection slot (see acquireSlot), and PriorityUrgent also picks
// the bandwidth tier (see providerTier).
type Priority int

const (
	PriorityNormal Priority = iota

	// PriorityUrgent lets a request drawn from a provider currently in its
	// reserve band (QuotaReserve) be served at lead tier instead of being
	// demoted to fills-only - e.g. so urgent playback-adjacent PAR2 repair
	// isn't starved behind normal bulk traffic during active playback. Never
	// promotes a hard-blocked (QuotaBlocked) provider, and never promotes a
	// configured backup: the bandwidth monitor still gates urgent work
	// exactly as it gates everything else, just with the reserve-band
	// fills-only demotion waived for primaries. It waits for a connection
	// slot ahead of normal work.
	PriorityUrgent

	// PriorityHigh marks a read serving a client's playback. It waits for a
	// connection slot ahead of every other request, but picks its bandwidth
	// tier as a normal request does: no reserve-band waiver.
	PriorityHigh
)

type priorityCtxKey struct{}

// WithPriority attaches p to ctx for every NNTP request made using it (and
// every context derived from it, e.g. via context.WithTimeout).
func WithPriority(ctx context.Context, p Priority) context.Context {
	return context.WithValue(ctx, priorityCtxKey{}, p)
}

// PriorityFrom returns the priority ctx carries, PriorityNormal when none.
func PriorityFrom(ctx context.Context) Priority {
	return priorityFrom(ctx)
}

func priorityFrom(ctx context.Context) Priority {
	if ctx == nil {
		return PriorityNormal
	}
	if p, ok := ctx.Value(priorityCtxKey{}).(Priority); ok {
		return p
	}
	return PriorityNormal
}

// slotRank orders waiters for a connection slot: playback, then urgent
// repair, then everything else.
func slotRank(p Priority) int {
	switch p {
	case PriorityHigh:
		return 2
	case PriorityUrgent:
		return 1
	}
	return 0
}

// slotWaitMaxAge bounds how long a lower-priority waiter can be passed
// over: once the longest waiter has waited this long it is served next,
// whatever waits behind it, so background work is never starved by a
// steady stream of playback reads. A variable so tests can shorten it.
var slotWaitMaxAge = 5 * time.Second

// slotWaiter is one request queued for a provider's connection slot.
type slotWaiter struct {
	rank    int
	since   int64 // nanotimeNow at enqueue
	granted bool  // a slot was handed over; set under slotMu
	ready   chan struct{}
}

// Connection slots. pp.slots stays the count of slots in use; slotMu orders
// every blocking acquire and every release. A release with a waiter queued
// hands its slot straight to the best waiter and leaves the token in the
// channel, so a free slot exists only while nobody waits: a non-blocking
// try never takes a slot ahead of a waiter.

// tryAcquireSlot takes a free slot without waiting.
func (pp *ProviderPool) tryAcquireSlot() bool {
	select {
	case pp.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// acquireSlot waits for a slot of pp. Waiters are served highest priority
// first, first come first served within a priority, except that the
// longest waiter goes first once it has waited slotWaitMaxAge. It returns
// ctx's error when ctx ends first, holding no slot.
func (pp *ProviderPool) acquireSlot(ctx context.Context, p Priority) error {
	pp.slotMu.Lock()
	if pp.tryAcquireSlot() {
		pp.slotMu.Unlock()
		return nil
	}
	w := &slotWaiter{rank: slotRank(p), since: nanotimeNow(), ready: make(chan struct{})}
	pp.slotWaiters = append(pp.slotWaiters, w)
	pp.slotMu.Unlock()

	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
	}
	pp.slotMu.Lock()
	if w.granted {
		// Handed a slot as ctx ended: pass it on.
		pp.slotMu.Unlock()
		pp.releaseSlot()
		return ctx.Err()
	}
	for i, q := range pp.slotWaiters {
		if q == w {
			pp.slotWaiters = append(pp.slotWaiters[:i], pp.slotWaiters[i+1:]...)
			break
		}
	}
	pp.slotMu.Unlock()
	return ctx.Err()
}

// releaseSlot gives back a slot taken by tryAcquireSlot or acquireSlot,
// handing it to the next waiter if any.
func (pp *ProviderPool) releaseSlot() {
	pp.slotMu.Lock()
	defer pp.slotMu.Unlock()
	if i := pp.nextSlotWaiter(nanotimeNow()); i >= 0 {
		w := pp.slotWaiters[i]
		pp.slotWaiters = append(pp.slotWaiters[:i], pp.slotWaiters[i+1:]...)
		w.granted = true
		close(w.ready)
		return
	}
	<-pp.slots
}

// nextSlotWaiter picks the waiter a freed slot goes to, -1 when none.
// slotWaiters is in arrival order. Caller holds slotMu.
func (pp *ProviderPool) nextSlotWaiter(now int64) int {
	if len(pp.slotWaiters) == 0 {
		return -1
	}
	if now-pp.slotWaiters[0].since >= int64(slotWaitMaxAge) {
		return 0
	}
	best := 0
	for i, w := range pp.slotWaiters[1:] {
		if w.rank > pp.slotWaiters[best].rank {
			best = i + 1
		}
	}
	return best
}
