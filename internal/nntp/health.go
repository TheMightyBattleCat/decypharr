package nntp

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Provider health: per-provider counts of the events that show a provider
// misbehaving (refused logins by kind, refused sessions, dial cooldowns,
// foreign bodies, STAT penalties, body deferrals), so Stats can answer
// "which provider is the problem" without reading logs. Observability only:
// nothing routes by these counts.

// An event's lastHour count reaches back healthBuckets buckets of
// healthBucket each: one hour.
const (
	healthBucket  = time.Minute
	healthBuckets = 60
)

// healthCount counts one kind of event since start and in the last hour.
// Events are rare (refusals, penalties), so a mutex is cheap enough.
type healthCount struct {
	total atomic.Int64

	mu     sync.Mutex
	counts [healthBuckets]int64
	stamps [healthBuckets]int64 // minute number the bucket's count belongs to
}

// add records one event at now (nanotimeNow).
func (h *healthCount) add(now int64) {
	h.total.Add(1)
	minute := now / int64(healthBucket)
	i := minute % healthBuckets
	h.mu.Lock()
	if h.stamps[i] != minute {
		h.stamps[i] = minute
		h.counts[i] = 0
	}
	h.counts[i]++
	h.mu.Unlock()
}

// lastHour is the number of events in the healthBuckets minutes up to now.
func (h *healthCount) lastHour(now int64) int64 {
	minute := now / int64(healthBucket)
	var n int64
	h.mu.Lock()
	for i := range h.counts {
		if age := minute - h.stamps[i]; age >= 0 && age < healthBuckets {
			n += h.counts[i]
		}
	}
	h.mu.Unlock()
	return n
}

func (h *healthCount) snapshot(now int64) map[string]int64 {
	return map[string]int64{"total": h.total.Load(), "last_hour": h.lastHour(now)}
}

// providerHealth holds a provider's health counts.
type providerHealth struct {
	// Dials whose greeting or login the provider refused, by kind.
	loginConnLimit healthCount // "connection limit" / "too many connections"
	loginAuth      healthCount // bad credentials, account refused (481/482/502)
	loginGreeting  healthCount // a greeting other than 200/201
	loginOther     healthCount // any other refusal code at login (e.g. 503 busy)
	// Refusal statuses on a live session (noteRefusal).
	sessionRefused healthCount
	// Dial cooldowns opened or lengthened (a failed dial or a refusal).
	cooldowns healthCount
	// BODY replies refused as another upload's article.
	foreignBodies healthCount
	// STAT checkouts and windows that cost the provider the routing penalty.
	statPenalties healthCount
	// Times body routing put this primary behind the others.
	bodyDeferrals healthCount
}

// noteLoginRefusal counts a dial whose greeting or login the provider
// refused, by kind. A dial that failed below NNTP (network, TLS, timeout)
// is not a refusal and is counted only as a cooldown.
func (h *providerHealth) noteLoginRefusal(err error, now int64) {
	var nntpErr *Error
	switch {
	case isConnLimitRefusal(err):
		h.loginConnLimit.add(now)
	case strings.Contains(err.Error(), "unexpected greeting"):
		h.loginGreeting.add(now)
	case IsAuthenticationError(err) ||
		errors.As(err, &nntpErr) && nntpErr.Type == ErrorTypePermissionDenied:
		h.loginAuth.add(now)
	case errors.As(err, &nntpErr) && nntpErr.Code >= 400:
		h.loginOther.add(now)
	}
}

// snapshot is the provider's health counts for Stats.
func (h *providerHealth) snapshot(now int64) map[string]any {
	return map[string]any{
		"login_conn_limit": h.loginConnLimit.snapshot(now),
		"login_auth":       h.loginAuth.snapshot(now),
		"login_greeting":   h.loginGreeting.snapshot(now),
		"login_other":      h.loginOther.snapshot(now),
		"session_refused":  h.sessionRefused.snapshot(now),
		"cooldowns":        h.cooldowns.snapshot(now),
		"foreign_bodies":   h.foreignBodies.snapshot(now),
		"stat_penalties":   h.statPenalties.snapshot(now),
		"body_deferrals":   h.bodyDeferrals.snapshot(now),
	}
}
