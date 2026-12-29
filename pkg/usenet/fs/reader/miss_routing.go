package reader

import (
	"math/bits"
	"slices"
	"sync"
)

// Miss routing for one file.
//
// A provider that lacks one article of a file often lacks many of them, but
// each fetch starts from the same provider order, so the first provider is
// asked for every article it does not have. That is cheap when it says so at
// once and expensive when it does not: on 2026-12-29 the priority-1 provider
// took 1.23 s for each 430 while others took 0.01-0.5 s, and one film it held
// about half of paid that for every second article.
//
// The fetcher therefore keeps each provider's recent answers for this file.
// One that lacks at least missLatePercent of them is asked late: after the
// other fast primaries, still before primaries measured slow and before any
// backup (nntp.WithLateHosts). It is back in its place once it lacks under
// missBackPercent.
//
// Only articles some provider served are counted. One that is gone everywhere
// says nothing about which provider to ask first. While a provider is asked
// late, only the articles it was asked for first count: the others are ones
// the providers before it lacked, and serving those says nothing about how
// much of the file it holds.
const (
	// missWindow: how many of a provider's latest answers are kept.
	missWindow = 16
	// missMinAnswers: answers needed before a provider can be judged.
	missMinAnswers = 8
	// missLatePercent / missBackPercent: the share of articles a provider
	// lacks at which it is asked late, and below which it no longer is. The
	// gap keeps a file with patchy holes from flipping the order.
	missLatePercent = 50
	missBackPercent = 25
	// missRetestEvery: while a provider is asked late, one fetch in this many
	// asks in the normal order, so a provider that lacks only the first part
	// of a file gets its place back.
	missRetestEvery = 32
)

// missRouter keeps each provider's recent answers for one file. The zero
// value is ready to use.
type missRouter struct {
	mu      sync.Mutex
	hosts   map[string]*hostAnswers
	late    []string // hosts asked late now
	fetches int      // retestable fetches since a host was first late
}

// hostAnswers is one provider's last answers, newest in bit 0; a set bit is
// an article it lacked.
type hostAnswers struct {
	missed uint16
	n      int
}

// missChange is a provider that has just started or stopped being asked late.
type missChange struct {
	host   string
	late   bool
	missed int // of the last answers
	of     int
}

// record adds one served article: missed are the providers that lacked it, in
// the order they were asked, served the one that had it. It returns the providers whose place changed.
func (r *missRouter) record(missed []string, served string) []missChange {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hosts == nil {
		r.hosts = make(map[string]*hostAnswers)
	}
	var changes []missChange
	first := served
	if len(missed) > 0 {
		first = missed[0]
	}
	note := func(host string, miss bool) {
		i := slices.Index(r.late, host)
		if host == "" || i >= 0 && host != first {
			return
		}
		a := r.hosts[host]
		if a == nil {
			a = &hostAnswers{}
			r.hosts[host] = a
		}
		a.missed <<= 1
		if miss {
			a.missed |= 1
		}
		a.n = min(a.n+1, missWindow)
		lacked := bits.OnesCount16(a.missed)
		switch {
		case i < 0 && a.n >= missMinAnswers && lacked*100 >= a.n*missLatePercent:
			if len(r.late) == 0 {
				r.fetches = 0
			}
			r.late = append(r.late, host)
			changes = append(changes, missChange{host: host, late: true, missed: lacked, of: a.n})
		case i >= 0 && lacked*100 < a.n*missBackPercent:
			r.late = slices.Delete(r.late, i, i+1)
			changes = append(changes, missChange{host: host, missed: lacked, of: a.n})
		}
	}
	for i, h := range missed {
		// A retry can hear the same provider twice for one article.
		if h != served && !slices.Contains(missed[:i], h) {
			note(h, true)
		}
	}
	note(served, false)
	return changes
}

// lateHosts returns the providers the next fetch should ask late. With
// mayRetest, one call in missRetestEvery returns none.
func (r *missRouter) lateHosts(mayRetest bool) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.late) == 0 {
		return nil
	}
	if mayRetest {
		r.fetches++
		if r.fetches%missRetestEvery == 0 {
			return nil
		}
	}
	return slices.Clone(r.late)
}

// noteArticleAnswers records who had a served article and who lacked it, and
// logs a provider whose place in the order changed for this file.
func (sf *SegmentFetcher) noteArticleAnswers(missed []string, served string) {
	for _, ch := range sf.misses.record(missed, served) {
		msg := "Provider lacks many of this file's articles; asking it after the other fast providers"
		if !ch.late {
			msg = "Provider has this file's articles again; asking it in its normal place"
		}
		sf.logger.Debug().
			Str("component", "fetcher").
			Str("provider", ch.host).
			Int("missing", ch.missed).
			Int("answers", ch.of).
			Msg(msg)
	}
}
