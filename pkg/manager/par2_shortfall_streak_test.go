package manager

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// A recovery shortfall left by PAR2 packets that failed their checksum (a
// provider mis-serving PAR2 articles) is suspect: not terminal on its first
// pass, terminal once the same cause has recurred par2SuspectAttemptLimit
// times. Before, it was transient and backed off to the 6-hour cap for good.
func TestPar2MisservedShortfallTerminalAfterSuspectLimit(t *testing.T) {
	p, _ := newTestPar2Repair(t)
	short := par2RecoveryShortfall(12, 9, 0, 3)
	if c := classifyPar2Failure(short); c.terminal || !c.suspect {
		t.Fatalf("first pass classed %q, want suspect (not terminal)", c.name())
	}
	const id = "nzb-misserved"
	for pass := 1; pass <= par2SuspectAttemptLimit; pass++ {
		class := p.recordPar2Outcome(id, short, 0)
		st, err := p.manager.storage.GetPar2RepairState(id)
		if err != nil || st == nil {
			t.Fatalf("pass %d: no state: %v", pass, err)
		}
		if pass < par2SuspectAttemptLimit {
			if class.terminal || st.Terminal || st.NextRetryAt.IsZero() {
				t.Fatalf("pass %d: terminal=%v state terminal=%v next retry %v, want a backed-off retry", pass, class.terminal, st.Terminal, st.NextRetryAt)
			}
			continue
		}
		if !class.terminal || !st.Terminal || st.SuspectCount != par2SuspectAttemptLimit {
			t.Fatalf("pass %d: terminal=%v state terminal=%v suspect=%d, want terminal at suspect %d",
				pass, class.terminal, st.Terminal, st.SuspectCount, par2SuspectAttemptLimit)
		}
		if !strings.Contains(st.TerminalReason, "failed their checksum") {
			t.Fatalf("reason %q, want the shortfall's cause", st.TerminalReason)
		}
	}
}

// A shortfall left by PAR2 fetches that failed without a 430 stays transient
// while it changes or is broken by another outcome, and turns terminal when
// the same shortfall has come back par2TransportShortfallLimit passes in a
// row over at least par2TransportShortfallWindow, whatever the number of
// failed fetches each time. Six passes inside the window (the backoff puts
// them about 2.5 hours apart from the first) are not enough: a provider
// outage can last that long.
func TestPar2TransportShortfallStreak(t *testing.T) {
	p, _ := newTestPar2Repair(t)
	store := p.manager.storage
	terminalOn := func(id string, errs ...error) []bool {
		var out []bool
		for _, err := range errs {
			out = append(out, p.recordPar2Outcome(id, err, 0).terminal)
		}
		return out
	}
	same := func(n int) []error {
		var out []error
		for i := 0; i < n; i++ {
			out = append(out, par2RecoveryShortfall(12, 9, 1+i%3, 0))
		}
		return out
	}
	// backdate moves id's streak start back by d, as a streak whose passes
	// were spread over the backoff would have it.
	backdate := func(id string, d time.Duration) {
		st, err := store.GetPar2RepairState(id)
		if err != nil || st == nil || st.ShortfallSince.IsZero() {
			t.Fatalf("%s: no streak to backdate (%+v, %v)", id, st, err)
		}
		st.ShortfallSince = st.ShortfallSince.Add(-d)
		if err := store.SavePar2RepairState(st); err != nil {
			t.Fatal(err)
		}
	}
	if c := classifyPar2Failure(par2RecoveryShortfall(12, 9, 2, 0)); c.terminal || c.suspect {
		t.Fatalf("one pass classed %q, want transient", c.name())
	}

	// Back to back: well past the count, inside the window.
	if got := terminalOn("fast", same(2*par2TransportShortfallLimit)...); got[len(got)-1] {
		t.Fatalf("same shortfall %d times within minutes: terminal %v, want transient (an outage can last that long)", len(got), got)
	}

	// Spread over the window: terminal on the limit-th pass, not before.
	got := terminalOn("same", same(par2TransportShortfallLimit-1)...)
	for _, term := range got {
		if term {
			t.Fatalf("same shortfall %d times: terminal %v, want none yet", len(got), got)
		}
	}
	backdate("same", par2TransportShortfallWindow)
	if got := terminalOn("same", same(1)...); !got[0] {
		t.Fatalf("same shortfall %d times over %s: not terminal", par2TransportShortfallLimit, par2TransportShortfallWindow)
	}
	st, err := store.GetPar2RepairState("same")
	if err != nil || st == nil {
		t.Fatalf("no state: %v", err)
	}
	if !st.Terminal || !strings.Contains(st.TerminalReason, "12 damaged slices but only 9") || !strings.Contains(st.TerminalReason, "re-grab") {
		t.Fatalf("state terminal=%v reason %q, want terminal naming the shortfall and a re-grab", st.Terminal, st.TerminalReason)
	}

	// Old enough but short of the count: not terminal.
	terminalOn("few", same(1)...)
	backdate("few", 2*par2TransportShortfallWindow)
	if got := terminalOn("few", same(par2TransportShortfallLimit-2)...); got[len(got)-1] {
		t.Fatalf("same shortfall %d times over two windows: terminal %v, want the count to matter too", par2TransportShortfallLimit-1, got)
	}

	// Anything else between two runs starts the count and the window again.
	resets := map[string]error{
		"different counts": par2RecoveryShortfall(12, 8, 1, 0),
		"success":          nil,
		"other failure":    errors.New("fetch: connection reset"),
	}
	for name, mid := range resets {
		id := "reset-" + name
		terminalOn(id, same(par2TransportShortfallLimit-1)...)
		backdate(id, par2TransportShortfallWindow)
		terminalOn(id, mid)
		if got := terminalOn(id, same(par2TransportShortfallLimit-1)...); got[len(got)-1] {
			t.Fatalf("%s between two runs: terminal %v, want the count reset", name, got)
		}
		if st, _ := store.GetPar2RepairState(id); st == nil || time.Since(st.ShortfallSince) > time.Minute {
			t.Fatalf("%s between two runs: streak start %v, want it restarted", name, st)
		}
	}
}
