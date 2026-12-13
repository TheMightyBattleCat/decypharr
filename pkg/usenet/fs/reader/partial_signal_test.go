package reader

import (
	"context"
	"testing"
)

// A verification read that gets a 430 while some provider gave no answer
// trips the probe's partial latch, not its dead-segment latch: the checker
// can admit the file at once instead of waiting on a provider that may stay
// down, and still never takes it for broken. A 430 from every provider
// trips the dead latch only.
func TestVerificationReadTripsPartialLatchOnPartialAnswer(t *testing.T) {
	for _, c := range []struct {
		name          string
		p1            int32
		partial, dead bool
	}{
		{name: "p1_busy_p2_430", p1: ppBusy, partial: true},
		{name: "every_provider_430", p1: ppMissing, dead: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newPPEnv(t, -1)
			e.p1.mode.Store(c.p1)
			e.p2.mode.Store(ppMissing)
			sig := NewDeadSegmentSignal()
			vctx := ContextWithDeadSignal(ContextWithoutPadding(context.Background()), sig)

			if _, err := e.read(t, vctx, ppDead*ppSegSize, ppSegSize); err == nil {
				t.Fatal("the verification read of the faulted article got no error")
			}
			if sig.PartialSeen() != c.partial || sig.Detected() != c.dead {
				t.Fatalf("partial=%v dead=%v, want partial=%v dead=%v", sig.PartialSeen(), sig.Detected(), c.partial, c.dead)
			}
		})
	}
}
