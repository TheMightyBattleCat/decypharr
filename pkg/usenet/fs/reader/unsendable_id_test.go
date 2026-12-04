package reader

// A segment whose stored message ID holds white space (a record stored
// before NZB IDs were cleaned) cannot be asked of any provider: sent as is,
// it goes out as two arguments, every provider answers 501, and failover
// reads each as the provider refusing commands. The NNTP client refuses the
// ID before writing it; playback then treats that one segment as missing
// (padded, recorded, repair queued) and serves every other segment.

import (
	"bytes"
	"context"
	"testing"
)

func TestUnsendableMessageIDPadsThatSegmentOnly(t *testing.T) {
	e := newPPEnvIDs(t, -1, func(i int) string {
		if i == ppDead {
			return "<pp 7@test>"
		}
		return ppMessageID(i)
	})
	b, err := e.read(t, ContextForPlayback(context.Background()), 0, ppSegCount*ppSegSize)
	if err != nil {
		t.Fatalf("playback read: %v, want the segment padded and the rest served", err)
	}
	if got := zeroRuns(t, b, 0); got != ppDeadRange {
		t.Fatalf("zeros at %q, want %s", got, ppDeadRange)
	}
	want := bytes.Repeat([]byte{ppByte}, ppSegSize)
	for i := range ppSegCount {
		if i != ppDead && !bytes.Equal(b[i*ppSegSize:(i+1)*ppSegSize], want) {
			t.Errorf("segment %d is not the file's bytes", i)
		}
	}
	if n := e.p1.syntax.Load() + e.p2.syntax.Load(); n != 0 {
		t.Errorf("providers received %d BODY commands holding the unsendable ID", n)
	}
	if n := e.pending(t); n != 1 {
		t.Errorf("overlay records %d dead segment(s), want 1", n)
	}
	if e.repairs.Load() == 0 {
		t.Error("no repair queued for an article no provider can be asked for")
	}
	if ok, why := e.client.CanServe(context.Background()); !ok {
		t.Errorf("client cannot serve after the refused ID (%s): a provider was charged with a refusal", why)
	}
}
