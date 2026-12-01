package manager

import "testing"

// ReclaimTerminal swaps only a terminal mark; a live claim or no entry
// refuses and is left as it was.
func TestRepairHandlerReclaimTerminalOnlyTakesATerminalMark(t *testing.T) {
	reg := newRepairHandlerRegistry(defaultRepairHandlerTTL)
	if reg.ReclaimTerminal("free", handlerRegrab) {
		t.Fatal("reclaimed an entry with no claim")
	}
	if _, _, exists := reg.State("free"); exists {
		t.Fatal("refused reclaim left a claim behind")
	}

	reg.MarkTerminal("dead")
	if !reg.ReclaimTerminal("dead", handlerRegrab) {
		t.Fatal("terminal mark not reclaimed")
	}
	if kind, terminal, _ := reg.State("dead"); kind != handlerRegrab || terminal {
		t.Fatalf("after reclaim kind=%v terminal=%v, want a live re-grab claim", kind, terminal)
	}

	for _, kind := range []repairHandlerKind{handlerPar2Queued, handlerPar2Running, handlerRegrab} {
		reg.Set("live", kind)
		if reg.ReclaimTerminal("live", handlerRegrab) {
			t.Fatalf("live %v claim reclaimed", kind)
		}
		if got, terminal, _ := reg.State("live"); got != kind || terminal {
			t.Fatalf("live %v claim became %v terminal=%v", kind, got, terminal)
		}
	}
}
