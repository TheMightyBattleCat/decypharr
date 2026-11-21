package usenet

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// cleanupLoops counts goroutines running cleanupIdleFS.
func cleanupLoops() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), ".cleanupIdleFS(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// Close ends the idle-reader loop New started. Before the fix the loop
// ranged over its ticker for ever, so every in-process restart left one
// goroutine behind holding the old instance and its client and stores.
// Counted as a delta: other tests' instances may still have theirs.
func TestCloseEndsIdleCleanupLoop(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	cfg := config.Get()
	old := cfg.Usenet
	cfg.Usenet = config.Usenet{
		// Never dialled: nothing here fetches.
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1, Priority: 1}},
		MaxConnections: 1,
		DiskBufferPath: t.TempDir(),
	}
	t.Cleanup(func() { cfg.Usenet = old })

	before := cleanupLoops()
	u, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for deadline := time.Now().Add(time.Second); cleanupLoops() != before+1; {
		if time.Now().After(deadline) {
			_ = u.Close()
			t.Fatalf("setup: %d cleanup loops after New, want %d", cleanupLoops(), before+1)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := u.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for deadline := time.Now().Add(time.Second); cleanupLoops() != before; {
		if time.Now().After(deadline) {
			t.Fatalf("%d cleanup loops 1 s after Close, want %d: Close left the idle-reader loop running", cleanupLoops(), before)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// A second Close (shutdown after a failed restart) must not panic.
	if err := u.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
