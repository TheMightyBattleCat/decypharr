package usenet

import (
	"os"
	"testing"

	"github.com/sirrobot01/decypharr/internal/utils"
)

// TestMain starts the cached clock main starts in production: NNTP
// connection deadlines come from utils.Now(), which is frozen at process
// start otherwise, so every dial after the first HandshakeTimeout (10 s)
// of the test binary's life would fail its greeting read at once.
func TestMain(m *testing.M) {
	utils.StartGlobalCachedTime()
	os.Exit(m.Run())
}
