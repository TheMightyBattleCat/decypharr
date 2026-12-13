package reader

import (
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// /debug/stats shows how much of the usenet buffer pool's memory is idle
// blocks kept on the buffers' free lists, next to memory_in_use (which
// counts them).
func TestScratchStatsReportFreeList(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	st := ScratchStats()
	for _, k := range []string{"memory_in_use", "memory_free_list_bytes", "memory_free_list_blocks"} {
		v, ok := st[k]
		if !ok {
			t.Fatalf("scratch stats lack %q: %v", k, st)
		}
		if _, ok := v.(int64); !ok {
			t.Fatalf("%s is %T, want int64", k, v)
		}
	}
	if st["memory_free_list_bytes"].(int64) > st["memory_in_use"].(int64) {
		t.Fatalf("free list %d bytes exceeds memory in use %d", st["memory_free_list_bytes"], st["memory_in_use"])
	}
}
