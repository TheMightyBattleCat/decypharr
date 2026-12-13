package appendstore

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Several listings at once while another goroutine updates existing keys
// (two Arrs polling the history while an import updates the queue). The key
// set never changes, so every listing must return every key exactly once.
// Under -race the shared sorted-key cache is reported on the first rebuild.
func TestConcurrentForEachListsEveryKey(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "q.db"), Options{SyncInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const n = 200
	for i := 0; i < n; i++ {
		if err := s.Put(fmt.Sprintf("k%04d", i), []byte("v"), nil); err != nil {
			t.Fatal(err)
		}
	}
	var short, dup, listings atomic.Int64
	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() { // updates keep the sorted-key cache dirty
		defer writer.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_ = s.Put(fmt.Sprintf("k%04d", i%n), []byte("v2"), nil)
		}
	}()
	var readers sync.WaitGroup
	deadline := time.Now().Add(3 * time.Second)
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for time.Now().Before(deadline) {
				seen := map[string]int{}
				if err := s.ForEach(func(k string, _ []byte) error { seen[k]++; return nil }); err != nil {
					t.Error(err)
					return
				}
				listings.Add(1)
				if len(seen) != n {
					short.Add(1)
				}
				for _, c := range seen {
					if c > 1 {
						dup.Add(1)
						break
					}
				}
			}
		}()
	}
	readers.Wait()
	close(stop)
	writer.Wait()
	if short.Load() > 0 || dup.Load() > 0 {
		t.Errorf("%d listings: %d missed a key, %d listed a key twice", listings.Load(), short.Load(), dup.Load())
	}
}
