package storage

import (
	"errors"
	"slices"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// DeleteWhereQueuedResult reports a cleanup that failed for an entry whose
// record is gone, apart from the entries deleted whole.
func TestDeleteWhereQueuedResultReportsCleanupFailures(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	s, err := NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, h := range []string{"q-1", "q-2", "q-3"} {
		if err := s.AddQueue(&Entry{InfoHash: h, Name: "n" + h, Protocol: config.ProtocolNZB}); err != nil {
			t.Fatal(err)
		}
	}
	res := s.DeleteWhereQueuedResult(nil, func(e *Entry) error {
		if e.InfoHash == "q-2" {
			return errors.New("debrid down")
		}
		return nil
	})
	slices.Sort(res.Deleted)
	if !slices.Equal(res.Deleted, []string{"q-1", "q-3"}) || len(res.Failed) != 0 || res.Err != nil {
		t.Errorf("deleted %v failed %v err %v", res.Deleted, res.Failed, res.Err)
	}
	if len(res.CleanupFailed) != 1 || res.CleanupFailed[0].Entry.InfoHash != "q-2" {
		t.Errorf("cleanup failures = %+v, want q-2", res.CleanupFailed)
	}
	if _, err := s.GetQueued("q-2"); err == nil {
		t.Error("q-2's record should be gone")
	}
}
