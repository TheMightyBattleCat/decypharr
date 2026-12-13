package manager

import (
	"slices"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// An id that is not stored (removed meanwhile by a sweep or another tab) must
// not stop the batch: the entries after it are still deleted.
func TestDeleteTorrentsSkipsUnknownID(t *testing.T) {
	m := newTestManager(t)
	for _, id := range []string{"batch-k1", "batch-k3"} {
		addTestEntry(t, m, &storage.Entry{InfoHash: id, Name: id, Protocol: config.ProtocolNZB})
	}

	res := m.DeleteTorrents([]string{"batch-k1", "batch-gone", "batch-k3"}, false)

	if want := []string{"batch-k1", "batch-k3"}; !slices.Equal(res.Deleted, want) {
		t.Errorf("deleted = %v, want %v", res.Deleted, want)
	}
	if want := []string{"batch-gone"}; !slices.Equal(res.NotFound, want) {
		t.Errorf("not_found = %v, want %v", res.NotFound, want)
	}
	if len(res.Failed) != 0 {
		t.Errorf("failed = %v, want none", res.Failed)
	}
	for _, id := range []string{"batch-k1", "batch-k3"} {
		if _, err := m.GetEntry(id); err == nil {
			t.Errorf("%s is still stored", id)
		}
	}
}
