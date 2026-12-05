package storage

import (
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

func TestDeletePar2RepairState(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	s, err := NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	// An entry that never had a PAR2 pass has no state to delete.
	if err := s.DeletePar2RepairState("never-saved"); err != nil {
		t.Fatalf("delete with no state: %v", err)
	}

	if err := s.SavePar2RepairState(&Par2RepairState{NzbID: "saved"}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeletePar2RepairState("saved"); err != nil {
		t.Fatalf("delete with state: %v", err)
	}
	if st, err := s.GetPar2RepairState("saved"); err == nil {
		t.Fatalf("state still present after delete: %+v", st)
	}
}
