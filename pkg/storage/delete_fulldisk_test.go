//go:build linux || darwin

package storage

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

const deleteFullDiskChildEnv = "DELETE_FULL_DISK_CHILD"

// A delete is itself a write. With the disk full it must report the failure,
// and a queued download whose record stays must keep its files (its cleanup
// must not run). The deletes run in a child process under a file size limit
// (RLIMIT_FSIZE) standing in for the full disk.
func TestDeletesOnAFullDiskReportTheFailure(t *testing.T) {
	if os.Getenv(deleteFullDiskChildEnv) != "" {
		t.Skip("parent only")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestDeletesOnAFullDiskChild$", "-test.v", "-test.timeout=5m")
	cmd.Env = append(os.Environ(), deleteFullDiskChildEnv+"=1", "DELETE_FULL_DISK_DIR="+t.TempDir())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child failed: %v\n%s", err, out)
	}
}

func TestDeletesOnAFullDiskChild(t *testing.T) {
	if os.Getenv(deleteFullDiskChildEnv) == "" {
		t.Skip("child only")
	}
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	s, err := NewStorage(os.Getenv("DELETE_FULL_DISK_DIR"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.AddQueue(&Entry{InfoHash: "q-1", Name: "Queued", Protocol: config.ProtocolNZB}))
	for i, id := range []string{"new", "old"} {
		at := time.Unix(int64(1700000100-i), 0)
		must(s.SaveRepairRun(&RepairRun{ID: "run-" + id, Status: RepairRunCompleted, StartedAt: at}))
		must(s.SavePar2RepairAttempt(&Par2RepairAttempt{ID: "att-" + id, NzbID: "n1", StartedAt: at}))
	}

	var limit syscall.Rlimit
	must(syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit))
	cut := limit
	cut.Cur = 1
	must(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &cut))
	cleaned := 0
	errs := map[string]error{
		"DeleteWhereQueued": s.DeleteWhereQueued(nil, func(*Entry) error { cleaned++; return nil }),
		"DeleteQueued":      s.DeleteQueued("q-1", func(*Entry) error { cleaned++; return nil }),
		"PruneRepairRuns":   s.PruneRepairRuns(1),
		"ClearRepairRuns":   s.ClearRepairRuns(),
		"Prune attempts":    s.PrunePar2RepairAttempts(1),
		"Clear attempts":    s.ClearPar2RepairAttempts(),
	}
	must(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit))

	for name, err := range errs {
		if err == nil {
			t.Errorf("%s: the delete failed on the full disk but returned nil", name)
		}
	}
	if cleaned != 0 {
		t.Errorf("cleanup ran %d times for a record that was not deleted", cleaned)
	}
	if _, err := s.GetQueued("q-1"); err != nil {
		t.Errorf("queued record: %v", err)
	}
}
