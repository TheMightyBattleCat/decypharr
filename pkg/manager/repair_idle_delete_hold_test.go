package manager

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A restored database can hold a deferred delete from the time of the
// snapshot. The start that swaps it in must not carry it out while the
// post-restore hold is on; releasing the hold does.
func TestDeferredDeleteWaitsForPostRestoreHold(t *testing.T) {
	m, strg := newTestManagerForReapVerdict(t)
	m.logger = zerolog.Nop()
	m.activeStreams = xsync.NewMap[string, *ActiveStream]()
	prevOnSaved := config.OnSaved
	t.Cleanup(func() {
		config.OnSaved = prevOnSaved
		backup.SetPreActionHook(nil)
	})
	m.initBackup()
	r := &Repair{manager: m, logger: zerolog.Nop(), parentCtx: context.Background(),
		deleteEntryFn: func(h string) error { return m.deleteEntry(h, false) }}
	m.repair = r

	e := &storage.Entry{InfoHash: "old", Name: "Show.S01E01", Protocol: config.ProtocolTorrent,
		Files: map[string]*storage.File{"e.mkv": {Name: "e.mkv", InfoHash: "old", Size: 1, AddedOn: time.Now()}}}
	if err := strg.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
	// "gone" has no entry: its record is kept under the hold too.
	for _, hash := range []string{"old", "gone"} {
		if err := strg.SavePendingDelete(&storage.PendingDelete{InfoHash: hash, Name: e.Name, Since: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(config.GetMainPath(), backup.PostRestoreHoldFile), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	pending := func() (n int) {
		_ = strg.ForEachPendingDelete(func(*storage.PendingDelete) { n++ })
		return n
	}

	r.resumeIdleDeletes()
	if ok, _ := m.EntryExists("old"); !ok {
		t.Fatal("entry deleted while the post-restore hold is on")
	}
	if n := pending(); n != 2 {
		t.Fatalf("%d pending delete record(s) under the hold, want 2", n)
	}

	rel, ok := m.Backup().(backup.HoldReleaser)
	if !ok {
		t.Fatal("backup service cannot release the hold")
	}
	if err := rel.ReleaseHold(); err != nil {
		t.Fatal(err)
	}
	if ok, _ := m.EntryExists("old"); ok {
		t.Fatal("deferred delete not run when the hold was released")
	}
	if n := pending(); n != 0 {
		t.Fatalf("%d pending delete record(s) left after the release", n)
	}
}
