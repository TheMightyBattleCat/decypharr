//go:build linux || darwin

package storage

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// An entry save or delete writes two stores, the name index and the entries.
// With the disk full for one of them and not the other (a write that fits in
// a file's last allocated block still succeeds on a full disk), the call must
// report the failure, and after the next start a folder that is listed must
// also open. The writes run in a child process under a file size limit
// (RLIMIT_FSIZE) standing in for the full disk.

const splitSaveChildEnv = "SPLIT_ENTRY_SAVE_CHILD"

func splitSaveEntry(hash, name string, files ...string) *Entry {
	e := &Entry{InfoHash: hash, Name: name, Protocol: config.ProtocolNZB, Category: "radarr", IsComplete: true,
		AddedOn: time.Unix(1700000000, 0), Files: map[string]*File{}}
	for i, f := range files {
		e.Files[f] = &File{Name: f, Size: int64(1000 + i), InfoHash: hash, AddedOn: time.Unix(1700000000+int64(i), 0)}
	}
	return e
}

func splitSaveStoreSize(t *testing.T, dir, store string) int64 {
	t.Helper()
	info, err := os.Stat(filepath.Join(dir, store+".db"))
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func TestEntrySaveOnAFullDiskKeepsTheNameIndexInStep(t *testing.T) {
	if os.Getenv(splitSaveChildEnv) != "" {
		t.Skip("parent only")
	}
	for _, scen := range []string{"items-full-save", "entries-full-save", "items-full-delete", "entries-full-delete"} {
		t.Run(scen, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestEntrySaveOnAFullDiskChild$", "-test.v", "-test.timeout=5m")
			cmd.Env = append(os.Environ(), splitSaveChildEnv+"="+scen, "SPLIT_ENTRY_SAVE_DIR="+dir)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("child failed: %v\n%s", err, out)
			}
			var opLine string
			for _, line := range strings.Split(string(out), "\n") {
				if i := strings.Index(line, "SPLITOP "); i >= 0 {
					opLine = line[i+len("SPLITOP "):]
				}
			}
			if opLine == "" {
				t.Fatalf("child printed no op line:\n%s", out)
			}
			opFailed := !strings.Contains(opLine, "err=<nil>")
			// Each scenario fills the disk for one store the op writes, so
			// the op must report it.
			if !opFailed {
				t.Errorf("%s: the write failed on the full disk but the call returned nil (%s)", scen, opLine)
			}

			config.SetConfigPath(t.TempDir())
			t.Cleanup(config.Reset)
			s, err := NewStorage(dir)
			if err != nil {
				t.Fatalf("NewStorage after the full disk: %v", err)
			}
			defer s.Close()
			listed := false
			_ = s.ForEachMeta(func(m *EntryMetaInfo) error {
				if m.InfoHash == "h-split" {
					listed = true
				}
				return nil
			})
			item, itemErr := s.GetEntryItem("Split.Release")
			resolvable := false
			if itemErr == nil {
				if f, err := item.GetFile("s.mkv"); err == nil {
					if e, err := s.Get(f.InfoHash); err == nil && e != nil && e.Files["s.mkv"] != nil {
						resolvable = true
					}
				}
			}
			if listed != resolvable {
				t.Errorf("%s: after restart the entries and the name index disagree (op %s): folder listed=%v, file resolves=%v",
					scen, opLine, listed, resolvable)
			}
			if !listed && itemErr == nil {
				t.Errorf("%s: after restart the name index still names a folder no entry lists (op %s)", scen, opLine)
			}
		})
	}
}

func TestEntrySaveOnAFullDiskChild(t *testing.T) {
	scen := os.Getenv(splitSaveChildEnv)
	if scen == "" {
		t.Skip("child only")
	}
	dir := os.Getenv("SPLIT_ENTRY_SAVE_DIR")
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	s, err := NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("x", 64<<10)
	if strings.HasPrefix(scen, "items-full") {
		// items.db far larger than entries.db: a big name-index record only.
		files := map[string]*File{}
		for i := 0; i < 600; i++ {
			n := fmt.Sprintf("filler-%04d-%s.mkv", i, big[:64])
			files[n] = &File{Name: n, Size: 1, InfoHash: "h-filler"}
		}
		if err := s.UpdateItem(&EntryItem{Name: "Filler.Item", Files: files}); err != nil {
			t.Fatal(err)
		}
	} else {
		// entries.db far larger than items.db: a big entry-only field.
		e := splitSaveEntry("h-filler", "Filler.Entry", "f.mkv")
		e.Magnet = big
		if err := s.AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
	}
	if strings.HasSuffix(scen, "-delete") {
		if err := s.AddOrUpdate(splitSaveEntry("h-split", "Split.Release", "s.mkv")); err != nil {
			t.Fatal(err)
		}
	}
	ent, it := splitSaveStoreSize(t, dir, "entries"), splitSaveStoreSize(t, dir, "items")
	var limit uint64
	if strings.HasPrefix(scen, "items-full") {
		limit = uint64(ent) + 8<<10
		if uint64(it) < limit {
			t.Fatalf("items.db %d not larger than the limit %d", it, limit)
		}
	} else {
		limit = uint64(it) + 8<<10
		if uint64(ent) < limit {
			t.Fatalf("entries.db %d not larger than the limit %d", ent, limit)
		}
	}

	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &lim); err != nil {
		t.Fatal(err)
	}
	cut := lim
	cut.Cur = limit
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &cut); err != nil {
		t.Fatal(err)
	}
	if strings.HasSuffix(scen, "-save") {
		err = s.AddOrUpdate(splitSaveEntry("h-split", "Split.Release", "s.mkv"))
	} else {
		err = s.Delete("h-split")
	}
	if rerr := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &lim); rerr != nil {
		t.Fatal(rerr)
	}
	fmt.Printf("SPLITOP %s entries.db=%d items.db=%d limit=%d err=%v\n", scen, ent, it, limit, err)
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
