package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
)

// newDamageTestStorage writes one entry and one repair run, closes the
// storage and returns its folder.
func newDamageTestStorage(t *testing.T) string {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	dir := t.TempDir()
	s, err := NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	e := &Entry{InfoHash: "abc123", Name: "Some.Release", Protocol: "nzb", AddedOn: time.Now(),
		Files: map[string]*File{"a.mkv": {Name: "a.mkv", Size: 100}}}
	if err := s.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveRepairRun(&RepairRun{ID: "run-1", StartedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

// appendZeros extends a store file with zero bytes: the size grew but the
// data never reached the disk. The store drops such a tail and keeps every
// record before it.
func appendZeros(t *testing.T, path string, n int) {
	t.Helper()
	appendBytes(t, path, make([]byte, n))
}

// appendDamage extends a store file with a zero record length followed by
// a byte that is not zero: not an unwritten tail, so the store refuses it.
func appendDamage(t *testing.T, path string) {
	t.Helper()
	appendBytes(t, path, append(make([]byte, 64), 1))
}

func appendBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
}

// movedAsideSuffix is the suffix start-up gives a damaged store it moves
// aside: <name>.db.corrupt-<time>.
const movedAsideSuffix = ".corrupt-"

func corruptCopies(t *testing.T, dir string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.db"+movedAsideSuffix+"*"))
	if err != nil {
		t.Fatal(err)
	}
	return matches
}

// A damaged store that holds only history or rebuildable state is moved
// aside and started empty: the program starts, the damaged bytes are kept.
func TestDamagedRebuildableStoreIsMovedAsideAndStartedEmpty(t *testing.T) {
	for _, name := range []string{"repair_runs", "par2_repair_attempts", "regrab_guard"} {
		t.Run(name, func(t *testing.T) {
			dir := newDamageTestStorage(t)
			path := filepath.Join(dir, name+".db")
			appendDamage(t, path)
			damaged, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}

			s, err := NewStorage(dir)
			if err != nil {
				t.Fatalf("NewStorage with a damaged %s.db: %v", name, err)
			}
			defer s.Close()

			copies := corruptCopies(t, dir)
			if len(copies) != 1 || !strings.HasPrefix(filepath.Base(copies[0]), name+".db"+movedAsideSuffix) {
				t.Fatalf("moved-aside copies %v, want one %s.db%s<time>", copies, name, movedAsideSuffix)
			}
			kept, err := os.ReadFile(copies[0])
			if err != nil || !bytes.Equal(kept, damaged) {
				t.Fatalf("moved-aside copy differs from the damaged file (err %v)", err)
			}

			if name == "repair_runs" {
				runs, err := s.ListRepairRuns()
				if err != nil || len(runs) != 0 {
					t.Fatalf("repair runs after the move-aside: %d, %v; want an empty history", len(runs), err)
				}
			}
			if got, err := s.Get("abc123"); err != nil || got == nil {
				t.Fatalf("entry lost after a damaged %s.db: %v", name, err)
			}
			if err := s.SaveRepairRun(&RepairRun{ID: "run-2", StartedAt: time.Now()}); err != nil {
				t.Fatalf("write after the move-aside: %v", err)
			}
		})
	}
}

// A damaged store holding the library stops the start with an error that
// names the file and the way back (a backup), and leaves the file in place.
func TestDamagedLibraryStoreStopsStartAndNamesTheFile(t *testing.T) {
	cases := []struct {
		name   string
		damage func(t *testing.T, path string)
	}{
		{"entries", func(t *testing.T, path string) {
			// The last record has its full length but its checksum bytes
			// never reached the disk.
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			copy(data[len(data)-4:], []byte{0, 0, 0, 0})
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}
		}},
		{"queue", func(t *testing.T, path string) { appendDamage(t, path) }},
		{"pending_deletes", func(t *testing.T, path string) { appendDamage(t, path) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := newDamageTestStorage(t)
			path := filepath.Join(dir, tc.name+".db")
			tc.damage(t, path)
			damaged, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}

			s, err := NewStorage(dir)
			if err == nil {
				_ = s.Close()
				t.Fatalf("NewStorage opened a damaged %s.db", tc.name)
			}
			if !errors.Is(err, appendstore.ErrCorruptedData) {
				t.Errorf("error %v does not wrap ErrCorruptedData", err)
			}
			if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "Restore the db folder from a backup, then start Decypharr again") {
				t.Errorf("error %q does not name %s and say to restore the db folder from a backup", err, path)
			}
			if after, rerr := os.ReadFile(path); rerr != nil || !bytes.Equal(after, damaged) {
				t.Errorf("%s.db was changed or moved (err %v)", tc.name, rerr)
			}
			if copies := corruptCopies(t, dir); len(copies) != 0 {
				t.Errorf("library store moved aside: %v", copies)
			}
		})
	}
}

// Only damage moves a store aside. A store another process holds open
// (the offline backup command racing the server) is left alone.
func TestLockedStoreIsNotMovedAside(t *testing.T) {
	dir := newDamageTestStorage(t)
	open, err := NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()

	s, err := NewStorage(dir)
	if err == nil {
		_ = s.Close()
		t.Fatal("second NewStorage on an open folder succeeded")
	}
	if !errors.Is(err, appendstore.ErrStoreLocked) {
		t.Errorf("error %v, want ErrStoreLocked", err)
	}
	if copies := corruptCopies(t, dir); len(copies) != 0 {
		t.Fatalf("locked store moved aside: %v", copies)
	}
	runs, err := open.ListRepairRuns()
	if err != nil || len(runs) != 1 {
		t.Fatalf("repair runs in the open storage: %d, %v; want 1", len(runs), err)
	}
}

// A store whose file ends in zeros where the next record should start lost
// only writes that never reached the disk. The start keeps every record
// before the zeros, for the library stores and the rebuildable ones alike
// (nothing is moved aside), and the store takes the next write.
func TestZeroTailKeepsEveryRecordAndStarts(t *testing.T) {
	for _, name := range []string{"entries", "queue", "pending_deletes", "repair_runs", "regrab_guard"} {
		for _, n := range []int{4, 64, 4096} {
			dir := newDamageTestStorage(t)
			seed, err := NewStorage(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := seed.AddQueue(&Entry{InfoHash: "q1", Name: "Queued", Protocol: "nzb", AddedOn: time.Now()}); err != nil {
				t.Fatal(err)
			}
			if err := seed.SavePendingDelete(&PendingDelete{InfoHash: "d1"}); err != nil {
				t.Fatal(err)
			}
			if err := seed.SaveRegrabGuardRecord(&RegrabGuardRecord{Identity: "g1"}); err != nil {
				t.Fatal(err)
			}
			if err := seed.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, name+".db")
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			appendZeros(t, path, n)

			s, err := NewStorage(dir)
			if err != nil {
				t.Fatalf("%s.db with %d zero bytes after its last record: the start fails: %v", name, n, err)
			}
			if copies := corruptCopies(t, dir); len(copies) != 0 {
				t.Errorf("%s.db with %d zero bytes: moved aside %v", name, n, copies)
			}
			if got := s.storeByName(name).Len(); got != 1 {
				t.Errorf("%s.db with %d zero bytes: %d records after the start, want 1", name, n, got)
			}
			if after, err := os.Stat(path); err != nil || after.Size() != info.Size() {
				t.Errorf("%s.db with %d zero bytes: zeros not cut off (err %v)", name, n, err)
			}
			if name == "entries" {
				if err := s.AddOrUpdate(&Entry{InfoHash: "after", Name: "After", Protocol: "nzb", AddedOn: time.Now(),
					Files: map[string]*File{"b.mkv": {Name: "b.mkv", Size: 1}}}); err != nil {
					t.Fatalf("entries.db with %d zero bytes: write after the start: %v", n, err)
				}
			}
			_ = s.Close()

			if name != "entries" {
				continue
			}
			again, err := NewStorage(dir)
			if err != nil {
				t.Fatalf("entries.db with %d zero bytes: second start: %v", n, err)
			}
			if _, err := again.Get("after"); err != nil || again.storeByName("entries").Len() != 2 {
				t.Errorf("entries.db with %d zero bytes: after the second start %d entries, the new one: %v",
					n, again.storeByName("entries").Len(), err)
			}
			_ = again.Close()
		}
	}
}

// A store file cut before any of its header reached the disk (all zeros,
// shorter than a header) holds nothing: the start writes it again.
func TestAllZeroShortStoreFileStarts(t *testing.T) {
	for _, name := range []string{"entries", "pending_deletes", "repair_runs"} {
		dir := newDamageTestStorage(t)
		path := filepath.Join(dir, name+".db")
		if err := os.WriteFile(path, make([]byte, 8), 0o644); err != nil {
			t.Fatal(err)
		}
		s, err := NewStorage(dir)
		if err != nil {
			t.Fatalf("%s.db holding 8 zero bytes: the start fails: %v", name, err)
		}
		if copies := corruptCopies(t, dir); len(copies) != 0 {
			t.Errorf("%s.db holding 8 zero bytes: moved aside %v", name, copies)
		}
		if got := s.storeByName(name).Len(); got != 0 {
			t.Errorf("%s.db holding 8 zero bytes: %d records, want 0", name, got)
		}
		_ = s.Close()
	}
}

// A store file that holds no record and no valid header (a header cut short
// after part of it landed, or a file of zeros at least a header long) is
// moved aside and started empty, the library stores included. The other
// stores keep their records.
func TestStoreFileWithNoRecordAndNoHeaderStartsEmpty(t *testing.T) {
	cases := []struct {
		shape  string
		damage func(t *testing.T, path string)
	}{
		{"header cut to 8 bytes", func(t *testing.T, path string) {
			if err := os.Truncate(path, 8); err != nil {
				t.Fatal(err)
			}
		}},
		{"header cut to 15 bytes", func(t *testing.T, path string) {
			if err := os.Truncate(path, 15); err != nil {
				t.Fatal(err)
			}
		}},
		{"16 zero bytes", func(t *testing.T, path string) {
			if err := os.WriteFile(path, make([]byte, 16), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
		{"4096 zero bytes", func(t *testing.T, path string) {
			if err := os.WriteFile(path, make([]byte, 4096), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, name := range []string{"entries", "pending_deletes", "repair_runs"} {
		for _, tc := range cases {
			t.Run(name+"/"+tc.shape, func(t *testing.T) {
				dir := newDamageTestStorage(t)
				path := filepath.Join(dir, name+".db")
				tc.damage(t, path)
				damaged, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}

				s, err := NewStorage(dir)
				if err != nil {
					t.Fatalf("the start fails: %v", err)
				}
				defer s.Close()

				copies := corruptCopies(t, dir)
				if len(copies) != 1 || !strings.HasPrefix(filepath.Base(copies[0]), name+".db"+movedAsideSuffix) {
					t.Fatalf("moved-aside copies %v, want one %s.db%s<time>", copies, name, movedAsideSuffix)
				}
				if kept, err := os.ReadFile(copies[0]); err != nil || !bytes.Equal(kept, damaged) {
					t.Fatalf("moved-aside copy differs from the damaged file (err %v)", err)
				}
				if got := s.storeByName(name).Len(); got != 0 {
					t.Errorf("%d records after the start, want 0", got)
				}
				if name != "entries" {
					if got, err := s.Get("abc123"); err != nil || got == nil {
						t.Errorf("entry lost: %v", err)
					}
				}
				if name != "repair_runs" {
					if runs, err := s.ListRepairRuns(); err != nil || len(runs) != 1 {
						t.Errorf("repair runs after the start: %d, %v; want 1", len(runs), err)
					}
				}
				if err := s.AddOrUpdate(&Entry{InfoHash: "after", Name: "After", Protocol: "nzb", AddedOn: time.Now(),
					Files: map[string]*File{"b.mkv": {Name: "b.mkv", Size: 1}}}); err != nil {
					t.Fatalf("write after the start: %v", err)
				}
			})
		}
	}
}

// A store file whose header is damaged in front of its records still stops
// the start and is left in place: its records may be recoverable.
func TestDamagedHeaderInFrontOfRecordsStillRefuses(t *testing.T) {
	for _, header := range [][]byte{make([]byte, 16), []byte("XXXX")} {
		dir := newDamageTestStorage(t)
		path := filepath.Join(dir, "entries.db")
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		copy(data, header)
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}

		s, err := NewStorage(dir)
		if err == nil {
			_ = s.Close()
			t.Fatalf("header %q: NewStorage opened entries.db with a damaged header in front of its records", header)
		}
		if !errors.Is(err, appendstore.ErrCorruptedData) {
			t.Errorf("header %q: error %v does not wrap ErrCorruptedData", header, err)
		}
		if after, rerr := os.ReadFile(path); rerr != nil || !bytes.Equal(after, data) {
			t.Errorf("header %q: entries.db was changed or moved (err %v)", header, rerr)
		}
		if copies := corruptCopies(t, dir); len(copies) != 0 {
			t.Errorf("header %q: moved aside %v", header, copies)
		}
	}
}
