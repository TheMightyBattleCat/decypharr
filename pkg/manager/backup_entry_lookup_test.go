package manager

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"google.golang.org/protobuf/proto"
)

// The link classifier's lookup says "not there" only on a not-found answer;
// a closed store is an error.
func TestBackupEntryLookupSeparatesMissingFromUnreadable(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get()
	st, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.UpdateItem(&storage.EntryItem{Name: "Folder", Size: 1,
		Files: map[string]*storage.File{"a.mkv": {Name: "a.mkv", Size: 1}}}); err != nil {
		t.Fatal(err)
	}
	lk := backupEntryLookup{st: st}

	check := func(label string, got bool, err error, want bool) {
		t.Helper()
		if err != nil || got != want {
			t.Errorf("%s = %v, %v; want %v, nil", label, got, err, want)
		}
	}
	ok, err := lk.EntryExists("Folder")
	check("present entry", ok, err, true)
	ok, err = lk.FileInEntry("Folder", "a.mkv")
	check("present file", ok, err, true)
	ok, err = lk.EntryExists("Gone")
	check("missing entry", ok, err, false)
	ok, err = lk.FileInEntry("Gone", "a.mkv")
	check("file of a missing entry", ok, err, false)
	ok, err = lk.FileInEntry("Folder", "b.mkv")
	check("missing file", ok, err, false)

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if ok, err := lk.EntryExists("Folder"); err == nil || ok {
		t.Errorf("EntryExists over a closed store = %v, %v; want an error", ok, err)
	}
	if ok, err := lk.FileInEntry("Folder", "a.mkv"); err == nil || ok {
		t.Errorf("FileInEntry over a closed store = %v, %v; want an error", ok, err)
	}
}

// A record that cannot be decoded is told apart from a store that cannot be
// read: the link classifier skips the first and stops on the second.
func TestBackupEntryLookupReportsAnUndecodableRecordAsADecodeError(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get()
	dir := filepath.Join(t.TempDir(), "db")
	st, err := storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := appendstore.Open(filepath.Join(dir, "items.db"), appendstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// A length-delimited field whose length runs past the end of the value.
	if err := raw.Put("Broken", []byte{0x0a, 0x7f, 0x01}, nil); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	lk := backupEntryLookup{st: st}

	if ok, err := lk.EntryExists("Broken"); ok || !errors.Is(err, proto.Error) {
		t.Errorf("EntryExists of an undecodable record = %v, %v; want a decode error", ok, err)
	}
	if ok, err := lk.FileInEntry("Broken", "a.mkv"); ok || !errors.Is(err, proto.Error) {
		t.Errorf("FileInEntry of an undecodable record = %v, %v; want a decode error", ok, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := lk.EntryExists("Broken"); err == nil || errors.Is(err, proto.Error) {
		t.Errorf("EntryExists over a closed store = %v; want an error that is not a decode error", err)
	}
}
