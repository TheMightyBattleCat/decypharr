package manager

import (
	"path/filepath"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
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
