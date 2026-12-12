package manager

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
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

// An item record whose stored bytes fail their checksum costs only its own
// links: the link walk over the real lookup skips and names it, and keeps
// the other links. A closed store still fails the walk.
func TestBackupManifestSkipsALinkWhoseItemRecordFailsItsChecksum(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get()
	dir := filepath.Join(t.TempDir(), "db")
	st, err := storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	marker := "BROKEN-FILE-NAME-MARKER.mkv"
	for _, it := range []*storage.EntryItem{
		{Name: "Good", Size: 1, Files: map[string]*storage.File{"a.mkv": {Name: "a.mkv", Size: 1}}},
		{Name: "Broken", Size: 1, Files: map[string]*storage.File{marker: {Name: marker, Size: 1}}},
	} {
		if err := st.UpdateItem(it); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = st.Close() })

	// Flip one byte inside the Broken record's value on disk, after the
	// store has opened and checked its log. A write leaves the record out of
	// the value cache, so the next read goes to the disk.
	path := filepath.Join(dir, "items.db")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	at := bytes.LastIndex(data, []byte(marker))
	if at < 0 {
		t.Fatal("the Broken record's value is not in items.db")
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{data[at] ^ 0x20}, int64(at)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	lk := backupEntryLookup{st: st}
	if _, err := lk.EntryExists("Broken"); !errors.Is(err, appendstore.ErrCorruptedData) {
		t.Fatalf("EntryExists of the flipped record = %v; want a checksum error", err)
	}

	mount := "/mnt/decy"
	root := filepath.Join(t.TempDir(), "tv")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	links := map[string]string{
		"good.mkv":   mount + "/__all__/Good/a.mkv",
		"broken.mkv": mount + "/__all__/Broken/" + marker,
	}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	walk := func() (*backup.Manifest, error) {
		return backup.BuildManifest(context.Background(), backup.ManifestInput{
			FS: backup.OSLinkFS{}, Lookup: lk, MountRoot: mount,
			Roots: backup.DiscoverRoots(context.Background(), nil, []string{root}),
		}, nil)
	}
	m, err := walk()
	if err != nil {
		t.Fatalf("link walk over one checksum-failed record = %v; want it to carry on", err)
	}
	if len(m.Rows) != 1 || m.Rows[0].Entry != "Good" || m.Rows[0].State != backup.LinkLive {
		t.Errorf("rows = %+v; want only the Good link, live", m.Rows)
	}
	if len(m.Undecodable) != 1 || m.Undecodable[0].Entry != "Broken" ||
		m.Undecodable[0].Path != filepath.Join(root, "broken.mkv") {
		t.Errorf("skipped = %+v; want the Broken link", m.Undecodable)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := walk(); !errors.Is(err, backup.ErrDatabaseUnreadable) {
		t.Errorf("link walk over a closed store = %v; want ErrDatabaseUnreadable", err)
	}
}
