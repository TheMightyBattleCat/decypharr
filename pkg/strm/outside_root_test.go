package strm

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// nestStrmRoot puts the export tree one level down, so that what escapes it
// still lands in the test's own temp folder.
func nestStrmRoot(t *testing.T) (root, outer string) {
	t.Helper()
	outer = t.TempDir()
	root = filepath.Join(outer, "strm")
	config.Get().Strm.Path = root
	return root, outer
}

func assertContent(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Errorf("%s outside strm.path = %q, %v; want %q untouched", filepath.Base(path), got, err, want)
	}
}

func TestSyncWritesNothingOutsideStrmPath(t *testing.T) {
	m := newTestReconciler(t)
	root, outer := nestStrmRoot(t)
	enabled := true
	config.Get().Strm.DownloadSidecars = &enabled
	m.openStream = func(context.Context, *storage.Entry, string) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(strings.Repeat("p", 100))), nil
	}
	victim := filepath.Join(outer, "victim.srt")
	mustWrite(t, victim, "keep")

	entry := addStrmTestEntry(t, m, "0123456789abcdef0123", "Release",
		"Movie.mkv", "..Other.mkv", "../../escape.mkv", "../../victim.srt")
	rep := &Report{}
	targets := m.syncEntry(t.Context(), entry, rep)

	if len(rep.Errors) != 0 {
		t.Fatalf("errors: %v", rep.Errors)
	}
	if len(targets) != 2 {
		t.Errorf("targets = %v, want only the two names inside the tree", targets)
	}
	for _, name := range []string{"Movie.strm", "..Other.strm"} {
		if _, err := os.Stat(filepath.Join(root, entry.GetFolder(), name)); err != nil {
			t.Errorf("%s not written: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(outer, "escape.strm")); !os.IsNotExist(err) {
		t.Errorf("a .strm was written outside strm.path: %v", err)
	}
	assertContent(t, victim, "keep")
}

func TestRemoveEntryLeavesFilesOutsideStrmPath(t *testing.T) {
	m := newTestReconciler(t)
	_, outer := nestStrmRoot(t)
	victim := filepath.Join(outer, "victim.srt")
	mustWrite(t, victim, "keep")

	entry := addStrmTestEntry(t, m, "0123456789abcdef0123", "Release", "../../victim.srt")
	m.removeEntry(config.Get(), entry)

	assertContent(t, victim, "keep")
}
