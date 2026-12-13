package cgofuse

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	internalconfig "github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	mountconfig "github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/vfs"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/winfsp/cgofuse/fuse"
)

// Names FUSE cannot list are left out at every level; the rest is listed.
func TestReaddirLeavesOutUnlistableNames(t *testing.T) {
	internalconfig.Reset()
	internalconfig.SetConfigPath(t.TempDir())
	t.Cleanup(internalconfig.Reset)
	m, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Storage().Close() })

	long := strings.Repeat("y", 300)
	add := func(hash, name string, files ...string) {
		t.Helper()
		e := &storage.Entry{InfoHash: hash, Name: name, OriginalFilename: name, Protocol: internalconfig.ProtocolNZB,
			ActiveProvider: "usenet", IsComplete: true, Size: 5, AddedOn: time.Now(), Files: map[string]*storage.File{}}
		for _, f := range files {
			e.Files[f] = &storage.File{Name: f, Size: 5, InfoHash: hash}
		}
		if err := m.AddOrUpdate(e, nil); err != nil {
			t.Fatal(err)
		}
	}
	add("cgolong", long, "a.mkv")
	add("cgoplain", "Plain.Entry", "plain.mkv", "Sample/inner-sample.mkv")

	cfg := mountconfig.DefaultFuseConfig()
	cfg.CacheDir = t.TempDir()
	cfg.MountPath = filepath.Join(t.TempDir(), "mnt")
	v, err := vfs.NewManager(context.Background(), m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = v.Close() })
	f := NewFS(v, cfg, zerolog.Nop())

	list := func(path string) []string {
		t.Helper()
		var names []string
		if rc := f.Readdir(path, func(name string, _ *fuse.Stat_t, _ int64) bool {
			names = append(names, name)
			return true
		}, 0, 0); rc != 0 {
			t.Fatalf("Readdir %s: %d", path, rc)
		}
		return names
	}

	all := list("/" + manager.EntryAllFolder)
	if slices.Contains(all, long) || !slices.Contains(all, "Plain.Entry") {
		t.Errorf("__all__ lists %.100q", all)
	}
	for _, path := range []string{"/Plain.Entry", "/" + manager.EntryAllFolder + "/Plain.Entry"} {
		got := list(path)
		slices.Sort(got)
		if want := []string{".", "..", "plain.mkv"}; !slices.Equal(got, want) {
			t.Errorf("%s lists %q, want %q", path, got, want)
		}
	}
}
