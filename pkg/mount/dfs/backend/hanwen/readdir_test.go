//go:build linux || (darwin && amd64)

package hanwen

import (
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/rs/zerolog"
	internalconfig "github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/manager"
	mountconfig "github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/vfs"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// These tests list directories through go-fuse's request bridge, the way the
// kernel does: OPENDIR, then READDIRPLUS pages of 4 KiB.

// readdirLibrary returns n ordinary entries, mixed in name and protocol.
func readdirLibrary(n int, now time.Time) []*storage.Entry {
	var out []*storage.Entry
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("Movie Title (%d) [1080p] %d", 1950+i%70, i)
		if i%3 == 0 {
			name = fmt.Sprintf("Long.%s.%d", strings.Repeat("x", 200), i)
		}
		hash := fmt.Sprintf("readdir%05d", i)
		out = append(out, readdirEntry(hash, name, "video.mkv", now))
	}
	return out
}

func readdirEntry(hash, name, file string, now time.Time) *storage.Entry {
	return &storage.Entry{InfoHash: hash, Name: name, OriginalFilename: name, Protocol: internalconfig.ProtocolNZB,
		ActiveProvider: "usenet", IsComplete: true, Size: 5, AddedOn: now,
		Files: map[string]*storage.File{file: {Name: file, Size: 5, InfoHash: hash}}}
}

type readdirEnv struct {
	m    *manager.Manager
	v    *vfs.Manager
	root *Dir
	raw  fuse.RawFileSystem
}

func newReaddirEnv(t *testing.T, entries []*storage.Entry) *readdirEnv {
	t.Helper()
	internalconfig.Reset()
	internalconfig.SetConfigPath(t.TempDir())
	t.Cleanup(internalconfig.Reset)
	m, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Storage().Close() })
	for _, e := range entries {
		if err := m.AddOrUpdate(e, nil); err != nil {
			t.Fatalf("add %q: %v", e.Name, err)
		}
	}
	fcfg := mountconfig.DefaultFuseConfig()
	fcfg.CacheDir = t.TempDir()
	fcfg.MountPath = filepath.Join(t.TempDir(), "mnt")
	v, err := vfs.NewManager(context.Background(), m, fcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = v.Close() })
	root := NewDir(v, "", LevelRoot, uint64(time.Now().Unix()), fcfg, zerolog.Nop(), logger.NewRateLimitedLogger())
	et, at := EntryTimeout, AttrTimeout
	raw := fs.NewNodeFS(root, &fs.Options{EntryTimeout: &et, AttrTimeout: &at})
	return &readdirEnv{m: m, v: v, root: root, raw: raw}
}

func (e *readdirEnv) lookup(t *testing.T, parent uint64, name string) uint64 {
	t.Helper()
	var out fuse.EntryOut
	if st := e.raw.Lookup(nil, &fuse.InHeader{NodeId: parent}, name, &out); st != fuse.OK {
		t.Fatalf("LOOKUP %q under %d: %v", name, parent, st)
	}
	return out.NodeId
}

func (e *readdirEnv) opendir(t *testing.T, node uint64) uint64 {
	t.Helper()
	var oo fuse.OpenOut
	if st := e.raw.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: node}}, &oo); st != fuse.OK {
		t.Fatalf("OPENDIR %d: %v", node, st)
	}
	return oo.Fh
}

type rawDirent struct {
	name string
	off  uint64
	ino  uint64
}

// parseDirents decodes the dirents a READDIR(PLUS) reply put in buf.
func parseDirents(buf []byte, plus bool) []rawDirent {
	const direntSize = 24
	prefix := 0
	if plus {
		prefix = int(unsafe.Sizeof(fuse.EntryOut{}))
	}
	var out []rawDirent
	pos := 0
	for pos+prefix+direntSize <= len(buf) {
		d := buf[pos+prefix:]
		ino := binary.LittleEndian.Uint64(d[0:])
		off := binary.LittleEndian.Uint64(d[8:])
		nl := int(binary.LittleEndian.Uint32(d[16:]))
		if ino == 0 && off == 0 && nl == 0 {
			break
		}
		if direntSize+nl > len(d) {
			break
		}
		out = append(out, rawDirent{name: string(d[direntSize : direntSize+nl]), off: off, ino: ino})
		pos += prefix + ((direntSize + nl + 7) &^ 7)
	}
	return out
}

// readAll pages through a directory: each READDIR starts at the offset of
// the last dirent the previous page returned, as the kernel's getdents does.
func (e *readdirEnv) readAll(t *testing.T, node, fh uint64, page int, plus bool) ([]rawDirent, int) {
	t.Helper()
	var all []rawDirent
	off := uint64(0)
	pages := 0
	for pages < 100000 {
		buf := make([]byte, page)
		l := fuse.NewDirEntryList(buf, off)
		in := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: node}, Fh: fh, Offset: off, Size: uint32(page)}
		var st fuse.Status
		if plus {
			st = e.raw.ReadDirPlus(nil, in, l)
		} else {
			st = e.raw.ReadDir(nil, in, l)
		}
		if st != fuse.OK {
			t.Fatalf("READDIR page %d at offset %d: %v", pages, off, st)
		}
		got := parseDirents(buf, plus)
		pages++
		if len(got) == 0 {
			break
		}
		all = append(all, got...)
		off = got[len(got)-1].off
	}
	return all, pages
}

// names lists the directory node, leaving out "." and "..", which the bridge
// itself adds once.
func (e *readdirEnv) names(t *testing.T, node uint64) []string {
	t.Helper()
	fh := e.opendir(t, node)
	got, _ := e.readAll(t, node, fh, 4096, true)
	var names []string
	dots := map[string]bool{}
	for _, d := range got {
		if (d.name == "." || d.name == "..") && !dots[d.name] {
			dots[d.name] = true
			continue
		}
		names = append(names, d.name)
	}
	return names
}

func refusedByKernel(name string) bool {
	return name == "" || name == "." || name == ".." || len(name) > 255 || strings.Contains(name, "/")
}

// The legacy-cache migrator's status record sits in the entries store. It is
// not an entry: __all__ lists every entry and no nameless one, whatever order
// the store hands them out in.
func TestReaddirAllListsEveryEntryWithMigrationRecord(t *testing.T) {
	now := time.Now()
	e := newReaddirEnv(t, readdirLibrary(400, now))
	if err := e.m.Storage().SaveMigrationStatus(&storage.SystemMigrationStatus{Completed: 3, Total: 3, StartedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	e.m.InvalidateEntryCache()
	node := e.lookup(t, 1, manager.EntryAllFolder)
	for round := 0; round < 4; round++ {
		names := e.names(t, node)
		for _, name := range names {
			if refusedByKernel(name) {
				t.Fatalf("round %d: listing holds the name %q", round, name)
			}
		}
		if len(names) != 400 {
			t.Fatalf("round %d: %d names listed, want 400", round, len(names))
		}
		e.m.InvalidateEntryCache()
	}
}

// A name the kernel refuses is left out of the listing, at the group level
// and inside an entry folder, and the rest is listed.
func TestReaddirLeavesOutNamesTheKernelRefuses(t *testing.T) {
	now := time.Now()
	long := strings.Repeat("y", 300)
	nested := readdirEntry("readdirnest", "Nested.File.Name", "Sample/inner-sample.mkv", now)
	nested.Files["main.mkv"] = &storage.File{Name: "main.mkv", Size: 5, InfoHash: nested.InfoHash}
	e := newReaddirEnv(t, []*storage.Entry{
		readdirEntry("readdirslash", "AC/DC.Live.2011.1080p", "a.mkv", now),
		readdirEntry("readdirdotdot", "..", "b.mkv", now),
		readdirEntry("readdirdot", ".", "c.mkv", now),
		readdirEntry("readdirlong", long, "d.mkv", now),
		readdirEntry("readdirplain", "Plain.Entry", "plain.mkv", now),
		nested,
	})

	all := e.lookup(t, 1, manager.EntryAllFolder)
	names := e.names(t, all)
	listed := map[string]bool{}
	for _, name := range names {
		if refusedByKernel(name) {
			t.Errorf("__all__ lists the name %.60q (%d bytes)", name, len(name))
		}
		listed[name] = true
	}
	if !listed["Plain.Entry"] || !listed["Nested.File.Name"] {
		t.Errorf("__all__ lost an ordinary entry: %.200q", names)
	}

	files := e.names(t, e.lookup(t, all, "Nested.File.Name"))
	if len(files) != 1 || files[0] != "main.mkv" {
		t.Errorf("entry folder lists %q, want only main.mkv", files)
	}
}
