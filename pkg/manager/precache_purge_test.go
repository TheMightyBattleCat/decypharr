package manager

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// liveItemMount models the DFS cache's live items under a cache directory:
// an item stays live after its last use (opens 0) until evicted, and each
// flush writes its sidecar back, recreating the folder if it was removed.
type liveItemMount struct {
	stubMountManager
	base  string
	opens map[string]int // "entry/file" → open handles; present = live item
}

func (m *liveItemMount) EvictCachedFile(entryName, filename string) (int64, bool) {
	key := entryName + "/" + filename
	if m.opens[key] > 0 {
		return 0, false
	}
	delete(m.opens, key)
	data := filepath.Join(m.base, entryName, filename)
	_ = os.Remove(data)
	_ = os.Remove(data + ".json")
	return 0, true
}

func (m *liveItemMount) EntryCacheInUse(entryName string) bool {
	for key, n := range m.opens {
		if strings.HasPrefix(key, entryName+"/") && n > 0 {
			return true
		}
	}
	return false
}

func (m *liveItemMount) flush(t *testing.T) {
	t.Helper()
	for key := range m.opens {
		side := filepath.Join(m.base, key) + ".json"
		if err := os.MkdirAll(filepath.Dir(side), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(side, []byte(`{"rs":[[0,1]]}`), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func purgeTestPrecache(t *testing.T) (*Precache, *liveItemMount, string) {
	t.Helper()
	base := withDFSCacheDir(t)
	m, strg := newCacheDirTestManager(t)
	mount := &liveItemMount{base: base, opens: map[string]int{}}
	m.SetMountManager(mount)
	p := NewPrecache(m)
	for _, h := range []string{"idle", "open"} {
		e := addCacheDirEntry(t, strg, h, "Show."+h, "file.mkv")
		mkCacheDir(t, base, e.GetFolder())
		mount.opens[e.GetFolder()+"/file.mkv"] = 0
		p.storeReadiness(EpisodeReadiness{InfoHash: h, Filename: "file.mkv", EntryName: e.GetFolder(),
			CachedBytes: 1, CacheCoverage: 0.5})
	}
	mount.opens["Show.open/file.mkv"] = 1
	return p, mount, base
}

// "Delete incomplete" on a file whose DFS cache item is still live but idle:
// the item is evicted with the folder, so nothing writes the sidecar back
// and the space is freed. A file open in the cache is skipped by the preview
// and the execute alike.
func TestPurgeIncompleteEvictsIdleLiveItems(t *testing.T) {
	p, mount, base := purgeTestPrecache(t)

	preDel, preSkip, preFailed, _, err := p.PurgeIncomplete(false)
	if err != nil {
		t.Fatal(err)
	}
	exDel, exSkip, exFailed, _, err := p.PurgeIncomplete(true)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(preDel, []string{"Show.idle"}) || !slices.Equal(preSkip, []string{"Show.open"}) || len(preFailed) > 0 {
		t.Errorf("preview: deleted %v skipped %v failed %v; want [Show.idle] / [Show.open] / none", preDel, preSkip, preFailed)
	}
	if !slices.Equal(exDel, preDel) || !slices.Equal(exSkip, preSkip) || len(exFailed) > 0 {
		t.Errorf("execute: deleted %v skipped %v failed %v; the preview said %v / %v", exDel, exSkip, exFailed, preDel, preSkip)
	}

	if _, live := mount.opens["Show.idle/file.mkv"]; live {
		t.Error("the purged file's cache item is still live")
	}
	mount.flush(t)
	if _, err := os.Stat(filepath.Join(base, "Show.idle")); !os.IsNotExist(err) {
		t.Errorf("the purged folder came back after a flush (stat err %v)", err)
	}
	if _, err := os.Stat(filepath.Join(base, "Show.open", "file.mkv")); err != nil {
		t.Errorf("the open file's cache was removed: %v", err)
	}
}
