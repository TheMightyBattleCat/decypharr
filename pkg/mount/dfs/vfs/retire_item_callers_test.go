package vfs

import (
	"context"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// retireItem's own guards are tested in retire_item_test.go. These tests
// drive it from its callers against a real manager and store: a same-name
// re-grab replaces the grab a cache item was built for, and the next open
// of that name must get a fresh item for the new grab while the old one
// leaves service.

const (
	regrabEntry = "Show.S01E01"
	regrabFile  = "e01.mkv"
	regrabSize  = 4096
)

// newRegrabCache is newWritableTestCache backed by a real manager whose
// store holds regrabEntry under the grab oldHash.
func newRegrabCache(t *testing.T, oldHash string) (*Cache, *manager.Manager) {
	t.Helper()
	config.Reset()
	t.Cleanup(config.Reset)
	c := newWritableTestCache(t) // sets the config path
	m, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Storage().Close() })
	c.manager = m
	c.ctx, c.cancel = context.WithCancel(t.Context()) // newItem's downloaders
	t.Cleanup(c.cancel)
	storeGrab(t, m, oldHash)
	return c, m
}

func storeGrab(t *testing.T, m *manager.Manager, hash string) {
	t.Helper()
	e := &storage.Entry{
		InfoHash: hash, Name: regrabEntry, Protocol: config.ProtocolTorrent, IsComplete: true,
		Files: map[string]*storage.File{regrabFile: {Name: regrabFile, InfoHash: hash, Size: regrabSize}},
	}
	if err := m.Storage().AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
}

// regrab replaces the stored grab oldHash with newHash under the same name.
func regrab(t *testing.T, m *manager.Manager, oldHash, newHash string) {
	t.Helper()
	if err := m.Storage().Delete(oldHash); err != nil {
		t.Fatal(err)
	}
	storeGrab(t, m, newHash)
	if e, err := m.GetEntryByName(regrabEntry, regrabFile); err != nil || e.InfoHash != newHash {
		t.Fatalf("setup: name resolves to %v (err %v), want the re-grab %s", e, err, newHash)
	}
}

// writeOldBytes caches bytes for item and writes its sidecar.
func writeOldBytes(t *testing.T, item *CacheItem) {
	t.Helper()
	if _, _, err := item.WriteAtNoOverwrite(make([]byte, 1000), 0); err != nil {
		t.Fatal(err)
	}
	item.flushMetadata(true)
}

func cachedBytes(item *CacheItem) int64 {
	cached, _, _, _ := item.Coverage()
	return cached
}

// releaseHandle releases a mount handle as both FUSE backends do: the
// stream's Close, then the manager's ReleaseFile.
func releaseHandle(vm *Manager, info *manager.FileInfo, sf *StreamingFile) {
	_ = sf.Close()
	vm.ReleaseFile(info, sf)
}

func waitClaimed(item *CacheItem) bool {
	deadline := time.Now().Add(2 * time.Second)
	for !item.isClaimed() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	return item.isClaimed()
}

// A player reopening a name whose grab was replaced while its old handle is
// still open (the mount's GetFile) gets a fresh, empty item for the new
// grab. The old item leaves the map but stays open for the old handle, and
// closes on that handle's release, leaving the new item in service.
func TestGetFileAfterRegrabOpensAFreshItem(t *testing.T) {
	c, m := newRegrabCache(t, "old")
	vm := &Manager{manager: m, cache: c, files: xsync.NewMap[string, *fileEntry]()}
	info := manager.NewFileInfoForTest(regrabEntry, regrabFile, regrabSize)

	sf1, err := vm.GetFile(info)
	if err != nil {
		t.Fatalf("GetFile: %v", err)
	}
	old := sf1.item
	if old.entry == nil || old.entry.InfoHash != "old" {
		t.Fatalf("setup: first item built for %v, want grab old", old.entry)
	}
	writeOldBytes(t, old)

	regrab(t, m, "old", "new")
	sf2, err := vm.GetFile(info)
	if err != nil {
		t.Fatalf("GetFile after the re-grab: %v", err)
	}
	fresh := sf2.item
	if fresh == old {
		t.Fatal("reopen after a re-grab handed back the old grab's item")
	}
	if fresh.entry == nil || fresh.entry.InfoHash != "new" {
		t.Fatalf("fresh item built for %v, want grab new", fresh.entry)
	}
	if n := cachedBytes(fresh); n != 0 {
		t.Fatalf("fresh item starts with %d cached bytes of the old grab, want 0", n)
	}
	if !old.retired.Load() {
		t.Fatal("old item not retired")
	}
	if cur, ok := c.items.Load(old.key); !ok || cur != fresh {
		t.Fatal("the map does not hold the fresh item under the name")
	}
	if n := c.itemCount.Load(); n != 1 {
		t.Fatalf("itemCount = %d, want 1", n)
	}
	if old.isClaimed() {
		t.Fatal("old item closed while the old handle still holds it")
	}
	if n := cachedBytes(old); n != 1000 {
		t.Fatalf("old handle's item lost its bytes: %d cached, want 1000", n)
	}

	releaseHandle(vm, info, sf1)
	if !old.isClaimed() {
		t.Fatal("old item not closed on its handle's release")
	}
	if fresh.isClaimed() || fresh.opens.Load() != 1 {
		t.Fatalf("fresh item disturbed by the old handle's release: opens %d", fresh.opens.Load())
	}
	if cur, ok := c.items.Load(old.key); !ok || cur != fresh {
		t.Fatal("the old handle's release unmapped the fresh item")
	}
	releaseHandle(vm, info, sf2)
}

// GetItem (the pre-cache and PAR2 writers' way in) finds the old grab's
// item in the map with no handle on it: it retires it, closes it at once,
// and builds a fresh item for the new grab.
func TestGetItemAfterRegrabRetiresTheIdleItem(t *testing.T) {
	c, m := newRegrabCache(t, "old")
	old, err := c.GetItem(regrabEntry, regrabFile, regrabSize)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	writeOldBytes(t, old)

	regrab(t, m, "old", "new")
	// Unchanged within the recheck interval: the name is not re-resolved.
	if again, err := c.GetItem(regrabEntry, regrabFile, regrabSize); err != nil || again != old {
		t.Fatalf("GetItem within the recheck interval = %p, %v; want the same item", again, err)
	}
	old.identityAt.Store(0) // past the recheck interval
	fresh, err := c.GetItem(regrabEntry, regrabFile, regrabSize)
	if err != nil {
		t.Fatalf("GetItem after the re-grab: %v", err)
	}
	if fresh == old || fresh.entry == nil || fresh.entry.InfoHash != "new" {
		t.Fatalf("GetItem after the re-grab = item for %v (same=%v), want a fresh item for grab new", fresh.entry, fresh == old)
	}
	if n := cachedBytes(fresh); n != 0 {
		t.Fatalf("fresh item starts with %d cached bytes of the old grab, want 0", n)
	}
	if !old.retired.Load() || !waitClaimed(old) {
		t.Fatalf("idle old item: retired %v, closed %v; want both", old.retired.Load(), old.isClaimed())
	}
	if cur, ok := c.items.Load(old.key); !ok || cur != fresh {
		t.Fatal("the map does not hold the fresh item under the name")
	}
	if n := c.itemCount.Load(); n != 1 {
		t.Fatalf("itemCount = %d, want 1", n)
	}
	if fresh.isClaimed() {
		t.Fatal("fresh item claimed")
	}
}

// Retiring a stale item that a replacement has already displaced from the
// map leaves the replacement mapped and the count alone; the stale item,
// with no handle open, is still closed.
func TestRetireItemLeavesTheReplacementMapped(t *testing.T) {
	c := newWritableTestCache(t)
	stale := newIdentityTestItem(t, c, "old")
	replacement := &CacheItem{cache: c, key: stale.key, entry: &storage.Entry{InfoHash: "new"}, entryName: regrabEntry, filename: regrabFile}
	c.items.Store(stale.key, replacement)

	c.retireItem(stale)
	if cur, ok := c.items.Load(stale.key); !ok || cur != replacement {
		t.Fatal("retiring the stale item removed the replacement from the map")
	}
	if n := c.itemCount.Load(); n != 1 {
		t.Fatalf("itemCount = %d after retiring an unmapped item, want 1", n)
	}
	if !stale.retired.Load() || !waitClaimed(stale) {
		t.Fatalf("stale item: retired %v, closed %v; want both", stale.retired.Load(), stale.isClaimed())
	}
	if replacement.retired.Load() || replacement.isClaimed() {
		t.Fatal("replacement retired or claimed")
	}
}
