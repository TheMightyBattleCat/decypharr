package vfs

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/buffer"
)

// A new item opens its data file in an entry directory the cleanup's disk
// scan has just read as empty: the scan must leave the directory, and the
// file in it, alone.
func TestScanDiskCandidatesKeepsDirOfItemBeingCreated(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "Some.Release")
	if err := os.MkdirAll(entryDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dataPath := filepath.Join(entryDir, "episode.mkv")

	c := newTestCache(cacheDir)
	c.onEmptyEntryDir = func(string) {
		if err := os.WriteFile(dataPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	scan := c.scanDiskCandidates()

	if _, err := os.Stat(dataPath); err != nil {
		t.Fatalf("the new item's data file was removed with its directory: %v", err)
	}
	if scan.emptyDirsRemoved != 0 || scan.errors != 0 {
		t.Fatalf("got %d empty dirs removed, %d errors; want 0 and 0 (a directory that filled up is a skip)",
			scan.emptyDirsRemoved, scan.errors)
	}
}

// An empty entry directory that a live item belongs to stays: the item
// writes its files there.
func TestScanDiskCandidatesKeepsEmptyDirOfLiveItem(t *testing.T) {
	cacheDir := t.TempDir()
	liveDir := filepath.Join(cacheDir, "Live.Release")
	staleDir := filepath.Join(cacheDir, "Stale.Release")
	for _, d := range []string{liveDir, staleDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	c := newTestCache(cacheDir)
	key := buildCacheKey("Live.Release", "episode.mkv")
	c.items.Store(key, &CacheItem{key: key, entryName: "Live.Release", filename: "episode.mkv"})

	scan := c.scanDiskCandidates()

	if _, err := os.Stat(liveDir); err != nil {
		t.Fatalf("a live item's entry directory was removed: %v", err)
	}
	if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
		t.Fatalf("an empty directory with no item was kept: stat err=%v", err)
	}
	if scan.emptyDirsRemoved != 1 || scan.errors != 0 {
		t.Fatalf("got %d empty dirs removed, %d errors; want 1 and 0", scan.emptyDirsRemoved, scan.errors)
	}
}

// The scan waits for an item being created under the same entry (between
// its MkdirAll and its open) and then finds the directory in use.
func TestScanDiskCandidatesWaitsForItemCreation(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "Some.Release")
	if err := os.MkdirAll(entryDir, 0o755); err != nil {
		t.Fatal(err)
	}
	c := newTestCache(cacheDir)
	mu := c.entryDirLock("Some.Release")
	mu.Lock()

	done := make(chan diskScanResult, 1)
	go func() { done <- c.scanDiskCandidates() }()
	select {
	case <-done:
		mu.Unlock()
		t.Fatal("the scan decided on the directory while an item was being created in it")
	case <-time.After(100 * time.Millisecond):
	}
	dataPath := filepath.Join(entryDir, "episode.mkv")
	if err := os.WriteFile(dataPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	mu.Unlock()
	scan := <-done

	if _, err := os.Stat(dataPath); err != nil {
		t.Fatalf("the new item's data file was removed: %v", err)
	}
	if scan.emptyDirsRemoved != 0 || scan.errors != 0 {
		t.Fatalf("got %d empty dirs removed, %d errors; want 0 and 0", scan.emptyDirsRemoved, scan.errors)
	}
}

// createItemFile makes the entry directory and opens the data file in it.
func TestCreateItemFileMakesEntryDir(t *testing.T) {
	c := newWritableTestCache(t)
	itemDir := filepath.Join(c.config.CacheDir, "Some.Release")
	cachePath := filepath.Join(itemDir, "episode.mkv")

	buf, err := c.createItemFile("Some.Release", itemDir, buffer.Config{
		MemorySize: 1 << 20,
		DiskPath:   cachePath,
		TotalSize:  4096,
	})
	if err != nil {
		t.Fatalf("createItemFile: %v", err)
	}
	defer func() { _ = buf.Close() }()
	if st, err := os.Stat(cachePath); err != nil || st.Size() != 4096 {
		t.Fatalf("data file: %v, %v; want a 4096-byte file", st, err)
	}
}
