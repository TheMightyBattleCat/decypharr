package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/buffer"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/vfs/ranges"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"golang.org/x/sync/singleflight"
)

const (
	metaFlushInterval = 2 * time.Second

	// How long to keep unused cache items around before removing(no delete on disk, just remove from map and close file. Cleanup loop will remove from disk eventually.
	itemIdleTimeout = 1 * time.Minute

	// cacheEvictThreshold is the percentage of max cache size at which eviction starts.
	cacheEvictThreshold = 0.90

	// speedSampleInterval is how often the background goroutine updates downloadSpeed.
	speedSampleInterval = 1 * time.Second
)

// Cache manages sparse cache files for streaming
type Cache struct {
	config *config.FuseConfig
	logger zerolog.Logger

	items     *xsync.Map[string, *CacheItem]
	totalSize atomic.Int64
	itemCount atomic.Int64
	diskItems atomic.Int64

	// pool is the process-wide DFS buffer pool: it owns the shared RAM budget
	// and the disk limit (CacheDiskSize) that bounds total on-disk cache even
	// for a single huge open stream, by punching holes behind the read head.
	pool *buffer.Pool

	manager *manager.Manager

	// identity resolves the grab currently served under (entryName,
	// filename) - see currentIdentity. nil means ask manager; tests set it
	// because they cannot build a *manager.Manager.
	identity func(entryName, filename string) (infoHash string, size int64, ok bool)

	// padRanges returns the [start, end) byte ranges of entry's filename
	// within [off, end) that the overlay records as dead or padded - see
	// lookupPadRanges. nil means ask manager; tests set it.
	padRanges func(entry *storage.Entry, filename string, off, end int64) [][2]int64

	ctx    context.Context
	cancel context.CancelFunc

	createGroup singleflight.Group
	threshold   int64
	cleanupMu   sync.Mutex

	// entryDirLocks serialise creating an item's files in an entry
	// directory (newItem) with removing that directory as empty
	// (scanDiskCandidates), striped by entry name - see entryDirLock.
	entryDirLocks [64]sync.Mutex

	// onEmptyEntryDir, if set, runs when the disk scan has read an entry
	// directory as empty and before it takes the entry's lock. Tests only.
	onEmptyEntryDir func(entryName string)

	// Stats counters
	cacheHits       atomic.Int64
	cacheMisses     atomic.Int64
	activeDownloads atomic.Int32
	totalDownloaded atomic.Int64
	downloadSpeed   atomic.Int64 // bytes per second, updated periodically
	lastSpeedBytes  atomic.Int64 // bytes at last speed sample
	lastSpeedTime   atomic.Int64 // unix nano at last speed sample
	circuitBreakers atomic.Int32 // count of items with open circuit breakers
}

type candidateEntry struct {
	key        string
	path       string // entry directory (for cleanup of empty dirs)
	dataPath   string // path to data file
	metaPath   string // path to metadata .json file
	atime      time.Time
	mtime      time.Time
	cachedSize int64 // Actual bytes on disk (from ranges)
	opens      int32
	inMap      bool // Whether this item is loaded in the cache map
}

type diskScanResult struct {
	candidates            []candidateEntry
	totalSize             int64
	emptyDirsRemoved      int
	orphanMetadataRemoved int
	errors                int
}

type cleanupRunSummary struct {
	scan              diskScanResult
	scanPasses        int
	closedIdleItems   int
	forcedClosedItems int
	removedDiskItems  int
	sizeBefore        int64
	sizeAfter         int64
	freedBytes        int64
	evictionSkipped   bool
	status            string
	result            string
}

type purgeRunSummary struct {
	scan             diskScanResult
	forcedClosed     int
	removedDiskItems int
	skippedBusyItems int
	sizeBefore       int64
	sizeAfter        int64
	freedBytes       int64
	status           string
	result           string
}

// NewCache creates a new sparse file cache
func NewCache(ctx context.Context, mgr *manager.Manager, config *config.FuseConfig) (*Cache, error) {
	if err := os.MkdirAll(config.CacheDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create cache dir: %w", err)
	}

	ctx, cancel := context.WithCancel(ctx)

	maxSize := config.CacheDiskSize
	threshold := int64(0)
	if maxSize > 0 {
		threshold = int64(float64(maxSize) * cacheEvictThreshold)
		if threshold <= 0 {
			threshold = maxSize
		}
	}
	// The DFS streaming-buffer pool: its own RAM budget plus a disk limit equal
	// to the cache size, so a single huge open stream stays bounded by punching
	// holes behind the read head once over the limit. Keep a back-window of
	// recent history behind the head (capped to a quarter of the disk limit so
	// the backstop can still reclaim when the limit is small).
	backWindow := int64(256 << 20)
	if maxSize > 0 && backWindow > maxSize/4 {
		backWindow = maxSize / 4
	}
	pool := buffer.NewPool(buffer.PoolConfig{
		Name:         "dfs",
		MemoryBudget: config.BufferMemory,
		DiskLimit:    maxSize,
		BackWindow:   backWindow,
	})

	c := &Cache{
		config:    config,
		logger:    logger.New("dfs"),
		items:     xsync.NewMap[string, *CacheItem](),
		manager:   mgr,
		ctx:       ctx,
		cancel:    cancel,
		threshold: threshold,
		pool:      pool,
	}
	go c.evictLoop()
	go c.speedSampleLoop()
	return c, nil
}

// GetItem returns or creates a cache item for the given file
func (c *Cache) GetItem(entryName, filename string, fileSize int64) (*CacheItem, error) {
	key := buildCacheKey(entryName, filename)

	// Fast path: already exists and isn't being torn down by the janitor.
	if item, ok := c.items.Load(key); ok && !item.isClaimed() {
		if c.itemCurrent(item, false) {
			item.touch()
			return item, nil
		}
		c.retireItem(item)
	}

	// Slow path: create with singleflight to avoid global lock
	val, err, _ := c.createGroup.Do(key, func() (any, error) {
		// A claimed item is about to be deleted from the map by the janitor
		// (claim and delete are adjacent under cleanupMu); wait the removal
		// out so we create a fresh item instead of handing back a dying one.
		for {
			item, ok := c.items.Load(key)
			if !ok {
				break
			}
			if !item.isClaimed() {
				item.touch()
				return item, nil
			}
			runtime.Gosched()
		}
		item, err := c.newItem(key, entryName, filename, fileSize)
		if err != nil {
			return nil, err
		}
		c.items.Store(key, item)
		c.itemCount.Add(1)
		return item, nil
	})
	if err != nil {
		return nil, err
	}
	item := val.(*CacheItem)
	item.touch()
	return item, nil
}

// itemIdentityRecheck bounds how often itemCurrent re-resolves an item's
// name: the pre-cache persist walk looks an item up once per segment.
const itemIdentityRecheck = 5 * time.Second

// itemCurrent reports whether item still serves the grab its entry name
// resolves to. A re-grab usually keeps the release name, and while a
// player still held the old grab's handle, reopening the name handed back
// the old item - which streamed the deleted grab. True when the name
// can't be resolved (nothing to compare against) or, unless force, was
// checked within itemIdentityRecheck.
func (c *Cache) itemCurrent(item *CacheItem, force bool) bool {
	if item.entry == nil || item.entryName == "" {
		return true
	}
	now := time.Now().UnixNano()
	if !force && now-item.identityAt.Load() < int64(itemIdentityRecheck) {
		return true
	}
	item.identityAt.Store(now)
	hash, _, ok := c.currentIdentity(item.entryName, item.filename)
	return !ok || hash == "" || hash == item.entry.InfoHash
}

// retireItem takes a cache item whose name now resolves to a different grab
// out of service: it leaves the map, so the next GetItem builds a fresh one
// (which starts empty - see loadSidecar), and stops writing the sidecar
// they share. Handles already open keep reading it; the last Release closes
// it, or it is closed now if none is open.
func (c *Cache) retireItem(item *CacheItem) {
	if item.retired.Swap(true) {
		return
	}
	var removed bool
	c.items.Compute(item.key, func(old *CacheItem, loaded bool) (*CacheItem, xsync.ComputeOp) {
		if loaded && old == item {
			removed = true
			return nil, xsync.DeleteOp
		}
		return old, xsync.CancelOp
	})
	if removed {
		c.itemCount.Add(-1)
	}
	c.logger.Info().Str("key", item.key).Str("info_hash", item.entry.InfoHash).
		Msg("Cache item belongs to a replaced grab; retiring it")
	if item.claimForClose() {
		go func() { _ = item.Close() }()
	}
}

// EvictFile removes filename's cached bytes under entryName - data file and
// sidecar - and closes its item if one is loaded. It refuses (ok=false)
// while a handle has the file open, or while the item is being created or
// torn down. freed is the byte count the sidecar listed as cached.
func (c *Cache) EvictFile(entryName, filename string) (freed int64, ok bool) {
	key := buildCacheKey(entryName, filename)
	if item, loaded := c.items.Load(key); loaded {
		if !item.claimForClose() {
			return 0, false // open, or already being closed
		}
		c.items.Delete(key)
		c.itemCount.Add(-1)
		item.retired.Store(true) // no final sidecar write after the removal below
		_ = item.Close()
	}
	dataPath := filepath.Join(c.config.CacheDir, entryName, filename)
	var info ItemInfo
	if err := decodeJSONFile(dataPath+".json", &info); err == nil {
		freed = info.Rs.Size()
	}
	if err := os.Remove(dataPath); err != nil && !os.IsNotExist(err) {
		return 0, false
	}
	if err := os.Remove(dataPath + ".json"); err != nil && !os.IsNotExist(err) {
		return freed, false
	}
	return freed, true
}

// EntryInUse reports whether any file under entryName has a cache item with
// an open handle. Removing an entry's cache directory under one would pull
// the data file out from under a live reader.
func (c *Cache) EntryInUse(entryName string) bool {
	prefix := entryName + "/"
	inUse := false
	c.items.Range(func(key string, item *CacheItem) bool {
		if strings.HasPrefix(key, prefix) && item.opens.Load() > 0 {
			inUse = true
			return false
		}
		return true
	})
	return inUse
}

// PeekItem returns the already-open cache item for (entryName, filename), if
// one exists right now, WITHOUT creating one - unlike GetItem, this never
// allocates a new backing cache file or registers a new map entry. ok=false
// means there is no live cache item for this key (never opened this
// process, evicted, or claimed for teardown) - the caller has no cache
// source to read from and must fall back to fetching the bytes itself.
// Intended for a read-only consumer (the PAR2 repair pass) that wants to
// reuse whatever is already cached without ever triggering a download of
// its own.
func (c *Cache) PeekItem(entryName, filename string) (*CacheItem, bool) {
	key := buildCacheKey(entryName, filename)
	item, ok := c.items.Load(key)
	if !ok || item.isClaimed() {
		return nil, false
	}
	if !c.itemCurrent(item, false) {
		c.retireItem(item) // its ranges are the old grab's
		return nil, false
	}
	return item, true
}

// DiskCoverage reads filename's cache coverage for entryName directly from
// its on-disk metadata sidecar (the same file newItem seeds a fresh
// CacheItem from) - the counterpart to CacheItem.Coverage() for a file with
// no live in-memory item (never opened this process, or evicted). This is
// what lets a cache-coverage query find bytes a prior run already cached,
// before anything reopens the file this run. ok=false if no metadata file
// exists, its declared size is 0, or it was left by a different grab of the
// same name (see sidecarBelongsTo).
func (c *Cache) DiskCoverage(entryName, filename string) (cached, total int64, modTime time.Time, ok bool) {
	info, ok := c.diskSidecar(entryName, filename)
	if !ok {
		return 0, 0, time.Time{}, false
	}
	return info.Rs.Size(), info.Size, info.ModTime, true
}

// DiskHasRange reports whether filename's on-disk metadata sidecar under
// entryName records [off, off+length) as cached - DiskCoverage's per-range
// counterpart, for a file not open in this process. False when there is no
// sidecar.
func (c *Cache) DiskHasRange(entryName, filename string, off, length int64) bool {
	info, ok := c.diskSidecar(entryName, filename)
	if !ok {
		return false
	}
	return info.Rs.Present(ranges.Range{Pos: off, Size: length})
}

func (c *Cache) scanDiskCandidates() diskScanResult {
	var result diskScanResult
	topEntries, err := os.ReadDir(c.config.CacheDir)
	if err != nil {
		c.logger.Warn().Err(err).Msg("failed to read cache directory")
		result.errors++
		return result
	}

	for _, topEntry := range topEntries {
		if !topEntry.IsDir() {
			continue
		}

		entryName := topEntry.Name()
		entryDir := filepath.Join(c.config.CacheDir, entryName)

		subEntries, err := os.ReadDir(entryDir)
		if err != nil {
			c.logger.Warn().Err(err).Str("path", entryDir).Msg("failed to read cache entry directory")
			result.errors++
			continue
		}

		// Remove empty directories
		if len(subEntries) == 0 {
			removed, err := c.removeEmptyEntryDir(entryName, entryDir)
			if err != nil {
				c.logger.Warn().Err(err).Str("path", entryDir).Msg("failed to remove empty cache directory")
				result.errors++
			} else if removed {
				result.emptyDirsRemoved++
			}
			continue
		}

		// Find data/meta pairs by .json suffix
		for _, sub := range subEntries {
			if sub.IsDir() || !strings.HasSuffix(sub.Name(), ".json") {
				continue
			}

			// Derive the data filename from the meta filename
			filename := strings.TrimSuffix(sub.Name(), ".json")
			metaPath := filepath.Join(entryDir, sub.Name())
			dataPath := filepath.Join(entryDir, filename)
			key := buildCacheKey(entryName, filename)

			var opens int32
			var inMap bool
			if item, ok := c.items.Load(key); ok {
				opens = item.opens.Load()
				inMap = true
			}

			// Read and parse metadata
			var info ItemInfo
			if err := decodeJSONFile(metaPath, &info); err != nil {
				c.logger.Warn().Err(err).Str("path", metaPath).Msg("failed to read or parse cache metadata")
				result.errors++
				continue
			}

			// Verify data file exists
			dataStat, err := os.Stat(dataPath)
			if err != nil {
				// A missing data file with no live item and no open handles is a
				// pure orphan sidecar - reap it regardless of how many bytes its
				// metadata claims. A zero-coverage sidecar (an item seeded by
				// newItem that flushed metadata before any bytes landed, then
				// lost or never got its backing file) is just as dead as one
				// that claims cached ranges; the old `Rs.Size() > 0` gate left
				// it on disk to re-log "cache data file missing" and bump the
				// error count on every cleanup pass, pinning the summary to
				// "N warning(s)". The loud warning is reserved for a live/open
				// item that lost its file, or a stat error that isn't "not found".
				if os.IsNotExist(err) && !inMap && opens == 0 {
					if rmErr := os.Remove(metaPath); rmErr != nil && !os.IsNotExist(rmErr) {
						c.logger.Warn().
							Err(rmErr).
							Str("path", metaPath).
							Msg("failed to remove orphan cache metadata")
						result.errors++
					} else {
						c.logger.Warn().
							Err(err).
							Str("path", dataPath).
							Str("metadata", metaPath).
							Msg("removed orphan cache metadata for missing data file")
						result.orphanMetadataRemoved++
					}
				} else {
					c.logger.Warn().Err(err).Str("path", dataPath).Msg("cache data file missing")
					result.errors++
				}
				continue
			}

			cachedSize := info.Rs.Size()

			// Set default times if missing
			atime := info.ATime
			mtime := info.ModTime
			if atime.IsZero() {
				atime = mtime
			}
			if mtime.IsZero() {
				mtime = dataStat.ModTime()
				if atime.IsZero() {
					atime = mtime
				}
			}
			result.candidates = append(result.candidates, candidateEntry{
				key:        key,
				path:       entryDir,
				dataPath:   dataPath,
				metaPath:   metaPath,
				atime:      atime,
				mtime:      mtime,
				cachedSize: cachedSize,
				opens:      opens,
				inMap:      inMap,
			})
			result.totalSize += cachedSize
		}
	}

	return result
}

func (c *Cache) evictCandidates(now time.Time, candidates []candidateEntry, totalSize int64, thresholdOverride int64) (int64, int, int, map[string]struct{}) {
	threshold := c.threshold
	if thresholdOverride > 0 {
		threshold = thresholdOverride
	}

	removed := make(map[string]struct{})
	removalErrors := 0
	// removeCandidate reports whether the candidate was actually removed —
	// a failed os.Remove must NOT be counted as freed space (matching
	// purgeCandidates), or totalSize/diskItems undercount and eviction stops
	// early while the bytes are still on disk.
	removeCandidate := func(candidate candidateEntry) bool {
		if _, skip := removed[candidate.key]; skip {
			return false
		}
		// Never remove items that are in the map or have open handles
		if candidate.inMap || candidate.opens > 0 {
			return false
		}
		hadError := false
		// Remove only the specific data + meta files, not the entire entry directory
		if candidate.dataPath != "" {
			if err := os.Remove(candidate.dataPath); err != nil && !os.IsNotExist(err) {
				c.logger.Warn().Err(err).Str("path", candidate.dataPath).Msg("failed to remove cache data file")
				removalErrors++
				hadError = true
			}
		}
		if candidate.metaPath != "" {
			if err := os.Remove(candidate.metaPath); err != nil && !os.IsNotExist(err) {
				c.logger.Warn().Err(err).Str("path", candidate.metaPath).Msg("failed to remove cache meta file")
				removalErrors++
				hadError = true
			}
		}
		if hadError {
			return false
		}
		removed[candidate.key] = struct{}{}
		return true
	}

	// Phase 1: Remove expired entries (only if not in map)
	if c.config.CacheExpiry > 0 {
		for _, candidate := range candidates {
			if !candidate.inMap && candidate.opens == 0 && now.Sub(candidate.atime) > c.config.CacheExpiry {
				if removeCandidate(candidate) {
					totalSize -= candidate.cachedSize
				}
			}
		}
	}

	// Phase 2: If still over threshold, remove oldest entries (only if not in map)
	if threshold > 0 && totalSize > threshold {
		// Sort by access time, then modification time (oldest first)
		sort.Slice(candidates, func(i, j int) bool {
			if candidates[i].atime.Equal(candidates[j].atime) {
				return candidates[i].mtime.Before(candidates[j].mtime)
			}
			return candidates[i].atime.Before(candidates[j].atime)
		})

		for _, candidate := range candidates {
			if totalSize <= threshold {
				break
			}
			if removeCandidate(candidate) {
				totalSize -= candidate.cachedSize
			}
		}
	}

	return totalSize, len(removed), removalErrors, removed
}

func (c *Cache) purgeCandidates(candidates []candidateEntry, totalSize int64) (int64, int, int, int, map[string]struct{}) {
	removed := make(map[string]struct{})
	removalErrors := 0
	skippedBusy := 0

	for _, candidate := range candidates {
		if candidate.inMap || candidate.opens > 0 {
			skippedBusy++
			continue
		}
		if _, skip := removed[candidate.key]; skip {
			continue
		}

		hadError := false
		if candidate.dataPath != "" {
			if err := os.Remove(candidate.dataPath); err != nil && !os.IsNotExist(err) {
				c.logger.Warn().Err(err).Str("path", candidate.dataPath).Msg("failed to purge cache data file")
				removalErrors++
				hadError = true
			}
		}
		if candidate.metaPath != "" {
			if err := os.Remove(candidate.metaPath); err != nil && !os.IsNotExist(err) {
				c.logger.Warn().Err(err).Str("path", candidate.metaPath).Msg("failed to purge cache meta file")
				removalErrors++
				hadError = true
			}
		}

		if hadError {
			continue
		}
		removed[candidate.key] = struct{}{}
		totalSize -= candidate.cachedSize
	}

	if totalSize < 0 {
		totalSize = 0
	}
	return totalSize, len(removed), removalErrors, skippedBusy, removed
}

func (c *Cache) storeDiskStats(candidates []candidateEntry, removed map[string]struct{}) {
	count := int64(0)

	for _, candidate := range candidates {
		if _, skip := removed[candidate.key]; skip {
			continue
		}

		count++
	}

	c.diskItems.Store(count)
}

// entryDirLock returns the lock that guards entryName's cache directory.
func (c *Cache) entryDirLock(entryName string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(entryName))
	return &c.entryDirLocks[h.Sum32()%uint32(len(c.entryDirLocks))]
}

// removeEmptyEntryDir removes entryName's cache directory, which the disk
// scan read as empty. A new item creates its file there between its
// MkdirAll and its open (newItem), so the decision is taken again under the
// entry's lock: the directory stays while any live item belongs to the
// entry, or once it holds a file. removed=false with a nil error is such a
// skip.
func (c *Cache) removeEmptyEntryDir(entryName, entryDir string) (removed bool, err error) {
	if c.onEmptyEntryDir != nil {
		c.onEmptyEntryDir(entryName)
	}
	mu := c.entryDirLock(entryName)
	mu.Lock()
	defer mu.Unlock()

	live := false
	c.items.Range(func(_ string, item *CacheItem) bool {
		if item.entryName == entryName {
			live = true
			return false
		}
		return true
	})
	if live {
		return false, nil
	}
	subEntries, err := os.ReadDir(entryDir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if len(subEntries) > 0 {
		return false, nil
	}
	// os.Remove refuses a directory that is no longer empty.
	if err := os.Remove(entryDir); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		if again, rerr := os.ReadDir(entryDir); rerr == nil && len(again) > 0 {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// newItem creates a new cache item. The underlying byte storage is a
// buffer.Buffer over a sparse file at <CacheDir>/<entryName>/<filename>;
// the buffer is seeded with any ranges from previously-persisted metadata
// so a re-opened item can serve its cached bytes immediately without
// re-downloading.
func (c *Cache) newItem(key, entryName, filename string, fileSize int64) (*CacheItem, error) {
	itemDir := filepath.Join(c.config.CacheDir, entryName)
	cachePath := filepath.Join(itemDir, filename)
	metaPath := filepath.Join(itemDir, filename+".json")

	entry, err := c.manager.GetEntryByName(entryName, filename)
	if err != nil {
		return nil, fmt.Errorf("failed to get storage entry: %w", err)
	}

	// Load existing metadata before constructing the buffer so its range
	// tracker is seeded with anything the prior session persisted.
	info, err := c.loadSidecar(key, entryName, filename, metaPath, cachePath, entry.InfoHash, fileSize)
	if err != nil {
		return nil, err
	}

	// Defend against a directory accidentally sitting at cachePath
	// (interrupted prior run, leftover state).
	if stat, err := os.Stat(cachePath); err == nil && stat.IsDir() {
		if err := os.RemoveAll(cachePath); err != nil {
			return nil, fmt.Errorf("failed to remove directory at cache path: %w", err)
		}
	}

	// The metadata can list bytes a previous run never wrote to disk (see
	// dropRangesNotOnDisk); seeding the buffer with them would serve zeros.
	if missing := dropRangesNotOnDisk(cachePath, &info.Rs); missing > 0 {
		c.logger.Warn().
			Str("entry", entryName).
			Str("file", filename).
			Int64("size_bytes", missing).
			Msg("Cache listed bytes that never reached disk; downloading them again")
	}

	// Translate persisted ranges into the buffer's seed format.
	seed := make([]buffer.Range, 0, len(info.Rs))
	for _, r := range info.Rs {
		if r.Size > 0 {
			seed = append(seed, buffer.Range{Off: r.Pos, Size: r.Size})
		}
	}

	// item is referenced by the buffer's OnEvict closure below; it is assigned
	// before the buffer can fire OnEvict (which only happens during active
	// streaming, well after this returns), so the closure's nil-check is just
	// belt-and-suspenders.
	var item *CacheItem

	bufCfg := buffer.Config{
		// 32 MB per-item RAM ceiling for the streaming working set; cold pages
		// live in the OS page cache around the sparse file. Aggregate RAM
		// across all open/cached files is bounded by the DFS buffer pool's
		// budget rather than by a tiny per-item ceiling, so a library scan
		// touching hundreds of files can't blow up RSS while a single stream
		// still gets enough headroom to play smoothly.
		MemorySize:    32 << 20,
		DiskPath:      cachePath,
		TotalSize:     fileSize,
		InitialRanges: seed,
		// When the DFS pool punches a hole behind the read head to stay under
		// the disk limit, drop the same range from the persisted metadata so a
		// later reopen doesn't claim bytes that are now a hole on disk.
		OnEvict: func(off, length int64) {
			if item != nil {
				item.onBufferEvict(off, length)
			}
		},
	}
	buf, err := c.createItemFile(entryName, itemDir, bufCfg)
	if err != nil {
		return nil, err
	}

	info.Size = fileSize
	info.ModTime = utils.Now()
	info.ATime = utils.Now()
	_logger := c.logger.With().Str("entry", entryName).Str("filename", filename).Logger()
	log := logger.NewRateLimitedLogger(logger.WithLogger(_logger))

	item = &CacheItem{
		cache:     c,
		key:       key,
		entry:     entry,
		entryName: entryName,
		filename:  filename,
		buf:       buf,
		metaPath:  metaPath,
		info:      info,
		logger:    log.Rate(buildCacheKey(entryName, filename)),
	}
	item.identityAt.Store(time.Now().UnixNano()) // entry was resolved just now

	item.downloaders = NewDownloaders(c.ctx, c.manager, item, c.config)
	item.startMetaWriter()
	item.markMetadataDirty()
	return item, nil
}

// createItemFile creates the item's directory and opens its data file
// through a new buffer, under the entry's lock so the disk scan cannot
// remove the directory in between (removeEmptyEntryDir). An open that still
// finds the directory gone - ENOENT, or EINVAL as macOS reports it - makes
// the directory again and opens once more.
func (c *Cache) createItemFile(entryName, itemDir string, cfg buffer.Config) (*buffer.Buffer, error) {
	mu := c.entryDirLock(entryName)
	mu.Lock()
	defer mu.Unlock()

	var buf *buffer.Buffer
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		if mkErr := os.MkdirAll(itemDir, 0o755); mkErr != nil {
			return nil, fmt.Errorf("failed to create item dir: %w", mkErr)
		}
		buf, err = c.pool.NewBuffer(cfg)
		if err == nil {
			return buf, nil
		}
		if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.EINVAL) {
			break
		}
	}
	return nil, fmt.Errorf("failed to create buffer: %w", err)
}

// loadSidecar reads the metadata newItem seeds a cache item from. A missing
// or corrupt sidecar yields an empty one. So does a sidecar left by a
// different grab that shared this release name, and then its data file is
// removed too: seeding those bytes would serve the old copy - with any
// zero-fill its playback persisted - as this one. The result is stamped with
// infoHash.
func (c *Cache) loadSidecar(key, entryName, filename, metaPath, cachePath, infoHash string, fileSize int64) (ItemInfo, error) {
	var info ItemInfo
	if err := decodeJSONFile(metaPath, &info); err != nil && !os.IsNotExist(err) {
		c.logger.Warn().Err(err).Str("key", key).Msg("corrupt metadata, resetting")
		info = ItemInfo{}
	}
	if !sidecarBelongsTo(info, infoHash, fileSize) {
		c.logger.Info().Str("entry", entryName).Str("file", filename).
			Str("old_info_hash", info.InfoHash).Str("info_hash", infoHash).
			Int64("old_size", info.Size).Int64("size", fileSize).
			Msg("Cache held a different grab of this file; starting it empty")
		info = ItemInfo{}
		if err := os.Remove(cachePath); err != nil && !os.IsNotExist(err) {
			return ItemInfo{}, fmt.Errorf("failed to remove stale cache data: %w", err)
		}
	}
	info.InfoHash = infoHash
	return info, nil
}

// evictLoop runs periodic evict
func (c *Cache) evictLoop() {
	ticker := time.NewTicker(c.config.CacheCleanupInterval)
	defer ticker.Stop()

	// Run evict immediately on startup to remove stale items before they can be accessed
	c.evict()

	for {
		select {
		case <-ticker.C:
			c.evict()
		case <-c.ctx.Done():
			return
		}
	}
}

func (c *Cache) cleanupItems(now time.Time, forceZeroOpen bool) int {
	evicted := 0
	c.items.Range(func(key string, item *CacheItem) bool {
		if item.opens.Load() > 0 {
			return true // Still open, keep in map
		}

		item.metaMu.RLock()
		lastAccess := item.info.ATime
		item.metaMu.RUnlock()

		if !forceZeroOpen && now.Sub(lastAccess) <= itemIdleTimeout {
			return true
		}

		// Claim before touching anything: the CAS fences out a concurrent
		// GetItem/Open that already loaded this item from the map (its Open
		// fails and it fetches a fresh item instead). Previously the close
		// happened after an unfenced opens check, so a handle opening in that
		// window would read from an item whose buffer was being torn down.
		// Delete from the map before the (potentially slow) Close so waiting
		// creators aren't stalled. xsync.Map supports modification during Range.
		if !item.claimForClose() {
			return true
		}
		c.items.Delete(key)
		_ = item.Close()
		c.itemCount.Add(-1)
		evicted++
		return true
	})

	return evicted
}

func combineDiskScanResults(first, second diskScanResult) diskScanResult {
	second.emptyDirsRemoved += first.emptyDirsRemoved
	second.orphanMetadataRemoved += first.orphanMetadataRemoved
	second.errors += first.errors
	return second
}

func countBusyCandidates(candidates []candidateEntry) int {
	var busy int
	for _, candidate := range candidates {
		if candidate.inMap || candidate.opens > 0 {
			busy++
		}
	}
	return busy
}

func cacheUsageText(size, maxSize int64) string {
	if maxSize <= 0 {
		return fmt.Sprintf("%s / unlimited", utils.FormatSize(size))
	}
	utilization := float64(size) / float64(maxSize) * 100
	return fmt.Sprintf("%s / %s (%.1f%%)", utils.FormatSize(size), utils.FormatSize(maxSize), utilization)
}

func cleanupActionText(closedIdleItems, forcedClosedItems, removedDiskItems, removedEmptyDirs, removedOrphanMetadata int) string {
	if closedIdleItems == 0 && forcedClosedItems == 0 && removedDiskItems == 0 && removedEmptyDirs == 0 && removedOrphanMetadata == 0 {
		return "no cleanup needed"
	}
	return fmt.Sprintf(
		"closed %d idle, force-closed %d, removed %d disk items, %d empty dirs, %d orphan metadata files",
		closedIdleItems,
		forcedClosedItems,
		removedDiskItems,
		removedEmptyDirs,
		removedOrphanMetadata,
	)
}

func cleanupResultText(errors int, evictionSkipped bool) string {
	if errors > 0 {
		return fmt.Sprintf("%d warning(s); check nearby warn logs for details", errors)
	}
	if evictionSkipped {
		return "Cache is within limit"
	}
	return "Completed successfully"
}

func (c *Cache) logCleanupSummary(summary cleanupRunSummary) {
	if summary.freedBytes <= 0 {
		return
	}
	c.logger.Debug().Msgf(
		"DFS cache cleanup: %s. Scanned %d cache item(s), %d busy, across %d scan pass(es). Cleanup: %s; freed %s. Result: %s.",
		cacheUsageText(summary.sizeAfter, c.config.CacheDiskSize),
		len(summary.scan.candidates),
		countBusyCandidates(summary.scan.candidates),
		summary.scanPasses,
		cleanupActionText(summary.closedIdleItems, summary.forcedClosedItems, summary.removedDiskItems, summary.scan.emptyDirsRemoved, summary.scan.orphanMetadataRemoved),
		utils.FormatSize(summary.freedBytes),
		summary.result,
	)
}

func (c *Cache) logPurgeSummary(summary purgeRunSummary) {
	if summary.freedBytes == 0 {
		return
	}
	c.logger.Info().Msgf(
		"DFS cache purge: %s. Scanned %d cache item(s), skipped %d busy, force-closed %d idle item(s), removed %d disk item(s), freed %s. Result: %s.",
		cacheUsageText(summary.sizeAfter, c.config.CacheDiskSize),
		len(summary.scan.candidates),
		summary.skippedBusyItems,
		summary.forcedClosed,
		summary.removedDiskItems,
		utils.FormatSize(summary.freedBytes),
		summary.result,
	)
}

func (c *Cache) finalizeCleanupSummary(summary cleanupRunSummary) cleanupRunSummary {
	summary.freedBytes = max(summary.sizeBefore-summary.sizeAfter, 0)
	summary.result = cleanupResultText(summary.scan.errors, summary.evictionSkipped)
	if summary.scan.errors > 0 {
		summary.status = "warning"
	} else {
		summary.status = "healthy"
	}

	return summary
}

func cleanupResultStats(summary cleanupRunSummary) map[string]any {
	return map[string]any{
		"cleanup_status":              summary.status,
		"cleanup_result":              summary.result,
		"cleanup_warning_count":       int64(summary.scan.errors),
		"cleanup_freed_bytes":         summary.freedBytes,
		"cleanup_removed_items":       int64(summary.removedDiskItems),
		"cleanup_force_closed_items":  int64(summary.forcedClosedItems),
		"cleanup_closed_idle_items":   int64(summary.closedIdleItems),
		"cleanup_empty_dirs_removed":  int64(summary.scan.emptyDirsRemoved),
		"cleanup_orphan_meta_removed": int64(summary.scan.orphanMetadataRemoved),
	}
}

// evict removes old and excess cache items
func (c *Cache) evict() cleanupRunSummary {
	c.cleanupMu.Lock()
	defer c.cleanupMu.Unlock()

	now := utils.Now()

	closedIdleItems := c.cleanupItems(now, false)

	scanPasses := 1
	scan := c.scanDiskCandidates()
	candidates := scan.candidates
	totalSize := scan.totalSize

	// WinFsp clients tend to speculatively open files. If we're already over
	// budget, close zero-open cache items immediately so they become evictable
	// on the same pass instead of waiting for the idle timeout.
	forcedClosedItems := 0
	if runtime.GOOS == "windows" && c.threshold > 0 && totalSize > c.threshold {
		forcedClosedItems = c.cleanupItems(now, true)
		if forcedClosedItems > 0 {
			rescan := c.scanDiskCandidates()
			scanPasses++
			scan = combineDiskScanResults(scan, rescan)
			candidates = scan.candidates
			totalSize = scan.totalSize
		}
	}

	sizeBefore := totalSize
	removedCount := 0
	evictionSkipped := false
	removedKeys := map[string]struct{}{}

	// If cache expiry is disabled and we're under threshold, skip disk scan.
	if c.config.CacheExpiry <= 0 && (c.threshold <= 0 || totalSize <= c.threshold) {
		evictionSkipped = true
	} else {
		var removalErrors int
		totalSize, removedCount, removalErrors, removedKeys = c.evictCandidates(now, candidates, totalSize, 0)
		scan.errors += removalErrors
	}

	c.totalSize.Store(totalSize)
	c.storeDiskStats(scan.candidates, removedKeys)

	summary := c.finalizeCleanupSummary(cleanupRunSummary{
		scan:              scan,
		scanPasses:        scanPasses,
		closedIdleItems:   closedIdleItems,
		forcedClosedItems: forcedClosedItems,
		removedDiskItems:  removedCount,
		sizeBefore:        sizeBefore,
		sizeAfter:         totalSize,
		evictionSkipped:   evictionSkipped,
	})
	c.logCleanupSummary(summary)
	return summary
}

// RunCleanup executes the same cache cleanup path used by the background loop
// and returns this run's maintenance result for API callers.
func (c *Cache) RunCleanup() map[string]any {
	return cleanupResultStats(c.evict())
}

// PurgeCache removes all cached disk items that are not currently in use.
func (c *Cache) PurgeCache() map[string]any {
	c.cleanupMu.Lock()
	defer c.cleanupMu.Unlock()

	now := utils.Now()
	forcedClosed := c.cleanupItems(now, true)
	scan := c.scanDiskCandidates()
	sizeBefore := scan.totalSize

	totalSize, removedCount, removalErrors, skippedBusy, removedKeys := c.purgeCandidates(scan.candidates, scan.totalSize)
	scan.errors += removalErrors

	c.totalSize.Store(totalSize)
	c.storeDiskStats(scan.candidates, removedKeys)

	freedBytes := max(sizeBefore-totalSize, 0)
	status := "healthy"
	result := "Purged cache"
	if scan.errors > 0 {
		status = "warning"
		result = fmt.Sprintf("%d warning(s); check nearby warn logs for details", scan.errors)
	}

	summary := purgeRunSummary{
		scan:             scan,
		forcedClosed:     forcedClosed,
		removedDiskItems: removedCount,
		skippedBusyItems: skippedBusy,
		sizeBefore:       sizeBefore,
		sizeAfter:        totalSize,
		freedBytes:       freedBytes,
		status:           status,
		result:           result,
	}
	c.logPurgeSummary(summary)

	return map[string]any{
		"purge_status":              summary.status,
		"purge_result":              summary.result,
		"purge_warning_count":       int64(summary.scan.errors),
		"purge_freed_bytes":         summary.freedBytes,
		"purge_removed_items":       int64(summary.removedDiskItems),
		"purge_skipped_busy_items":  int64(summary.skippedBusyItems),
		"purge_force_closed_items":  int64(summary.forcedClosed),
		"purge_cache_size_before":   summary.sizeBefore,
		"purge_cache_size_after":    summary.sizeAfter,
		"purge_empty_dirs_removed":  int64(summary.scan.emptyDirsRemoved),
		"purge_orphan_meta_removed": int64(summary.scan.orphanMetadataRemoved),
	}
}

// FlushAll writes every open item's in-memory bytes to its data file. It is the
// first step of shutdown, ahead of the unmount: closing an item also flushes,
// but only after its downloaders stop, and the unmount gives up after its
// timeout while items can still be mid-close. Bytes left in RAM at exit are
// lost, and the metadata writer has already recorded them as present.
func (c *Cache) FlushAll() {
	c.items.Range(func(key string, item *CacheItem) bool {
		if item.buf == nil {
			return true
		}
		if err := item.buf.Flush(); err != nil && !errors.Is(err, buffer.ErrClosed) {
			c.logger.Warn().Err(err).Str("key", key).Msg("Could not write cached bytes to disk before shutdown")
		}
		return true
	})
}

// Close shuts down the cache
func (c *Cache) Close() error {
	c.cancel()

	c.items.Range(func(key string, item *CacheItem) bool {
		item.Close()
		return true
	})
	c.items.Clear()
	c.itemCount.Store(0)
	c.diskItems.Store(0)

	// Stop the pool's disk-eviction worker after all items (and their buffers)
	// are closed.
	if c.pool != nil {
		_ = c.pool.Close()
	}

	return nil
}

// RecordCacheHit increments the cache hit counter.
func (c *Cache) RecordCacheHit() {
	c.cacheHits.Add(1)
}

// RecordCacheMiss increments the cache miss counter.
func (c *Cache) RecordCacheMiss() {
	c.cacheMisses.Add(1)
}

// AddDownloadedBytes adds to the total downloaded byte counter.
func (c *Cache) AddDownloadedBytes(n int64) {
	c.totalDownloaded.Add(n)
}

// updateSpeed samples the current download speed. It is called only from
// speedSampleLoop (a single goroutine); the two Swaps are NOT atomic as a
// pair, so adding a second caller would need real synchronization here.
func (c *Cache) updateSpeed() {
	now := time.Now().UnixNano()
	currentBytes := c.totalDownloaded.Load()

	lastTime := c.lastSpeedTime.Swap(now)
	lastBytes := c.lastSpeedBytes.Swap(currentBytes)

	if lastTime == 0 {
		// First sample — just record the baseline, no speed yet.
		return
	}
	elapsed := now - lastTime
	if elapsed <= 0 {
		return
	}
	bps := max(((currentBytes-lastBytes)*int64(time.Second))/elapsed, 0)
	c.downloadSpeed.Store(bps)
}

// speedSampleLoop updates the download speed on a fixed 1-second cadence,
// independent of GetStats calls so the reported speed is always fresh and
// the sample window is predictable regardless of polling frequency.
func (c *Cache) speedSampleLoop() {
	ticker := time.NewTicker(speedSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.updateSpeed()
		case <-c.ctx.Done():
			return
		}
	}
}

// GetStats returns cache statistics
func (c *Cache) GetStats() map[string]any {
	maxSize := c.config.CacheDiskSize
	utilization := 0.0
	if maxSize > 0 {
		utilization = float64(c.totalSize.Load()) / float64(maxSize)
	}

	hits := c.cacheHits.Load()
	misses := c.cacheMisses.Load()
	hitRate := 0.0
	if total := hits + misses; total > 0 {
		hitRate = float64(hits) / float64(total)
	}

	stats := map[string]any{
		"type":              "vfs",
		"total_size":        c.totalSize.Load(),
		"max_size":          c.config.CacheDiskSize,
		"item_count":        c.diskItems.Load(),
		"active_item_count": c.itemCount.Load(),
		"utilization":       utilization,
		"cache_hits":        hits,
		"cache_misses":      misses,
		"cache_hit_rate":    hitRate,
		"active_downloads":  c.activeDownloads.Load(),
		"total_downloaded":  c.totalDownloaded.Load(),
		"download_speed":    c.downloadSpeed.Load(),
		"circuit_breakers":  c.circuitBreakers.Load(),
	}

	return stats
}

// CacheItem represents a single cached file. Byte storage is delegated to
// a buffer.Buffer — sparse disk file plus an LRU-managed in-RAM block
// cache — so this struct only carries the per-item *policy* state
// (downloaders coordinator, pin/refcounts, metadata persistence).
type CacheItem struct {
	cache     *Cache
	key       string
	entry     *storage.Entry
	entryName string
	filename  string

	// identityAt is when itemCurrent last confirmed entry is still the
	// grab this name resolves to (unix nanos). retired is set once it
	// isn't: the item is out of the map, writes no more metadata (its
	// sidecar path now belongs to the replacement), and is closed once its
	// last handle goes - see Cache.retireItem.
	identityAt atomic.Int64
	retired    atomic.Bool

	// playbackTouchAt is when a cache-hit client read last told the usenet
	// reader this file is being played (unix nanos) - see touchPlayback.
	playbackTouchAt atomic.Int64

	buf      *buffer.Buffer
	metaPath string

	info ItemInfo

	opens       atomic.Int32 // Number of open handles (prevents eviction)
	logger      *logger.RateLimitedEvent
	downloaders *Downloaders // Download coordinator

	metaMu sync.RWMutex
	dlMu   sync.Mutex

	// forgetMu keeps ForgetRange out of a WriteAtNoOverwrite in flight.
	// The write reads the tracker, writes the buffer and inserts the range
	// in three steps; a forget landing between them left the tracker
	// claiming bytes the buffer had just dropped. Writers share it, a
	// forget takes it alone. Order: forgetMu, then metaMu, then the
	// buffer's locks; nothing under those two takes forgetMu.
	forgetMu sync.RWMutex
	// forgetGen counts ForgetRange calls. Written under forgetMu's write
	// lock, read under its read lock. A downloader captures it before it
	// fetches, so bytes fetched before a forget but written after it are
	// dropped rather than stored (see WriteAtNoOverwriteSince).
	forgetGen uint64

	metaDirty   atomic.Bool
	metaFlushCh chan struct{}
	metaStopCh  chan struct{}
	metaWG      sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

func (item *CacheItem) startMetaWriter() {
	item.metaFlushCh = make(chan struct{}, 1)
	item.metaStopCh = make(chan struct{})
	item.metaWG.Add(1)
	go item.metaWriterLoop()
}

func (item *CacheItem) stopMetaWriter() {
	if item.metaStopCh == nil {
		return
	}
	close(item.metaStopCh)
	item.metaWG.Wait()
	item.metaStopCh = nil
	item.metaFlushCh = nil
}

func (item *CacheItem) metaWriterLoop() {
	defer item.metaWG.Done()
	ticker := time.NewTicker(metaFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			item.flushMetadata(false)
		case <-item.metaFlushCh:
			item.flushMetadata(false)
		case <-item.metaStopCh:
			item.flushMetadata(true)
			return
		}
	}
}

func (item *CacheItem) markMetadataDirty() {
	item.metaDirty.Store(true)
	if ch := item.metaFlushCh; ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (item *CacheItem) flushMetadata(force bool) {
	if item.retired.Load() {
		return // the sidecar path belongs to the item that replaced this one
	}
	if !force && !item.metaDirty.Load() {
		return
	}
	// Clear the flag BEFORE snapshotting: a markMetadataDirty landing after
	// the snapshot then re-arms it and the next tick flushes the newer state.
	// Clearing after the write (as before) dropped that update — the final
	// mutation could sit unflushed until something else dirtied the item.
	item.metaDirty.Store(false)
	item.metaMu.RLock()
	info := item.info
	if len(info.Rs) > 0 {
		rsCopy := make(ranges.Ranges, len(info.Rs))
		copy(rsCopy, info.Rs)
		info.Rs = rsCopy
	}
	if len(info.Pads) > 0 {
		padsCopy := make(ranges.Ranges, len(info.Pads))
		copy(padsCopy, info.Pads)
		info.Pads = padsCopy
	}
	item.metaMu.RUnlock()

	data, err := json.Marshal(info)
	if err != nil {
		item.cache.logger.Warn().Err(err).Str("key", item.key).Msg("failed to marshal cache metadata")
		return
	}
	// Confirm directory exists before writing metadata (in case it was deleted by cleanup)
	if err := os.MkdirAll(filepath.Dir(item.metaPath), 0755); err != nil {
		item.cache.logger.Warn().Err(err).Str("key", item.key).Msg("failed to create cache directory for metadata")
		item.metaDirty.Store(true) // retry on the next tick
		return
	}
	// Atomic write: write to temp file then rename to avoid corrupt reads
	// from scanDiskCandidates racing with this write.
	tmpPath := item.metaPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		item.cache.logger.Warn().Err(err).Str("key", item.key).Msg("failed to write cache metadata")
		item.metaDirty.Store(true) // retry on the next tick
		return
	}
	if err := os.Rename(tmpPath, item.metaPath); err != nil {
		item.cache.logger.Warn().Err(err).Str("key", item.key).Msg("failed to rename cache metadata")
		_ = os.Remove(tmpPath)
		item.metaDirty.Store(true) // retry on the next tick
		return
	}
}

// ItemInfo is persisted to disk
type ItemInfo struct {
	// InfoHash is the grab these bytes came from. The cache is keyed by
	// entry name, and a re-grab usually keeps the release name (299 of 383
	// on a production install), so without it a replacement inherited the old grab's
	// ranges - zero-fill a playback padded included. Empty in sidecars
	// written before it existed; see sidecarBelongsTo.
	InfoHash string        `json:"info_hash,omitempty"`
	Size     int64         `json:"size"`
	Rs       ranges.Ranges `json:"ranges"` // Downloaded regions
	// Pads marks the parts of Rs a stream wrote while the overlay recorded
	// them dead or padded: zero-fill, not the article. When those records
	// are removed (reap, reclaim, a sticky-failed clear) the marks are what
	// lets the cache forget exactly those bytes - see ForgetPads. Absent in
	// sidecars written before it existed, which load with no marks.
	Pads    ranges.Ranges `json:"pads,omitempty"`
	ModTime time.Time     `json:"mod_time"`
	ATime   time.Time     `json:"atime"`
}

// sidecarBelongsTo reports whether a persisted sidecar describes the grab
// now served under its name: the same InfoHash when both are known, and the
// same size when both are known. The size check is what catches a sidecar
// written before InfoHash was recorded.
func sidecarBelongsTo(info ItemInfo, infoHash string, size int64) bool {
	if info.InfoHash != "" && infoHash != "" && info.InfoHash != infoHash {
		return false
	}
	if info.Size > 0 && size > 0 && info.Size != size {
		return false
	}
	return true
}

// currentIdentity returns the InfoHash and size of the file now served as
// filename under entryName. ok=false when it can't be resolved, and callers
// then trust the sidecar as before.
func (c *Cache) currentIdentity(entryName, filename string) (infoHash string, size int64, ok bool) {
	if c.identity != nil {
		return c.identity(entryName, filename)
	}
	if c.manager == nil {
		return "", 0, false
	}
	entry, err := c.manager.GetEntryByName(entryName, filename)
	if err != nil || entry == nil {
		return "", 0, false
	}
	var fileSize int64
	if f, ok := entry.Files[filename]; ok && f != nil {
		fileSize = f.Size
	}
	return entry.InfoHash, fileSize, true
}

// diskSidecar reads filename's sidecar under entryName, or ok=false when it
// is missing, empty, or left by a different grab of the same name.
func (c *Cache) diskSidecar(entryName, filename string) (ItemInfo, bool) {
	metaPath := filepath.Join(c.config.CacheDir, entryName, filename+".json")
	var info ItemInfo
	if err := decodeJSONFile(metaPath, &info); err != nil || info.Size == 0 {
		return ItemInfo{}, false
	}
	if hash, size, ok := c.currentIdentity(entryName, filename); ok && !sidecarBelongsTo(info, hash, size) {
		return ItemInfo{}, false
	}
	return info, true
}

// touch updates access time
func (item *CacheItem) touch() {
	item.metaMu.Lock()
	item.info.ATime = utils.Now()
	item.metaMu.Unlock()
	item.markMetadataDirty()
}

// cacheItemClaimed marks an item claimed for teardown by the cache janitor.
// Once opens holds this value no new handle can Open the item, which is what
// makes cleanupItems' close safe against a concurrent GetItem/GetFile that
// already loaded the item from the map.
const cacheItemClaimed = int32(-1 << 30)

// Open takes an open reference (prevents eviction). It returns false if the
// item has been claimed for teardown — the caller must fetch a fresh item.
// The CAS loop (rather than a blind Add) is what closes the race where the
// janitor decided to close an idle item in the same instant a handle opened it.
func (item *CacheItem) Open() bool {
	for {
		n := item.opens.Load()
		if n < 0 {
			return false
		}
		if item.opens.CompareAndSwap(n, n+1) {
			item.touch()
			return true
		}
	}
}

// claimForClose atomically claims an idle (opens == 0) item for teardown,
// fencing out any future Open. Only the cache janitor calls this.
func (item *CacheItem) claimForClose() bool {
	return item.opens.CompareAndSwap(0, cacheItemClaimed)
}

// isClaimed reports whether the janitor has claimed this item for teardown.
func (item *CacheItem) isClaimed() bool {
	return item.opens.Load() < 0
}

// Release decrements the open count
func (item *CacheItem) Release() {
	newCount := item.opens.Add(-1)
	if newCount > 0 {
		return
	}
	if newCount < 0 {
		// Unbalanced release. Undo rather than Store(0): a blind store could
		// stomp a concurrent Open's increment, and — worse — would erase a
		// janitor claim, resurrecting an item that is being closed.
		item.opens.Add(1)
		return
	}
	// Last handle closed: stop in-flight downloads so we don't keep stale
	// downloader goroutines active after the file is no longer in use.
	item.StopDownloaders()
	// A retired item is already out of the map, so the janitor will never
	// reach it; close it here once nothing holds it.
	if item.retired.Load() && item.claimForClose() {
		_ = item.Close()
	}
}

// StopDownloaders stops active downloads but keeps the cache item alive
// for potential cache reuse. This is called when all file handles are closed.
func (item *CacheItem) StopDownloaders() {
	item.dlMu.Lock()
	dls := item.downloaders
	item.dlMu.Unlock()

	if dls != nil {
		dls.StopAll()
	}
}

// ReadAt reads from the sparse file, downloading if needed.
// Uses context.Background() — prefer ReadAtContext when a caller context is available.
func (item *CacheItem) ReadAt(p []byte, off int64) (int, error) {
	return item.ReadAtContext(context.Background(), p, off)
}

// downloadForRead is the download step of ReadAtContext. Tests swap it for
// a fake, since a real download needs the manager.
var downloadForRead = (*Downloaders).DownloadWithRetry

// playbackTouchEvery spaces the "being played" marks a file's cache-hit reads
// send. A player reads many times a second; one mark in this interval keeps
// the file inside the read-ahead yield window (30 s) with room to spare.
const playbackTouchEvery = 5 * time.Second

// notePlaybackTouch tells the usenet reader behind item that a client read
// was served from the cache. Tests swap it, since the real one needs the
// manager.
var notePlaybackTouch = func(dls *Downloaders, item *CacheItem) {
	if dls.manager != nil {
		dls.manager.NotePlaybackTouch(item.entry, item.filename)
	}
}

// touchPlayback marks the file as being played after a client read the cache
// served without a download. A read that missed already marks it, through
// NotePlaybackWait. Without this, a film playing smoothly from the cache
// looked unplayed, and its read-ahead paused whenever another file stalled.
func (item *CacheItem) touchPlayback(dls *Downloaders, now time.Time) {
	ns := now.UnixNano()
	last := item.playbackTouchAt.Load()
	if last != 0 && ns-last < int64(playbackTouchEvery) || !item.playbackTouchAt.CompareAndSwap(last, ns) {
		return
	}
	notePlaybackTouch(dls, item)
}

// ReadAtContext reads from the sparse file, downloading if needed.
// Respects ctx cancellation so callers (e.g. FUSE handles with a read timeout)
// are not left blocked indefinitely when the client disconnects.
func (item *CacheItem) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if off >= item.info.Size {
		return 0, io.EOF
	}

	// Clamp read size
	readSize := int64(len(p))
	if off+readSize > item.info.Size {
		readSize = item.info.Size - off
		p = p[:readSize]
	}

	r := ranges.Range{Pos: off, Size: readSize}

	// Track cache hit/miss: check if data is already present before downloading
	alreadyCached := item.HasRange(r)
	if alreadyCached {
		item.cache.RecordCacheHit()
	} else {
		item.cache.RecordCacheMiss()
	}

	// Ensure data is on disk (may block until downloaded or ctx canceled)
	item.dlMu.Lock()
	dls := item.downloaders
	item.dlMu.Unlock()
	if dls == nil {
		return 0, errors.New("downloaders closed")
	}
	if alreadyCached && ctx.Err() == nil {
		item.touchPlayback(dls, time.Now())
	}

	// Prioritize media-probe-style near-EOF reads so they don't queue behind
	// bulk prefetch, and retry transient failures a few times before surfacing
	// EIO — ffprobe treats a single read error as fatal.
	priority := isProbeRead(off, readSize, item.info.Size)
	var n int
	var err error
	// A range can be evicted between its download and the copy below: another
	// read's download needed the room under the disk budget. The eviction
	// drops it from the tracked ranges, so a second download fetches it again.
	// One retry only, so a tracker that disagrees with the buffer still
	// surfaces as an error instead of spinning.
	for attempt := 0; attempt < 2; attempt++ {
		// Publish the read position BEFORE downloading and reading, not just after.
		// The pool's disk backstop punches everything behind readHead-BackWindow; if
		// readHead still pointed at the previous (forward) position during a seek-back,
		// the backstop could punch the very range we re-download here right back out
		// from under the read — and the buffer's lock-free fast read path would hand
		// the resulting hole back as zeros with no error. Setting readHead to off
		// first pulls the protected frontier over [off, ...) for the whole
		// download-then-read sequence; we advance it to off+n afterward for forward
		// progress. (SetReadHead is a cheap atomic store and non-monotonic by design,
		// so pulling it back on a seek-back is exactly the intended behavior.)
		if item.buf != nil {
			item.buf.SetReadHead(off)
		}
		waitStart := time.Now()
		if err := downloadForRead(dls, ctx, r, priority); err != nil {
			return 0, fmt.Errorf("download failed: %w", err)
		}
		// A read that found its bytes missing waited here for the downloaders:
		// that is the client waiting on the network, the signal that pauses other
		// files' read-ahead bursts (the downloaders' own reads run ahead of the
		// client and don't count). A read the client abandoned says nothing.
		if !alreadyCached && ctx.Err() == nil && dls.manager != nil {
			dls.manager.NotePlaybackWait(item.entry, item.filename, time.Since(waitStart))
		}

		// Read via the buffer. It serves from its in-RAM block cache when hot
		// and from its sparse disk file otherwise.
		//
		// We do NOT fadvise(DONTNEED) the range just read — that defeats kernel
		// readahead and hurts prefetch. Instead, when DropBehindMargin is set, we
		// drop the cache for data well behind the read head (see DropBehind): the
		// margin keeps readahead and short seek-backs intact, and the bytes stay on
		// disk so a longer seek-back re-reads locally instead of re-downloading.
		if item.buf == nil {
			return 0, errors.New("cache file closed")
		}
		n, err = item.buf.ReadAt(p, off)
		if !errors.Is(err, buffer.ErrNotPresent) {
			break
		}
	}
	if err == nil || errors.Is(err, io.EOF) {
		// Advance the read position to the end of what we just served. The region
		// we read was already protected by the SetReadHead(off) above; this moves
		// the frontier forward so the backstop can reclaim behind us on the next
		// sequential read, and so RAM eviction protects the active window ahead.
		item.buf.SetReadHead(off + int64(n))
		if margin := item.cache.config.DropBehindMargin; margin > 0 {
			item.buf.DropBehind(off+int64(n), margin)
		}
	}
	if errors.Is(err, buffer.ErrNotPresent) {
		// Still missing after a second download: the tracked ranges are out
		// of sync with the buffer. Surface as EIO-equivalent rather than
		// confusing the caller with the internal sentinel.
		return n, fmt.Errorf("buffer reported missing range at %d+%d: %w", off, len(p), err)
	}
	return n, err
}

// WriteAtNoOverwrite writes only the bytes in p that aren't already cached.
// Returns total p length as n (for io.Writer contract) and the count of
// bytes skipped because they were already present.
//
// The on-item info.Rs range tracker is the authoritative metadata view
// (serialized to JSON on Close); the buffer's internal tracker mirrors it
// after each insert. Keeping both in sync is what lets a reopened item
// resume cached data via the buffer's InitialRanges seed.
func (item *CacheItem) WriteAtNoOverwrite(p []byte, off int64) (n, skipped int, err error) {
	if item.buf == nil {
		return len(p), 0, errors.New("cache file closed")
	}
	item.forgetMu.RLock()
	defer item.forgetMu.RUnlock()
	return item.writeAtNoOverwriteLocked(p, off, nil)
}

// writeAtNoOverwriteLocked is the body of WriteAtNoOverwrite; the caller
// holds forgetMu's read lock. When wrote is non-nil, every piece actually
// written (not skipped as already cached) is inserted into it.
func (item *CacheItem) writeAtNoOverwriteLocked(p []byte, off int64, wrote *ranges.Ranges) (n, skipped int, err error) {
	writeRange := ranges.Range{Pos: off, Size: int64(len(p))}
	n = len(p)

	item.metaMu.RLock()
	frs := item.info.Rs.FindAll(writeRange)
	item.metaMu.RUnlock()

	for _, fr := range frs {
		if fr.Present {
			skipped += int(fr.R.Size)
			continue
		}
		localOff := fr.R.Pos - off
		if _, werr := item.buf.WriteAt(p[localOff:localOff+fr.R.Size], fr.R.Pos); werr != nil {
			return n, skipped, werr
		}
		if wrote != nil {
			wrote.Insert(fr.R)
		}
	}

	item.metaMu.Lock()
	item.info.Rs.Insert(writeRange)
	item.metaMu.Unlock()
	item.markMetadataDirty()
	return n, skipped, nil
}

// errForgottenSinceFetch is returned by WriteAtNoOverwriteSince when a
// ForgetRange ran after the caller captured its generation: the bytes were
// fetched before the forget and may be the very bytes it meant to drop.
var errForgottenSinceFetch = errors.New("cache range forgotten since fetch started")

// forgetGeneration returns the current forget generation, for a writer to
// capture before it starts fetching - see WriteAtNoOverwriteSince.
func (item *CacheItem) forgetGeneration() uint64 {
	item.forgetMu.RLock()
	defer item.forgetMu.RUnlock()
	return item.forgetGen
}

// WriteAtNoOverwriteSince is WriteAtNoOverwrite for bytes fetched after the
// caller captured gen from forgetGeneration. If a ForgetRange has run since,
// nothing is written and errForgottenSinceFetch is returned: those bytes may
// predate whatever made the forget necessary (a PAR2 repair replacing padded
// bytes), so the caller must fetch again. The check and the write share
// forgetMu, so a forget either lands before the check or after the write.
func (item *CacheItem) WriteAtNoOverwriteSince(p []byte, off int64, gen uint64) (n, skipped int, err error) {
	return item.writeAtNoOverwriteSince(p, off, gen, nil)
}

// writeAtNoOverwriteSince is WriteAtNoOverwriteSince that also inserts the
// pieces it actually wrote into wrote (nil: don't collect).
func (item *CacheItem) writeAtNoOverwriteSince(p []byte, off int64, gen uint64, wrote *ranges.Ranges) (n, skipped int, err error) {
	if item.buf == nil {
		return len(p), 0, errors.New("cache file closed")
	}
	item.forgetMu.RLock()
	defer item.forgetMu.RUnlock()
	if item.forgetGen != gen {
		return 0, 0, errForgottenSinceFetch
	}
	return item.writeAtNoOverwriteLocked(p, off, wrote)
}

// lookupPadRanges returns the byte ranges within [off, end) of the item's
// file that the overlay records as dead or padded right now (see
// Cache.padRanges), or nil.
func (item *CacheItem) lookupPadRanges(off, end int64) [][2]int64 {
	c := item.cache
	if c == nil || item.entry == nil || end <= off {
		return nil
	}
	if c.padRanges != nil {
		return c.padRanges(item.entry, item.filename, off, end)
	}
	if c.manager == nil {
		return nil
	}
	return c.manager.OverlayPadRanges(item.entry, item.filename, off, end)
}

// markPads records which of the bytes a stream just wrote (wrote) were
// zero-fill: the parts the overlay records as dead or padded. A segment is
// recorded dead before its pad is served, so asking after the stream
// returns sees every pad it wrote. Only bytes still cached are marked: a
// forget that ran since the write already dropped what it covered, and a
// forget elsewhere in the file leaves this stream's other pads to mark.
// Returns the bytes marked.
func (item *CacheItem) markPads(wrote ranges.Ranges) int64 {
	if len(wrote) == 0 {
		return 0
	}
	first, last := wrote[0], wrote[len(wrote)-1]
	pads := item.lookupPadRanges(first.Pos, last.End())
	if len(pads) == 0 {
		return 0
	}
	item.forgetMu.RLock()
	defer item.forgetMu.RUnlock()
	var marked int64
	item.metaMu.Lock()
	for _, pr := range pads {
		for _, w := range wrote.Intersection(ranges.Range{Pos: pr[0], Size: pr[1] - pr[0]}) {
			for _, r := range item.info.Rs.Intersection(w) {
				if r.Size > 0 {
					item.info.Pads.Insert(r)
					marked += r.Size
				}
			}
		}
	}
	item.metaMu.Unlock()
	if marked > 0 {
		item.markMetadataDirty()
	}
	return marked
}

// PadRanges returns a copy of the item's pad marks.
func (item *CacheItem) PadRanges() ranges.Ranges {
	item.metaMu.RLock()
	defer item.metaMu.RUnlock()
	out := make(ranges.Ranges, len(item.info.Pads))
	copy(out, item.info.Pads)
	return out
}

// ForgetPads forgets every range marked as zero-fill (see markPads), as
// ForgetRange does, and drops the marks: a later read fetches those bytes
// again. Returns the bytes forgotten.
func (item *CacheItem) ForgetPads() int64 {
	if item.buf == nil {
		return 0
	}
	item.forgetMu.Lock()
	defer item.forgetMu.Unlock()
	item.metaMu.Lock()
	pads := item.info.Pads
	item.info.Pads = nil
	for _, r := range pads {
		item.info.Rs.Remove(r)
	}
	item.metaMu.Unlock()
	if len(pads) == 0 {
		return 0
	}
	item.forgetGen++
	for _, r := range pads {
		_ = item.buf.Discard(r.Pos, r.Size)
	}
	item.markMetadataDirty()
	return pads.Size()
}

// onBufferEvict is invoked by the buffer pool after it punches a hole behind
// the read head to keep the DFS cache under its disk limit. It drops the
// reclaimed range from the persisted metadata so a later reopen seeds
// InitialRanges with only what is actually still on disk — otherwise the
// reopened item would claim cached bytes that are now a hole and ReadAt would
// report a phantom missing range. The bytes are simply re-downloaded if the
// reader seeks back into the punched region.
func (item *CacheItem) onBufferEvict(off, length int64) {
	item.metaMu.Lock()
	item.info.Rs.Remove(ranges.Range{Pos: off, Size: length})
	item.info.Pads.Remove(ranges.Range{Pos: off, Size: length})
	item.metaMu.Unlock()
	item.markMetadataDirty()
}

// ForgetRange drops [off, off+length) from this item's tracked ranges and
// punches it from the backing buffer, so a subsequent read treats the range
// as missing and re-downloads (overwriting) it. Same mechanism as
// onBufferEvict, but caller-initiated for when the on-disk bytes are known
// stale rather than reclaimed - e.g. a PAR2 repair produced corrected bytes
// for a range a prior playback had zero-fill padded.
func (item *CacheItem) ForgetRange(off, length int64) {
	if item.buf == nil || length <= 0 {
		return
	}
	// Held across the tracker removal and the punch, so no write runs
	// between them or straddles them (see forgetMu).
	item.forgetMu.Lock()
	defer item.forgetMu.Unlock()
	item.forgetGen++
	item.metaMu.Lock()
	item.info.Rs.Remove(ranges.Range{Pos: off, Size: length})
	item.info.Pads.Remove(ranges.Range{Pos: off, Size: length})
	item.metaMu.Unlock()
	_ = item.buf.Discard(off, length)
	item.markMetadataDirty()
}

// forgetDiskRange drops [off, off+length) from filename's on-disk metadata
// sidecar under entryName, for an item that is NOT currently open (nothing
// in c.items - the common case, since items are closed after
// itemIdleTimeout while a PAR2 repair can run much later). A no-op if the
// sidecar is missing, unreadable, or already excludes the range. The data
// file is left as-is: the dropped range reads back as missing on the next
// open, so it is re-downloaded and overwritten.
func (c *Cache) forgetDiskRange(entryName, filename string, off, length int64) {
	if length <= 0 {
		return
	}
	metaPath := filepath.Join(c.config.CacheDir, entryName, filename+".json")
	var info ItemInfo
	if err := decodeJSONFile(metaPath, &info); err != nil {
		return
	}
	before, padsBefore := info.Rs.Size(), info.Pads.Size()
	info.Rs.Remove(ranges.Range{Pos: off, Size: length})
	info.Pads.Remove(ranges.Range{Pos: off, Size: length})
	if info.Rs.Size() == before && info.Pads.Size() == padsBefore {
		return
	}
	c.rewriteSidecar(metaPath, entryName, filename, info)
}

// forgetDiskPads is ForgetPads for an item that is not open: it drops the
// marked ranges and the marks from filename's sidecar under entryName.
// Returns the bytes forgotten; 0 when there is no sidecar or no mark.
func (c *Cache) forgetDiskPads(entryName, filename string) int64 {
	metaPath := filepath.Join(c.config.CacheDir, entryName, filename+".json")
	var info ItemInfo
	if err := decodeJSONFile(metaPath, &info); err != nil || len(info.Pads) == 0 {
		return 0
	}
	pads := info.Pads
	info.Pads = nil
	for _, r := range pads {
		info.Rs.Remove(r)
	}
	c.rewriteSidecar(metaPath, entryName, filename, info)
	return pads.Size()
}

// rewriteSidecar writes info to metaPath atomically (temp + rename),
// matching flushMetadata, so a concurrent scanDiskCandidates never sees a
// half-written sidecar.
func (c *Cache) rewriteSidecar(metaPath, entryName, filename string, info ItemInfo) {
	data, err := json.Marshal(info)
	if err != nil {
		return
	}
	tmpPath := metaPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		c.logger.Warn().Err(err).Str("entry", entryName).Str("file", filename).Msg("failed to rewrite cache metadata after a range-forget")
		return
	}
	if err := os.Rename(tmpPath, metaPath); err != nil {
		c.logger.Warn().Err(err).Str("entry", entryName).Str("file", filename).Msg("failed to rename cache metadata after a range-forget")
		_ = os.Remove(tmpPath)
	}
}

// HasRange returns true if entire range is on disk
func (item *CacheItem) HasRange(r ranges.Range) bool {
	item.metaMu.RLock()
	defer item.metaMu.RUnlock()
	return item.info.Rs.Present(r)
}

// ReadCachedRange fills p from [off, off+len(p)) directly from the local
// buffer/disk WITHOUT ever triggering a download - unlike ReadAtContext,
// which downloads whatever's missing first. Returns false (p left
// unmodified) if any byte in the range isn't already fully present; the
// caller must source those bytes some other way. Safe to call concurrently
// with normal reads/writes on this item - it neither advances the read
// head nor affects eviction.
func (item *CacheItem) ReadCachedRange(p []byte, off int64) bool {
	if item.buf == nil || len(p) == 0 {
		return false
	}
	if !item.HasRange(ranges.Range{Pos: off, Size: int64(len(p))}) {
		return false
	}
	n, err := item.buf.ReadAt(p, off)
	return err == nil && n == len(p)
}

// Coverage returns how many bytes of this item's file are currently cached
// (cached) against its total declared size (total), plus the item's last
// write time (modTime). ok=false when the size isn't known yet (a
// just-created item whose first write hasn't landed).
func (item *CacheItem) Coverage() (cached, total int64, modTime time.Time, ok bool) {
	item.metaMu.RLock()
	defer item.metaMu.RUnlock()
	if item.info.Size == 0 {
		return 0, 0, time.Time{}, false
	}
	return item.info.Rs.Size(), item.info.Size, item.info.ModTime, true
}

// FindMissing returns portion of r not yet downloaded
func (item *CacheItem) FindMissing(r ranges.Range) ranges.Range {
	item.metaMu.RLock()
	defer item.metaMu.RUnlock()

	// Clip to file size
	if r.End() > item.info.Size {
		r.Size = item.info.Size - r.Pos
	}
	if r.Size <= 0 {
		return ranges.Range{}
	}
	return item.info.Rs.FindMissing(r)
}

// Close closes the cache item and saves metadata. The underlying buffer's
// disk file is NOT removed (DFS persistence across runs is part of the
// design — the user expects re-opens of a previously-cached file to hit
// disk, not re-download).
func (item *CacheItem) Close() error {
	item.closeOnce.Do(func() {
		item.dlMu.Lock()
		dls := item.downloaders
		item.downloaders = nil
		item.dlMu.Unlock()

		if dls != nil {
			if err := dls.Close(nil); err != nil && item.closeErr == nil {
				item.closeErr = err
			}
		}

		// Put the buffer's RAM-only bytes on disk before the final metadata
		// write, which lists them as cached. The other way round, an exit
		// between the two leaves metadata that claims a hole.
		if item.buf != nil {
			if err := item.buf.Flush(); err != nil && !errors.Is(err, buffer.ErrClosed) {
				item.cache.logger.Warn().Err(err).Str("key", item.key).Msg("Could not write cached bytes to disk before saving cache metadata")
			}
		}

		item.stopMetaWriter()
		item.flushMetadata(true)

		// Deliberately do NOT nil item.buf: the field is read without
		// synchronization by ReadAtContext/WriteAtNoOverwrite, so nilling it
		// here was a data race (and a latent nil deref) against a straggler
		// read. Left set, a post-Close access gets buffer.ErrClosed instead.
		if item.buf != nil {
			if err := item.buf.Close(); err != nil && item.closeErr == nil {
				item.closeErr = err
			}
		}
	})
	return item.closeErr
}

// Helper functions

func buildCacheKey(entryName, filename string) string {
	// Create safe filesystem key
	return fmt.Sprintf("%s/%s", entryName, filename)
}

// decodeJSONFile stream-decodes a JSON file into v, avoiding the intermediate
// []byte slurp of os.ReadFile + json.Unmarshal. Keeps allocation proportional
// to the decoded object rather than 2× the file size.
func decodeJSONFile(path string, v any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := json.NewDecoder(f).Decode(v); err != nil && err != io.EOF {
		return err
	}
	return nil
}
