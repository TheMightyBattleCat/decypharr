package manager

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"golang.org/x/sync/singleflight"
)

const (
	torrentEntryCachePrefix = "torrent::"

	// mountRefreshDelay is how long a store change waits before the mount is
	// refreshed, so a burst of writes costs one refresh.
	mountRefreshDelay = 2 * time.Second
)

func (m *Manager) initEntryCache() {
	cache := NewEntryCache(m)
	m.entry = cache
	if m.storage == nil {
		return
	}
	refresh := &mountRefresher{refresh: func() {
		if m.mountManager == nil {
			return
		}
		if err := m.RefreshMount(); err != nil {
			m.logger.Warn().Err(err).Msg("Mount refresh after a library change failed")
		}
	}}
	m.mountRefresh = refresh
	m.storage.OnEntryChange(func() {
		cache.InvalidateAll()
		refresh.schedule()
	})
}

// mountRefresher runs refresh once, mountRefreshDelay after the first of a
// burst of schedule calls. Later calls do not push it back, so a long run of
// writes cannot postpone it for ever.
type mountRefresher struct {
	refresh func()

	mu      sync.Mutex
	timer   *time.Timer
	stopped bool
}

func (r *mountRefresher) schedule() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.timer != nil {
		return
	}
	r.timer = time.AfterFunc(mountRefreshDelay, func() {
		r.mu.Lock()
		r.timer = nil
		stopped := r.stopped
		r.mu.Unlock()
		if !stopped {
			r.refresh()
		}
	})
}

// stop cancels a pending refresh and ignores later schedule calls.
func (r *mountRefresher) stop() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = true
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
}

type EntryCacheItem struct {
	current  *FileInfo
	children []FileInfo
}

type EntryCache struct {
	manager    *Manager
	entries    *xsync.Map[string, EntryCacheItem]
	refreshing singleflight.Group
	generation atomic.Uint64
}

func NewEntryCache(manager *Manager) *EntryCache {
	return &EntryCache{
		manager: manager,
		entries: xsync.NewMap[string, EntryCacheItem](),
	}
}

func (e *EntryCache) Get(name string) (*FileInfo, []FileInfo) {
	// Relative-time views change as the clock advances even when library
	// metadata does not, so never retain their children in the entry cache.
	if !strings.HasPrefix(name, torrentEntryCachePrefix) && e.manager.virtualFoldersSnapshot().IsTimeSensitive(name) {
		return e.manager.getEntryChildren(name)
	}
	item, ok := e.entries.Load(name)
	if !ok {
		item = e.refreshEntry(name)
	}
	return item.current, item.children
}

func (e *EntryCache) refreshEntry(name string) EntryCacheItem {
	result, _, _ := e.refreshing.Do(name, func() (any, error) {
		return e._refreshEntry(name), nil
	})
	return result.(EntryCacheItem)
}

func (e *EntryCache) _refreshEntry(name string) EntryCacheItem {
	generation := e.generation.Load()
	if after, ok := strings.CutPrefix(name, torrentEntryCachePrefix); ok {
		// This is a torrent folder
		torrentName := after
		current, children := e.manager.getTorrentChildren(torrentName)
		item := EntryCacheItem{
			current:  current,
			children: children,
		}
		e.store(name, item, generation)
		return item
	}

	// This is a built-in, provider, or virtual folder.
	current, children := e.manager.getEntryChildren(name)
	item := EntryCacheItem{
		current:  current,
		children: children,
	}
	e.store(name, item, generation)
	return item
}

// store keeps item unless the cache was invalidated since generation was read.
// The check is repeated after the write: an invalidation can land between the
// first check and the write. refreshEntry's singleflight keeps a second refresh
// of the same name from storing meanwhile.
func (e *EntryCache) store(name string, item EntryCacheItem, generation uint64) {
	if e.generation.Load() != generation {
		return
	}
	e.entries.Store(name, item)
	if e.generation.Load() != generation {
		e.entries.Delete(name)
	}
}

// InvalidateAll clears cached entries. Reads rebuild them on demand.
func (e *EntryCache) InvalidateAll() {
	e.generation.Add(1)
	// Clear every group and torrent entry. This is deliberately independent of
	// the current config so renamed/removed virtual folders cannot survive in the
	// cache after a live update.
	e.entries.Clear()
}
