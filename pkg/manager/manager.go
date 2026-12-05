package manager

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/backup"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/hearsay"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/manager/virtualfolders"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/storage/migration"
	"github.com/sirrobot01/decypharr/pkg/strm"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/version"
	"golang.org/x/sync/singleflight"
)

// Manager handles unified torrent management - replaces wire.Store completely
type Manager struct {
	storage      *storage.Storage
	migrator     *migration.Migrator
	repair       *Repair
	par2Repair   *Par2Repair
	precache     *Precache
	clients      *xsync.Map[string, debrid.Client]
	arr          *arr.Storage
	logger       zerolog.Logger
	ready        chan struct{}
	readyOnce    sync.Once
	streamClient *http.Client

	// Migration jobs tracking
	migrationJobs   *xsync.Map[string, *storage.SwitcherJob]
	refreshInterval time.Duration

	config *config.Config

	// Processing workers
	scheduler    gocron.Scheduler
	cetScheduler gocron.Scheduler
	queue        *Queue

	// downloading
	refreshSG   singleflight.Group
	linkService *link.Service

	// repair
	fixer *Fixer
	ctx   context.Context

	// strm reconciler
	strm *strm.Reconciler

	virtualFoldersMu sync.RWMutex
	virtualFolders   *virtualfolders.Folders
	mountManager     MountManager

	startTime     time.Time
	usenetTimeout time.Duration

	rootInfo   *FileInfo
	entry      *EntryCache
	downloader *Downloader
	usenet     *usenet.Usenet

	// mountRefresh refreshes the mount after entry-store changes.
	mountRefresh *mountRefresher

	// internalToken is a random, in-memory, per-process credential the repair
	// sweep's ffprobe check presents to the WebDAV auth middleware instead of
	// the user's WebDAV password: that password is only ever stored as a
	// bcrypt hash, so there is no plaintext credential available to hand to an
	// external process. Regenerated (and any prior value invalidated) on
	// every restart; never persisted.
	internalToken string

	// probeTokens are the per-probe bearer tokens our own ffprobe checks
	// present on the internal WebDAV path (see probe_token.go).
	probeTokens probeTokenRegistry

	// arrLibraryMap records where each downloaded file was linked into the
	// library, so an Arr delete/upgrade webhook reporting only the renamed
	// library file name can still be traced back to its entry.
	arrLibraryMap *arrLibraryMap

	// plexReaper removes a title's stale ("Unavailable") Plex versions after
	// its file is replaced.
	plexReaper *PlexReaper

	// wantedSearch sends each Arr's scheduled "search all missing" (see
	// wanted_search.go).
	wantedSearch *WantedSearch

	// Debrid speed test results storage
	debridSpeedTestResults *xsync.Map[string, debridTypes.SpeedTestResult]

	// Active streams tracking
	activeStreams *xsync.Map[string, *ActiveStream]

	// streamedRepairs holds "nzbID:file" keys with a repairStreamedFailure
	// running; streamedRepaired, when one last acted - see
	// repairStreamedFailure.
	streamedRepairs  sync.Map
	streamedRepaired sync.Map

	// In-flight queue-processor dispatches, keyed by InfoHash, to prevent
	// duplicate goroutines from processing the same entry when the scheduler
	// re-fires before the previous pass has updated the queue row.
	processingEntries *xsync.Map[string, struct{}]

	// Finished downloads whose entry could not be written to the data
	// disk: they stay queued and are tried again after a back-off.
	entrySave entrySaveState

	// failMu makes failEntry's read of the queue row and its write one step.
	failMu sync.Mutex

	// Set when restoreActiveDownloadJobs has resubmitted the persisted queue.
	// Until then a Queued entry may still be waiting for its job.
	queueRestored atomic.Bool

	// Suppresses repeated provider submissions for the same torrent after an
	// Arr import/re-grab loop. The queue itself handles duplicates while an
	// entry is present; this gate covers the short window after Arr deletes it.
	torrentSubmissions *torrentSubmissionGate

	// Unified active-download queue for torrent and NZB imports.
	jobQueue  *JobQueue
	nzbSyncMu sync.Mutex

	downloadMu       sync.Mutex
	downloadTasks    sync.WaitGroup
	downloadsStopped bool
	cancelDownloads  context.CancelFunc

	// Notifications service
	Notifications *notifications.Service

	// Hearsay network participation; nil when disabled.
	hearsay *hearsay.Service

	// backup is the backup service; nil until one is installed, in which
	// case Backup returns the not-implemented service.
	backup atomic.Pointer[backupHolder]
	// backupSvc is the concrete service, for Start and Stop.
	backupSvc *backup.BackupService

	// padRangeCache holds each damaged file's pad byte ranges for
	// OverlayPadRanges, so a DFS stream doesn't decode the NZB per chunk.
	padRangeCache sync.Map // nzbID+"\x00"+file -> padRangeCacheEntry
}

// newStreamClient builds the client that reads file bytes from debrid
// download hosts. Those are public CDNs, so their certificates are always
// verified, whatever a debrid's tls_skip_verify says about its API.
func newStreamClient() *http.Client {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,  // Fast connection timeout
		KeepAlive: 30 * time.Second, // Keep connections alive
	}

	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			ClientSessionCache: tls.NewLRUClientSessionCache(200),
		},
		TLSHandshakeTimeout:    20 * time.Second,
		MaxIdleConns:           1000,
		MaxIdleConnsPerHost:    500,
		MaxConnsPerHost:        500,
		IdleConnTimeout:        120 * time.Second,
		DisableCompression:     false, // Enable compression for better multiplexing
		DialContext:            dialer.DialContext,
		Proxy:                  http.ProxyFromEnvironment,
		MaxResponseHeaderBytes: 1 << 20,  // 1MB header buffer for CDN responses
		WriteBufferSize:        32 << 10, // 32KB write buffer
		ReadBufferSize:         32 << 10, // 32KB read buffer
	}

	return &http.Client{
		Timeout:   0,
		Transport: transport,
	}
}

// New creates a new Manager instance. An error means the database could not
// be restored or opened, and nothing is left running.
func New() (*Manager, error) {
	cfg := config.Get()
	_logger := logger.New("manager")

	if err := backup.ApplyPendingRestore(config.GetMainPath()); err != nil {
		_logger.Error().Err(err).Msg("Failed to apply the pending database restore")
		return nil, fmt.Errorf("failed to apply pending database restore: %w", err)
	}

	strg, err := storage.NewStorage(filepath.Join(config.GetMainPath(), "db"))
	if err != nil {
		return nil, fmt.Errorf("failed to create manager storage: %w", err)
	}

	// Initialize debrid registry
	ctx := context.Background()

	streamClient := newStreamClient()

	usenetTimeout, err := utils.ParseDuration(cfg.Usenet.ProcessingTimeout)
	if err != nil {
		usenetTimeout = 10 * time.Minute
	}

	instance := &Manager{
		storage:                strg,
		clients:                xsync.NewMap[string, debrid.Client](),
		logger:                 _logger,
		migrationJobs:          xsync.NewMap[string, *storage.SwitcherJob](),
		config:                 cfg,
		arr:                    arr.NewStorage(),
		queue:                  newQueue(strg, cfg.RemoveStalledAfter),
		ctx:                    ctx,
		ready:                  make(chan struct{}),
		streamClient:           streamClient,
		usenetTimeout:          usenetTimeout,
		debridSpeedTestResults: xsync.NewMap[string, debridTypes.SpeedTestResult](),
		activeStreams:          xsync.NewMap[string, *ActiveStream](),
		processingEntries:      xsync.NewMap[string, struct{}](),
		internalToken:          generateInternalToken(),
		torrentSubmissions:     newTorrentSubmissionGate(torrentSubmissionDedupWindow),
	}

	if instance.internalToken == "" {
		// Defense-in-depth: generateInternalToken only returns "" on a
		// crypto/rand failure, which should never happen. If it does, the
		// sweep's ffprobe reads carry no bearer, webdav.Handler.isInternalBearer
		// never matches, and ContextForVerificationRead is never activated -
		// so dead segments get papered over by padding/PAR2 during the very
		// read meant to catch them. Fire loudly at startup rather than
		// degrade sweep accuracy silently.
		instance.logger.Warn().Msg("internal bearer token is empty; sweep ffprobe verification reads will not be identified as internal")
	}

	instance.init()

	// Create migrator
	return instance, nil
}

func (m *Manager) init() {
	m.downloadMu.Lock()
	m.ctx, m.cancelDownloads = context.WithCancel(context.Background())
	m.downloadsStopped = false
	m.downloadMu.Unlock()
	cfg := config.Get()
	scheduler, err := gocron.NewScheduler(gocron.WithLocation(time.Local), gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-manager")))
	if err != nil {
		scheduler, _ = gocron.NewScheduler(gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-manager")))
	}

	// Create CET scheduler for time-specific jobs
	cetLocation, err := time.LoadLocation("CET")
	if err != nil {
		cetLocation = time.UTC
	}
	cetScheduler, err := gocron.NewScheduler(gocron.WithLocation(cetLocation), gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-cet")))
	if err != nil {
		cetScheduler, _ = gocron.NewScheduler(gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-cet")))
	}

	m.config = cfg

	// Recreate queue with new config
	m.queue = newQueue(m.storage, cfg.RemoveStalledAfter)

	// Clear debrid clients so they get recreated with new config
	m.clients = xsync.NewMap[string, debrid.Client]()

	// Reset ready channel and syncTorrents.Once for the next start
	m.ready = make(chan struct{})
	m.readyOnce = sync.Once{}

	m.scheduler = scheduler
	m.cetScheduler = cetScheduler
	m.migrator = migration.New(m.storage)
	m.arrLibraryMap = newArrLibraryMap(m.logger)
	m.downloader = NewDownloadManager(m)

	// Initialize HTTP pool for streaming
	// Note: We can't create a single pool for all files because the LinkRefresh callback
	// needs torrent+filename context. Instead, manager.Stream will create a pool per request
	// and cache it. This is actually better because different files may have different
	// download links from different CDNs.

	refreshInterval, err := utils.ParseDuration(cfg.RefreshInterval)
	if err != nil {
		refreshInterval = 15 * time.Minute
	}
	m.refreshInterval = refreshInterval

	// initialize debrid clients
	m.initDebridClients()

	// Initialize usenet client
	m.initUsenet()

	// Initialize link service
	m.initLinkService()

	// Initialize virtual folders.
	m.initVirtualFolders()

	// Initialize fixer
	m.fixer = NewFixer(m)

	// Initialize strm reconciler
	m.strm = strm.NewReconciler(m.ctx, m.storage, func(ctx context.Context, entry *storage.Entry, filename string) (io.ReadCloser, error) {
		return m.OpenStreamUntracked(ctx, entry, filename, 0)
	}, m.logger)

	// Set mount paths
	m.setMountPaths()

	m.initEntryCache()

	// Initialize notifications service
	m.Notifications = notifications.New(&m.config.Notifications, m.logger)

	// Initialize Hearsay state and its default network participation.
	if hs, err := hearsay.New(m.config, m.logger); err != nil {
		m.logger.Warn().Err(err).Msg("Hearsay disabled: failed to initialize")
	} else {
		m.hearsay = hs
	}

	// Initialize repair service. It registers with the scheduler in StartWorker.
	m.repair = NewRepair(m)

	// Initialize the PAR2 repair worker and wire it as the overlay store's
	// repair-enqueue callback, so a padded segment (pkg/usenet/fs/reader)
	// queues a PAR2 pass without the reader/overlay packages needing to know
	// this worker exists. Gated by config.Repair.Par2RepairMode - see
	// Par2Repair.AutoEnqueue.
	m.par2Repair = NewPar2Repair(m, m.repair)
	if m.usenet != nil {
		m.usenet.SetOverlayRepairEnqueuer(m.par2Repair.AutoEnqueue)
		m.usenet.SetOverlayFailedNotifier(m.notifyOverlayFileFailed)
		m.usenet.SetOverlayViewerPadNotifier(m.onViewerPaddedFailedFile)
		m.usenet.SetOverlayDamageClearedNotifier(m.onOverlayDamageCleared)
	}

	// Initialize the read-ahead precache service (see precache.go). Depends
	// on par2Repair/usenet already being set above.
	m.precache = NewPrecache(m)

	// Plex stale-version reaper (see plex_reap.go), consulting one Arr per
	// distinct host so an Arr configured under two names is asked once.
	m.plexReaper = NewPlexReaper(m.arr.DistinctByHost)
	m.plexReaper.hold = m.PostRestoreHold

	// Scheduled per-Arr wanted search; registers its jobs in StartWorker.
	m.wantedSearch = NewWantedSearch(m.scheduler, m.arr.Get)

	// Backup jobs; registered in StartWorker.
	m.initBackup()

	// Initialize the unified active-download queue after all processors exist.
	m.initJobQueue()
}

func (m *Manager) initUsenet() {
	usenetClient, err := usenet.New()
	if err != nil {
		m.logger.Warn().Msg("Usenet client not configured")
		m.usenet = nil
		return
	}
	m.usenet = usenetClient
}

// initLinkService initializes the link service
func (m *Manager) initLinkService() {
	m.linkService = link.New(
		m.clients,
		m.refreshTorrent,
		m.ReinsertEntry,
		func(entry *storage.Entry) error { return m.AddOrUpdate(entry, nil) },
		m.streamClient,
		m.config.Retries,
		logger.New("link"),
	)
}

func (m *Manager) initJobQueue() {
	// A restart in the same process restores again: until it has, the
	// stalled sweep must not run on the previous start's flag.
	m.queueRestored.Store(false)
	m.jobQueue = NewJobQueue(m.ctx, m.config.MaxActiveDownloads, m.processJob)
	// Restore persisted active/queued downloads in the background. With large
	// queues this re-parses thousands of NZBs over the network, and running it
	// inline blocked manager construction — and therefore the HTTP server —
	// for 60-90 minutes on big libraries, during which every arr reported
	// "download client unavailable". Backgrounding lets the API serve and the
	// worker pool drain immediately while the restore catches up.
	m.startDownloadTask(func() {
		defer func() {
			if r := recover(); r != nil {
				m.logger.Error().Interface("panic", r).Msg("Recovered from panic while restoring active downloads")
			}
		}()
		defer m.queueRestored.Store(true)
		m.restoreActiveDownloadJobs()
	})
}

// startDownloadTask registers work before shutdown can wait for it.
// Once shutdown starts, queued entries stay in storage for the next start.
func (m *Manager) startDownloadTask(task func()) bool {
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	if m.downloadsStopped {
		return false
	}
	m.downloadTasks.Go(task)
	return true
}

func (m *Manager) processJob(ctx context.Context, job *Job) {
	if job == nil {
		return
	}

	var err error
	switch job.Type {
	case JobTypeTorrent:
		err = m.processTorrentJob(ctx, job)
	case JobTypeNZB:
		err = m.processNZBJob(ctx, job)
	default:
		err = fmt.Errorf("unknown job type: %s", job.Type)
	}

	if err != nil {
		if ctx.Err() != nil || errors.Is(err, errJobSettled) {
			return
		}
		if isTooManyActiveDownloads(err) {
			if job.Entry != nil {
				job.Entry.Status = debridTypes.TorrentStatusQueued
				_ = m.queue.Update(job.Entry)
			}
			m.jobQueue.Retry(job, 30*time.Second)
			return
		}
		m.logger.Error().Err(err).Str("job_id", job.ID).Str("type", string(job.Type)).Msg("Active download failed")
		if job.Entry != nil {
			_ = m.failEntry(job.Entry, err)
			// A failed import (commonly a body-dead re-grab rejected by the
			// parser) means this release is done and blocklisted. Release any
			// playback-repair cooldown for it so the next playback can trigger
			// the next candidate immediately instead of waiting out the timer.
			if m.repair != nil {
				m.repair.ClearPlaybackRepairCooldown(job.Entry.Name)
			}
		}
		return
	}

	// A new download keeps its worker slot until the entry leaves the
	// downloading state, which includes processAction's symlink and ffprobe
	// import check, so max_active_downloads also bounds how many import
	// verifications read at once. Restored entries get no such job (see
	// restoreActiveDownloadJobs).
	m.waitForDownloadCompletion(ctx, job.Entry)
}

func (m *Manager) waitForDownloadCompletion(ctx context.Context, entry *storage.Entry) {
	if entry == nil {
		return
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		current, err := m.queue.GetTorrent(entry.InfoHash)
		if err != nil || current.State != storage.EntryStateDownloading {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) migrate() {
	// Check if migration has already been done
	status, err := m.migrator.GetStatus()
	if err == nil && !status.Running && status.Completed > 0 {
		m.logger.Info().
			Int("completed", status.Completed).
			Msg("Migration already completed previously")
		return
	}

	// GetReader migration stats to see if there are cache files
	stats, err := m.migrator.GetStats()
	if err != nil {
		m.logger.Warn().Err(err).Msg("Failed to get migration stats")
		return
	}

	cacheFiles, ok := stats["cache_files"].(int)
	if !ok || cacheFiles == 0 {
		return
	}

	cacheTorrents, ok := stats["cache_torrents"].(int)
	if !ok {
		cacheTorrents = 0
	}

	m.logger.Info().
		Int("cache_files", cacheFiles).
		Int("unique_torrents", cacheTorrents).
		Msg("Found cache files, starting automatic migration...")

	// Start migration with backup
	if err := m.migrator.Start(); err != nil {
		m.logger.Error().Err(err).Msg("Failed to start automatic migration")
		return
	}

	m.logger.Info().Msg("Automatic migration started successfully")
}

// Start starts the manager and all its components
func (m *Manager) Start(ctx context.Context) error {
	m.startTime = time.Now()
	m.logger.Info().
		Str("version", version.GetInfo().String()).
		Str("mount_type", string(m.config.Mount.Type)).
		Str("notifications", fmt.Sprintf("%v", m.Notifications.IsEnabled())).
		Str("mount_path", m.config.Mount.MountPath).
		Msg("Starting manager")

	// run the migration process
	m.migrate()

	go func() {
		m.syncTorrents(ctx)
		// Sync NZBs
		if err := m.syncNZBs(ctx); err != nil {
			m.logger.Error().Err(err).Msg("Failed to perform initial NZB syncTorrents")
		}
		if fixNZB := os.Getenv("DECYPHARR_FIX_NZB_SIZES"); fixNZB == "1" {
			m.logger.Info().Msg("Starting NZB file size correction as requested by environment variable")
			m.fixNZBFileSizes(ctx)
		}
		// Converge the .strm export tree with config applied since last run.
		m.strm.SweepAsync("startup")
	}()

	// Start workers
	if err := m.StartWorker(ctx); err != nil {
		return fmt.Errorf("failed to start manager worker: %w", err)
	}

	// Start network participation when the operator opted in.
	if m.hearsay != nil {
		if err := m.hearsay.Start(ctx); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to start hearsay network participation")
		}
	}

	// Close ready channel once, safe for multiple calls
	m.readyOnce.Do(func() {
		close(m.ready)
	})

	// Start the mount manager if set
	// This also start thr mounting process
	if m.mountManager != nil {
		if err := m.mountManager.Start(ctx); err != nil {
			// If mount manager fails to start, we log the error but continue running the manager
			m.logger.Error().Err(err).Msg("Failed to start mount manager, continuing without mounting")
			return nil
		}
	}

	return nil
}

// cancelDownloadTasks stops new download tasks from starting and cancels the
// context the running ones (downloads and their imports) use.
func (m *Manager) cancelDownloadTasks() {
	m.downloadMu.Lock()
	m.downloadsStopped = true
	if m.cancelDownloads != nil {
		m.cancelDownloads()
	}
	m.downloadMu.Unlock()
}

// StopDownloads cancels downloads and imports, then waits up to timeout for
// their tasks to end. It must run before the HTTP server stops: an import's
// ffprobe check reads the file through this process's WebDAV, and with the
// server gone it fails with "connection refused" and the release is judged
// unreadable and blocklisted. Cancelled first, the check is inconclusive and
// the import is kept for the next start. Stop does the rest.
func (m *Manager) StopDownloads(timeout time.Duration) {
	m.cancelDownloadTasks()
	done := make(chan struct{})
	go func() {
		m.downloadTasks.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		m.logger.Warn().Dur("timeout", timeout).Msg("Downloads still running after cancel; stopping the server anyway")
	}
}

// Stop stops the manager and cleans up all resources
func (m *Manager) Stop() error {
	m.logger.Info().Msg("Stopping manager")
	m.cancelDownloadTasks()

	// Stop schedulers
	if m.scheduler != nil {
		if err := m.scheduler.Shutdown(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to shutdown scheduler")
		}
	}
	if m.cetScheduler != nil {
		if err := m.cetScheduler.Shutdown(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to shutdown CET scheduler")
		}
	}

	if m.jobQueue != nil {
		m.logger.Info().Msg("Closing active download queue")
		m.jobQueue.Close()
	}

	m.downloadTasks.Wait()

	// No library-change refresh may reach a mount that is being stopped.
	m.mountRefresh.stop()

	// Downloads have saved their final or resumable state.
	if m.mountManager != nil {
		m.logger.Info().Msg("Stopping mount manager")
		if err := m.mountManager.Stop(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to stop mount manager")
		}
	}

	// Stop the PAR2 repair worker before closing usenet - it makes NNTP
	// calls through m.usenet and must not be mid-fetch when the client closes.
	if m.par2Repair != nil {
		m.par2Repair.Stop()
	}

	// Stop the precache progress-poll loop before closing usenet, same
	// reason - it can call into usenet via readAhead.
	if m.precache != nil {
		m.precache.Stop()
	}

	if m.plexReaper != nil {
		m.plexReaper.Stop()
	}

	if m.wantedSearch != nil {
		m.wantedSearch.Stop()
	}

	if m.backupSvc != nil {
		m.backupSvc.Stop()
	}

	// Close usenet connection manager if active
	if m.usenet != nil {
		m.logger.Info().Msg("Closing usenet connections")
		if err := m.usenet.Close(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to close usenet")
		}
	}

	m.hearsay.Close()

	if m.repair != nil {
		m.repair.Stop()
	}

	// Close storage
	if m.storage != nil {
		m.logger.Info().Msg("Closing storage database")
		if err := m.storage.Close(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to close storage")
		}
	}

	m.logger.Info().Msg("Manager stopped successfully")
	return nil
}

// Reset resets the manager with the new configuration
// This is called after config changes (e.g., setup wizard) to apply new settings
func (m *Manager) Reset() error {
	m.logger.Info().Msg("Resetting manager with new configuration")

	// Stop resources before resetting
	if err := m.Stop(); err != nil {
		m.logger.Warn().Err(err).Msg("Failed to stop manager during reset")
	}

	// Reopen storage database (it was closed by Stop)
	if err := backup.ApplyPendingRestore(config.GetMainPath()); err != nil {
		m.logger.Error().Err(err).Msg("Failed to apply the pending database restore")
		return fmt.Errorf("failed to apply pending database restore: %w", err)
	}
	strg, err := storage.NewStorage(filepath.Join(config.GetMainPath(), "db"))
	if err != nil {
		return fmt.Errorf("failed to reopen storage after reset: %w", err)
	}
	m.storage = strg

	// Reload configuration
	m.init()
	m.logger.Info().Msg("Manager reset complete")
	return nil
}

func (m *Manager) GetStats() (map[string]any, error) {
	count, err := m.storage.Count()
	if err != nil {
		return nil, err
	}

	diskSize := m.storage.DiskSize()
	activeJobs := 0
	completedJobs := 0
	failedJobs := 0
	m.migrationJobs.Range(func(_ string, job *storage.SwitcherJob) bool {
		switch job.Status {
		case storage.SwitcherStatusPending, storage.SwitcherStatusInProgress:
			activeJobs++
		case storage.SwitcherStatusCompleted:
			completedJobs++
		case storage.SwitcherStatusFailed, storage.SwitcherStatusCancelled:
			failedJobs++
		}
		return true
	})

	return map[string]any{
		"total_torrents": count,
		"storage_stats":  map[string]any{"total_size": diskSize},
		"active_jobs":    activeJobs,
		"completed_jobs": completedJobs,
		"failed_jobs":    failedJobs,
	}, nil
}

func (m *Manager) IsReady() chan struct{} {
	return m.ready
}

func (m *Manager) Uptime() time.Duration {
	return time.Since(m.startTime)
}

func (m *Manager) StartTime() time.Time {
	return m.startTime
}

// InternalToken returns the process-lifetime bearer credential the WebDAV
// auth middleware accepts in place of the (unrecoverable, bcrypt-hashed)
// WebDAV password. Used by the repair sweep's ffprobe check to authenticate
// its own reads when WebDAV auth is enabled.
func (m *Manager) InternalToken() string {
	return m.internalToken
}

// generateInternalToken creates a random, per-process token. Never persisted;
// a fresh value is generated on every restart.
func generateInternalToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return ""
	}
	return hex.EncodeToString(b)
}

// CRUD operations

func (m *Manager) GetEntryItem(torrentName string) (*storage.EntryItem, error) {
	return m.storage.GetEntryItem(torrentName)
}

// EntryNameHasBackingEntry reports whether name still resolves to at least
// one live entry - i.e. whether an EntryHealth record for this name reflects
// something that actually still exists, rather than being orphaned.
//
// Checks more than "does an EntryItem exist for this name": removeFromEntryItem
// (the only place an entry's deletion updates the merged EntryItem view) reads
// then writes that record without any lock spanning the two, so two entries
// sharing a name deleted concurrently (the repair sweep's own worker pool, or the
// periodic torrent-refresh job, both delete entries in parallel) can lose an
// update and leave the EntryItem non-empty with file entries whose InfoHash
// no longer backs anything. A stale EntryItem alone would pass an "exists"
// check; checking that at least one of its files' InfoHash is still a real
// entry catches that case too.
func (m *Manager) EntryNameHasBackingEntry(name string) bool {
	item, err := m.storage.GetEntryItem(name)
	if err != nil || item == nil || len(item.Files) == 0 {
		return false
	}
	for _, f := range item.Files {
		if f == nil || f.InfoHash == "" {
			continue
		}
		if exists, err := m.storage.Exists(f.InfoHash); err == nil && exists {
			return true
		}
	}
	return false
}

func (m *Manager) GetEntryByName(torrentName, filename string) (*storage.Entry, error) {
	// First get entry
	entry, err := m.storage.GetEntryItem(torrentName)
	if err != nil {
		return nil, err
	}

	// Find the file in the entry
	file, err := entry.GetFile(filename)
	if err != nil {
		return nil, err
	}
	return m.GetEntry(file.InfoHash)
}

func (m *Manager) AddOrUpdate(entry *storage.Entry, callback func(t *storage.Entry)) error {
	entry.UpdatedAt = time.Now()
	if err := m.storage.AddOrUpdate(entry); err != nil {
		return err
	}
	// Keep .strm files derived state: any post-completion update (repair,
	// refresh, provider switch) re-syncs them. Cheap and idempotent.
	if entry.IsComplete {
		m.strm.SyncEntryAsync(entry)
	}
	if callback != nil {
		go callback(entry)
	}
	return nil
}

// GetEntry gets a torrent by name
func (m *Manager) GetEntry(infohash string) (*storage.Entry, error) {
	return m.storage.Get(infohash)
}

func (m *Manager) EntryExists(infohash string) (bool, error) {
	return m.storage.Exists(infohash)
}

func (m *Manager) GetTorrents(filter func(*storage.Entry) bool) ([]*storage.Entry, error) {
	// Use streaming to avoid loading all torrents into memory at once
	var torrents []*storage.Entry
	err := m.storage.ForEach(func(t *storage.Entry) error {
		if filter == nil || filter(t) {
			torrents = append(torrents, t)
		}
		return nil
	})
	return torrents, err
}

func (m *Manager) GetTorrentsCount() (int, error) {
	return m.storage.Count()
}

// DeleteEntry deletes a torrent by infohash
func (m *Manager) DeleteEntry(infohash string, removePlacements bool) error {
	if err := m.deleteEntry(infohash, removePlacements); err != nil {
		return err
	}
	// Refresh entry cache
	m.InvalidateEntryCache()
	go func() {
		if err := m.RefreshMount(); err != nil {
			m.logger.Error().Err(err).Msg("Mount refresh after entry deletion failed")
		}
	}()
	return nil
}

// deleteEntry is DeleteEntry without the entry cache and mount refresh, for
// callers deleting many entries that refresh once at the end.
func (m *Manager) deleteEntry(infohash string, removePlacements bool) error {
	torr, err := m.GetEntry(infohash)
	if err != nil {
		return err
	}
	// Delete active placements from debrid clients
	if removePlacements {
		go m.RemoveTorrentPlacements(torr)
	}

	// A usenet entry carries state m.storage.Delete knows nothing about: the
	// NZB/meta files on disk, and the overlay package's dead-segment/patch
	// record (pkg/usenet/overlay), both keyed by this exact infohash (=
	// nzbID). Every caller of DeleteEntry - supersession cleanup
	// (deleteSupersededEntry), a repair sweep's post-re-search finalize
	// (finalizeEntryRepair, which is also what a 430 playback repair's
	// RepairPlaybackFileNow drives via healBrokenEntry), and plain API
	// deletion - must reap this too, or the old, now-replaced entry's
	// overlay record lingers forever: it keeps showing as "damaged" in the
	// overlay management list, and any later action against it (e.g.
	// research) fails "no Arr owns entry" because the Arr has already moved
	// on to the re-grabbed replacement's (different) nzbID. Best-effort: a
	// failure here must never block deleting the entry record itself, since
	// from the user's perspective the entry is already gone either way.
	if torr.IsNZB() && m.par2Repair != nil {
		// A PAR2 pass for the entry would read the whole release, fail at
		// the patch write and record and notify that failure.
		m.par2Repair.CancelEntry(infohash)
	}
	if torr.IsNZB() && m.usenet != nil {
		if err := m.usenet.Delete(infohash); err != nil {
			m.logger.Debug().Err(err).Str("infohash", infohash).Msg("Failed to delete usenet/overlay state for entry")
		}
	}

	// Entry is gone for good - forget any library paths recorded for it.
	m.arrLibraryMap.removeEntry(torr.Name)

	if err := m.storage.Delete(infohash); err != nil {
		return err
	}
	// Its PAR2 backoff/terminal row: only a successful pass deleted one, so
	// every deleted entry with a failed pass left its row behind.
	if torr.IsNZB() {
		if err := m.storage.DeletePar2RepairState(infohash); err != nil {
			m.logger.Debug().Err(err).Str("infohash", infohash).Msg("Failed to delete PAR2 repair state for entry")
		}
	}
	m.strm.RemoveEntryAsync(torr)

	// Its DFS cache too. Before this only the stale-NZB sweep and the manual
	// reclaim routes freed it, so every re-grab left the old grab's cached
	// bytes behind. RemoveEntryCacheDir leaves the directory when a
	// same-name entry still claims it or a file in it is open; the sidecar's
	// InfoHash keeps a replacement from reading the old bytes either way.
	if torr.IsNZB() && m.repair != nil {
		if freed, ok := m.repair.RemoveEntryCache(torr); ok {
			m.logger.Debug().Str("entry", torr.Name).Str("infohash", infohash).Int64("bytes_freed", freed).
				Msg("Removed DFS cache dir for deleted entry")
		}
	}
	return nil
}

func (m *Manager) DeleteTorrents(infohashes []string, removeFromDebrid bool) error {
	for _, infohash := range infohashes {
		if err := m.DeleteEntry(infohash, removeFromDebrid); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) GetMigrationJob(jobID string) (*storage.SwitcherJob, error) {
	job, exists := m.migrationJobs.Load(jobID)
	if !exists {
		return nil, fmt.Errorf("migration job not found: %s", jobID)
	}
	return job, nil
}

// SubmitJob submits an import to the unified active-download queue.
func (m *Manager) SubmitJob(job *Job) error {
	if m.jobQueue == nil {
		return fmt.Errorf("active download queue not initialized")
	}
	return m.jobQueue.Submit(job)
}

// repairStreamedFailure starts the playback repair for a file that just went
// past the pad caps while someone streams it. A viewer's reads keep padding
// past the caps (see overlay.DecideForViewer), so no read fails and the
// DFS escalation that used to start this never fires: PAR2 if usable,
// otherwise a re-grab, whose delete waits for the stream to close (see
// Repair.deleteEntryWhenIdle).
func (m *Manager) repairStreamedFailure(nzoID, entryName, file string) {
	// This instance's lifetime and repair, read once: a restart builds new
	// ones on the same Manager, and this loop must end with the old.
	m.downloadMu.Lock()
	ctx, repair := m.ctx, m.repair
	m.downloadMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	if repair == nil || ctx.Err() != nil || !m.Streaming(nzoID, file) {
		return
	}
	// Once per file at a time: a viewer pads many segments of one failed
	// file, and each reports it.
	// And not again soon after it acted: the entry lingers until the stream
	// closes (see Repair.deleteEntryWhenIdle), and a second pass would only
	// re-queue PAR2 or re-grab the same file again once the cooldown lapsed.
	key := nzoID + ":" + file
	if at, ok := m.streamedRepaired.Load(key); ok && time.Since(at.(time.Time)) < streamedRepairQuiet {
		return
	}
	if _, running := m.streamedRepairs.LoadOrStore(key, struct{}{}); running {
		return
	}
	defer m.streamedRepairs.Delete(key)
	cfg := config.Get().Repair
	if !cfg.Enabled || !cfg.AutoRepair || !cfg.RepairOnPlaybackFailure {
		return
	}
	// A busy handler or the entry's cooldown is retried while the viewer is
	// still on the file: its padded reads no longer fail, so nothing else
	// would ask again.
	deadline := time.Now().Add(streamedFailureRetryFor)
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		out, err := repair.handleAutoDamage(attemptCtx, RepairSourcePlayback, entryName, file, 0)
		cancel()
		m.logger.Info().Err(err).Str("entry", entryName).Str("nzb_id", nzoID).Str("file", file).
			Bool("acted", out.acted).Bool("retry", out.retry).Str("reason", out.reason).
			Msg("Streamed file has damage past the pad caps; handed it to repair")
		if out.acted {
			m.streamedRepaired.Store(key, time.Now())
		}
		if err != nil || !out.retry || time.Now().After(deadline) {
			return
		}
		select {
		case <-ctx.Done():
			return // stopping: the next start's play asks afresh
		case <-time.After(streamedFailureRetryEvery):
		}
		if !m.Streaming(nzoID, file) {
			return // the next play fails the read and escalates as before
		}
	}
}

// How often, and for how long, repairStreamedFailure asks again after a
// retryable no-op.
var (
	streamedFailureRetryEvery = 30 * time.Second
	streamedFailureRetryFor   = 30 * time.Minute
)

// streamedRepairQuiet is how long repairStreamedFailure leaves a file alone
// after its repair acted.
const streamedRepairQuiet = 6 * time.Hour

// onViewerPaddedFailedFile runs repairStreamedFailure for a viewer padded
// past the caps. It covers a file that went failed before this viewer
// opened it - notifyOverlayFileFailed only hears the transition - whose
// failing read used to escalate on its own. Called with the overlay's lock
// held, so it only starts a goroutine; repairStreamedFailure dedupes.
func (m *Manager) onViewerPaddedFailedFile(nzoID, file string) {
	key := nzoID + ":" + file
	if _, running := m.streamedRepairs.Load(key); running {
		return
	}
	if at, ok := m.streamedRepaired.Load(key); ok && time.Since(at.(time.Time)) < streamedRepairQuiet {
		return
	}
	go func() {
		entryName := nzoID
		if entry, err := m.GetEntry(nzoID); err == nil && entry != nil {
			entryName = entry.Name
		}
		m.repairStreamedFailure(nzoID, entryName, file)
	}()
}

// notifyOverlayFileFailed is the overlay store's failed-verdict callback
// (see Usenet.SetOverlayFailedNotifier) - fired whenever a file's damage
// freshly exceeds the padding caps (or it isn't a paddable container). A
// release with PAR2 gets a pass (failedFilePar2); otherwise the file needs a
// re-grab rather than continuing to play degraded.
func (m *Manager) notifyOverlayFileFailed(nzoID, file string) {
	entryName := nzoID
	if entry, err := m.GetEntry(nzoID); err == nil && entry != nil {
		entryName = entry.Name
	}
	// Called with the overlay's lock held, and repair reads the overlay:
	// off this goroutine.
	go m.repairStreamedFailure(nzoID, entryName, file)
	go m.markHealthDirty(nzoID, "overlay_failed")
	go func() {
		par2 := m.failedFilePar2(nzoID, file)
		if m.Notifications == nil {
			return
		}
		msg := fmt.Sprintf("%q needs re-grab: %q has damage that playback padding cannot cover", entryName, file)
		if par2 {
			msg = fmt.Sprintf("%q: %q has damage that playback padding cannot cover; a PAR2 repair is queued", entryName, file)
		}
		m.Notifications.Notify(notifications.Event{
			Type:    config.EventOverlayFileFailed,
			Status:  "warning",
			Message: msg,
		})
	}()
}

// failedFilePar2 queues the PAR2 pass for a file whose damage just went
// past the pad caps (a dead article in its header region, say, fails the
// read instead of padding it). It is the pass a padded read queues, with
// the same gates (AutoEnqueue: par2_repair, par2_repair_mode, usable PAR2
// data). repair_on_playback_failure gates only the re-grab: when it lets
// repairStreamedFailure act, that route picks PAR2 itself when the release
// has it, so nothing is queued here. Reports whether a PAR2 pass is queued,
// running or about to be.
func (m *Manager) failedFilePar2(nzoID, file string) bool {
	p := m.par2Repair
	if p == nil {
		return false
	}
	cfg := config.Get().Repair
	if cfg.Enabled && cfg.AutoRepair && cfg.RepairOnPlaybackFailure && m.Streaming(nzoID, file) {
		usable, _ := p.par2Usable(nzoID)
		return usable
	}
	dead := 0
	if m.usenet != nil {
		if pending, err := m.usenet.OverlayPendingRepair(nzoID); err == nil {
			for _, segs := range pending {
				dead += len(segs)
			}
		}
	}
	return p.autoEnqueue(nzoID, dead)
}
