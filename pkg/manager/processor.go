package manager

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// AddNewTorrent submits a torrent to debrid before entering the active-download queue.
func (m *Manager) AddNewTorrent(ctx context.Context, importReq *ImportRequest) error {
	if importReq == nil || importReq.Magnet == nil {
		return fmt.Errorf("magnet is required")
	}
	if importReq.Arr == nil {
		return fmt.Errorf("arr is required")
	}

	// Only a missing row counts as gone: a store that cannot be read must not
	// turn repeated adds into repeated provider submissions.
	held := func() bool {
		_, err := m.queue.GetTorrent(importReq.Magnet.InfoHash)
		return !errors.Is(err, appendstore.ErrKeyNotFound)
	}
	return m.torrentSubmissions.Do(ctx, torrentSubmissionKey(importReq), held, func() error {
		// qBittorrent treats adding an existing hash as an idempotent success.
		// Check again inside the singleflight call so concurrent requests cannot
		// both pass the lookup and submit the same hash to a provider.
		if _, err := m.queue.GetTorrent(importReq.Magnet.InfoHash); err == nil {
			return nil
		}
		return m.addNewTorrent(ctx, importReq)
	})
}

func (m *Manager) addNewTorrent(ctx context.Context, importReq *ImportRequest) error {
	savePath, err := entrySavePath(importReq.DownloadFolder, importReq.Arr.Name)
	if err != nil {
		return err
	}
	debridTorrent, err := m.SendToDebrid(ctx, importReq)
	if err != nil {
		if isTooManyActiveDownloads(err) {
			m.logger.Warn().Msgf("Too many active downloads, marking as queued: %s", importReq.Magnet.Name)
			return m.queueTorrentRetry(importReq, savePath)
		}
		return fmt.Errorf("failed to submit torrent to debrid: %w", err)
	}

	torrent := newTorrentQueueEntry(importReq, savePath, debridTypes.TorrentStatusQueued)
	torrent.DownloadUncached = debridTorrent.DownloadUncached
	applyDebridTorrentToEntry(torrent, debridTorrent)

	if err := m.queue.Add(torrent); err != nil {
		return fmt.Errorf("failed to add torrent to queue: %w", err)
	}

	job := NewJob(JobTypeTorrent, importReq)
	job.ID = torrent.InfoHash
	job.Entry = torrent
	job.DebridTorrent = debridTorrent
	if err := m.SubmitJob(job); err != nil {
		_ = m.failEntry(torrent, err)
		return fmt.Errorf("failed to queue torrent: %w", err)
	}
	return nil
}

func (m *Manager) processTorrentJob(ctx context.Context, job *Job) error {
	if job == nil || job.Entry == nil {
		return fmt.Errorf("invalid torrent job")
	}
	if _, err := m.queue.GetTorrent(job.Entry.InfoHash); err != nil {
		return nil
	}
	if job.ResumeExisting {
		job.Entry.Status = debridTypes.TorrentStatusDownloading
		job.Entry.IsDownloading = false
		_ = m.queue.Update(job.Entry)
		m.processingEntries.Store(job.Entry.InfoHash, struct{}{})
		m.processQueuedTorrent(job.Entry)
		return nil
	}
	if job.DebridTorrent == nil {
		if job.Request == nil {
			return fmt.Errorf("torrent job has no request or processing payload")
		}
		debridTorrent, err := m.SendToDebrid(ctx, job.Request)
		if err != nil {
			return fmt.Errorf("failed to submit torrent to debrid: %w", err)
		}
		job.DebridTorrent = debridTorrent
	}

	job.Entry.Status = debridTypes.TorrentStatusDownloading
	job.Entry.DownloadUncached = job.DebridTorrent.DownloadUncached
	if job.Request != nil {
		job.Request.Status = "started"
	}
	m.processNewTorrent(job.Entry, job.DebridTorrent)
	return nil
}

func (m *Manager) queueTorrentRetry(importReq *ImportRequest, savePath string) error {
	torrent := newTorrentQueueEntry(importReq, savePath, debridTypes.TorrentStatusQueued)
	if err := m.queue.Add(torrent); err != nil {
		return fmt.Errorf("failed to add torrent to queue: %w", err)
	}

	importReq.Status = "queued"
	importReq.CompletedAt = time.Time{}
	importReq.Error = ""
	job := NewJob(JobTypeTorrent, importReq)
	job.ID = torrent.InfoHash
	job.Entry = torrent
	if err := m.SubmitJob(job); err != nil {
		_ = m.failEntry(torrent, err)
		return fmt.Errorf("failed to queue torrent: %w", err)
	}
	return nil
}

// entrySavePath is the folder a new entry is saved under: root joined with
// its category. The category must be empty (root itself) or one plain folder
// name, so it can never lead outside root.
func entrySavePath(root, category string) (string, error) {
	if category != "" && !utils.IsPathElement(category) {
		return "", fmt.Errorf("invalid category %q: it must be one folder name", category)
	}
	return filepath.Join(root, category), nil
}

// newTorrentQueueEntry builds the queue row for importReq; savePath comes
// from entrySavePath.
func newTorrentQueueEntry(importReq *ImportRequest, savePath string, status debridTypes.TorrentStatus) *storage.Entry {
	now := time.Now()
	torrent := &storage.Entry{
		InfoHash:         importReq.Magnet.InfoHash,
		Name:             torrentEntryName(importReq.Magnet.Name, importReq.Magnet.InfoHash),
		OriginalFilename: importReq.Magnet.Name,
		Protocol:         config.ProtocolTorrent,
		Size:             importReq.Magnet.Size,
		Bytes:            importReq.Magnet.Size,
		Magnet:           importReq.Magnet.Link,
		Category:         importReq.Arr.Name,
		SavePath:         savePath,
		Status:           status,
		State:            storage.EntryStateDownloading,
		Progress:         0,
		Action:           importReq.Action,
		CallbackURL:      importReq.CallBackUrl,
		SkipMultiSeason:  importReq.SkipMultiSeason,
		CreatedAt:        now,
		UpdatedAt:        now,
		AddedOn:          now,
		Providers:        make(map[string]*storage.ProviderEntry),
		Files:            make(map[string]*storage.File),
		Tags:             []string{},
	}
	torrent.ContentPath = torrent.DownloadPath()
	return torrent
}

// torrentEntryName is the name a torrent row is stored and foldered under:
// the magnet's dn, then the provider's name. Either can be empty, "." or
// ".." or hold a separator, and the name is joined onto the category folder
// (and removed with it on a delete), so such a name is cleaned to one path
// element, or replaced by the infohash when nothing is left. Other names are
// kept exactly.
func torrentEntryName(name, infoHash string) string {
	if name != "" && name != "." && name != ".." && !strings.ContainsAny(name, `/\`) {
		return name
	}
	return utils.PathElementName(name, infoHash)
}

func isTooManyActiveDownloads(err error) bool {
	customErr, ok := errors.AsType[*customerror.Error](err)
	return ok && customErr.Code == "too_many_active_downloads"
}

func (m *Manager) processQueuedEntries() {
	queueEntries := m.queue.ListFilter("", config.ProtocolAll, storage.EntryStateDownloading, nil, "", true)
	if len(queueEntries) == 0 {
		return
	}
	for _, entry := range queueEntries {
		// Parse only active downloading torrents
		if entry.State != storage.EntryStateDownloading {
			continue
		}
		if entry.Status == debridTypes.TorrentStatusQueued {
			continue
		}
		// Skip entries that are actively being downloading
		if entry.IsDownloading {
			continue
		}
		// A finished download whose entry save failed on the data disk
		// waits out its back-off before the save is tried again.
		if m.entrySave.waiting(entry.InfoHash, time.Now()) {
			continue
		}
		// Skip if a previous tick's goroutine hasn't finished yet for this hash.
		if _, loaded := m.processingEntries.LoadOrStore(entry.InfoHash, struct{}{}); loaded {
			continue
		}
		if entry.IsTorrent() {
			if entry.ActiveProvider != "" {
				if !m.startDownloadTask(func() { m.processQueuedTorrent(entry) }) {
					m.processingEntries.Delete(entry.InfoHash)
				}
			} else {
				m.processingEntries.Delete(entry.InfoHash)
			}
		} else if entry.IsNZB() {
			if !m.startDownloadTask(func() { m.processQueuedNZB(entry) }) {
				m.processingEntries.Delete(entry.InfoHash)
			}
		} else {
			m.processingEntries.Delete(entry.InfoHash)
		}
	}
}

func (m *Manager) processQueuedNZB(entry *storage.Entry) {
	defer m.processingEntries.Delete(entry.InfoHash)
	// Check if the nzb is already processed. Only header fields (status, file
	// list) are needed here; processNZB does not touch the segment map.
	metadata, err := m.usenet.GetNZBHeader(entry.InfoHash)
	if err != nil {
		m.logger.Error().Err(err).Str("name", entry.Name).Msg("Error getting NZB metadata")
		_ = m.failEntry(entry, err)
		return
	}
	if metadata == nil {
		m.logger.Error().Str("name", entry.Name).Msg("NZB metadata not found")
		_ = m.failEntry(entry, fmt.Errorf("nzb metadata not found"))
		return
	}
	switch metadata.Status {
	case usenet.NZBStatusFailed:
		m.logger.Error().Str("name", entry.Name).Msg("NZB processing failed")
		_ = m.failEntry(entry, fmt.Errorf("nzb processing failed"))
		return
	case usenet.NZBStatusParsing, usenet.NZBStatusDownloading:
		// Still processing, skip for now
		return
	case usenet.NZBStatusCompleted:
		if err := m.processNZB(m.ctx, entry, metadata); err != nil {
			m.logger.Error().Err(err).Str("name", entry.Name).Msg("Error processing queued NZB")
			_ = m.failEntry(entry, err)
			return
		}
	default:
		m.logger.Error().Str("name", entry.Name).Msgf("Unknown NZB status: %s", metadata.Status)
		_ = m.failEntry(entry, fmt.Errorf("unknown nzb status: %s", metadata.Status))
		return
	}
}

func (m *Manager) processQueuedTorrent(entry *storage.Entry) {
	defer m.processingEntries.Delete(entry.InfoHash)
	placement := entry.GetActiveProvider()
	if placement == nil {
		m.logger.Error().Str("name", entry.Name).Msg("No active placement found for queued entry")
		_ = m.failEntry(entry, fmt.Errorf("no active placement found"))
		return
	}

	client := m.ProviderClient(entry.ActiveProvider)
	if client == nil {
		m.logger.Error().Str("debrid", entry.ActiveProvider).Msg("Provider client not found")
		_ = m.failEntry(entry, fmt.Errorf("debrid client not found: %s", entry.ActiveProvider))
		return
	}

	magnet, err := utils.GetMagnetInfo(entry.Magnet, config.Get().AlwaysRmTrackerUrls)
	if err != nil {
		magnet = utils.ConstructMagnet(entry.InfoHash, entry.Name)
	}

	debridTorrent := &debridTypes.Torrent{
		Id:               placement.ID,
		InfoHash:         entry.InfoHash,
		Magnet:           magnet,
		Name:             magnet.Name,
		Size:             entry.Size,
		Files:            make(map[string]debridTypes.File),
		DownloadUncached: entry.DownloadUncached,
		Debrid:           entry.ActiveProvider,
	}

	ctx := m.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	dbT, err := client.CheckStatus(ctx, debridTorrent)
	if err != nil {
		// Only a complete answer ends the download: the provider no
		// longer has the torrent, or reports it failed. Anything else (an
		// outage, an unreadable answer, a stuck file selection, shutdown)
		// keeps the row downloading for the next pass. The provider's
		// copy is never deleted here: a long uncached download would lose
		// its progress.
		dead := dbT != nil && dbT.Status == debridTypes.TorrentStatusError
		if errors.Is(err, customerror.TorrentNotFoundError) || dead {
			m.logger.Error().Err(err).Str("name", entry.Name).Msg("Error checking status")
			_ = m.failEntry(entry, err)
			return
		}
		if ctx.Err() != nil {
			return
		}
		entry.ErrorCount++
		entry.LastError = err.Error()
		now := time.Now()
		entry.LastErrorTime = &now
		m.logger.Warn().Err(err).Str("name", entry.Name).Int("failed_polls", entry.ErrorCount).
			Msg("Status check failed; the download stays queued and is asked again")
		_ = m.queue.Update(entry)
		return
	}

	debridTorrent = dbT

	if debridTorrent == nil {
		m.logger.Error().Str("name", entry.Name).Msg("Provider entry not found")
		_ = m.failEntry(entry, fmt.Errorf("debrid entry not found"))
		return
	}

	if debridTorrent.Status == debridTypes.TorrentStatusError {
		m.logger.Error().
			Str("debrid", debridTorrent.Debrid).
			Str("name", debridTorrent.Name).
			Str("status", string(debridTorrent.Status)).
			Msg("Entry in error state")
		_ = m.failEntry(entry, fmt.Errorf("entry in error state on debrid: %s", debridTorrent.Debrid))
		return
	}

	// Update entry progress. remove_stalled_after counts from the last
	// change, so a slow download that still moves is never stalled.
	now := time.Now()
	progress := debridTorrent.Progress / 100.0
	if progress != entry.Progress || entry.LastProgressAt.IsZero() {
		entry.LastProgressAt = now
	}
	entry.Progress = progress
	entry.Speed = debridTorrent.Speed
	entry.Size = debridTorrent.GetSize()
	entry.Seeders = debridTorrent.Seeders
	entry.UpdatedAt = now

	// Update placement progress
	if placement := entry.GetActiveProvider(); placement != nil {
		placement.Progress = entry.Progress
	}

	// An uncached torrent was stored with the file list the provider gave
	// at submission, without links. Store the finished torrent's files and
	// links before the release is reported complete, so its first read
	// does not ask the provider to unrestrict an empty link.
	done := debridTorrent.Status == debridTypes.TorrentStatusDownloaded
	if done && len(debridTorrent.GetFiles()) > 0 {
		applyDebridTorrentToEntry(entry, debridTorrent)
	}

	_ = m.queue.Update(entry)
	if done {
		m.processAction(entry)
	}
}

func (m *Manager) processAction(entry *storage.Entry) {
	entry.Status = debridTypes.TorrentStatusDownloaded
	entry.UpdatedAt = time.Now()
	_ = m.queue.Update(entry)
	m.logger.Debug().
		Str("name", entry.Name).
		Str("action", string(entry.Action)).
		Msg("Download completed, processing action")

	// Merge with existing entry if same infohash already exists (e.g., same
	// torrent on a different provider). The queue entry only knows about the
	// provider it was queued for, so we need to preserve other placements.
	if existing, err := m.storage.Get(entry.InfoHash); err == nil && existing != nil {
		entry = storage.HandleExistingEntryMerge(existing, entry)
	}

	// Now add entry to the main storage
	if err := saveCompletedEntry(m, entry, func(t *storage.Entry) {
		m.InvalidateEntryCache()
		if err := m.RefreshMount(); err != nil {
			m.logger.Error().Err(err).Msg("Mount refresh failed")
		}
	}); err != nil {
		if isDataDiskWriteError(err) {
			err = customerror.WithClass(err, customerror.ClassLocal)
		}
		if customerror.ClassOf(err) == customerror.ClassLocal {
			// Our own state could not be written: the release is fine.
			// The job stays queued (never Failed, which the Arr would
			// blocklist) and the queue pass saves it again later.
			retryIn := m.entrySave.failed(entry.InfoHash, err, time.Now())
			m.logger.Error().Err(err).Str("name", entry.Name).Dur("retry_in", retryIn).
				Msg("Data disk full or not writable: the completed download stays queued and is saved again later")
			entry.IsDownloading = false
			_ = m.queue.Update(entry)
			return
		}
		m.logger.Error().Err(err).Str("name", entry.Name).Msg("Failed to persist completed download")
		_ = m.failEntry(entry, err)
		return
	}
	m.entrySave.saved(entry.InfoHash)
	err := m.downloader.download(entry)
	if err != nil {
		if errors.Is(err, context.Canceled) && m.ctx.Err() != nil {
			entry.IsDownloading = false
			if err := m.queue.Update(entry); err != nil {
				m.logger.Error().Err(err).Str("name", entry.Name).Msg("Failed to save interrupted download")
			}
			return
		}
		m.logger.Error().
			Err(err).
			Str("name", entry.Name).
			Msg("Error running post-download action")
		_ = m.failEntry(entry, err)
		return
	}
}

// processTorrent handles the complete torrent lifecycle
func (m *Manager) processNewTorrent(torrent *storage.Entry, debridTorrent *debridTypes.Torrent) {
	// Update status to submitting
	torrent.UpdatedAt = time.Now()
	applyDebridTorrentToEntry(torrent, debridTorrent)
	_ = m.queue.Update(torrent)

	if debridTorrent.Status != debridTypes.TorrentStatusDownloaded {
		m.logger.Info().
			Str("debrid", debridTorrent.Debrid).
			Str("name", debridTorrent.Name).
			Msg("Started downloading torrent")
		return
	}

	// Parse post-download action
	m.startDownloadTask(func() { m.processAction(torrent) })
}

func applyDebridTorrentToEntry(torrent *storage.Entry, debridTorrent *debridTypes.Torrent) {
	_ = torrent.AddTorrentProvider(debridTorrent)
	torrent.ActiveProvider = debridTorrent.Debrid
	torrent.Bytes = debridTorrent.GetSize()
	torrent.Size = debridTorrent.GetSize()
	torrent.Name = torrentEntryName(debridTorrent.Name, torrent.InfoHash)
	torrent.OriginalFilename = debridTorrent.OriginalFilename
	torrent.UpdatedAt = time.Now()

	for _, file := range debridTorrent.Files {
		tFile := &storage.File{
			Name:      file.Name,
			Size:      file.Size,
			ByteRange: file.ByteRange,
			Deleted:   file.Deleted,
			InfoHash:  torrent.InfoHash,
			AddedOn:   torrent.AddedOn,
		}
		torrent.Files[file.Name] = tFile
	}

	if debridTorrent.Status != debridTypes.TorrentStatusDownloaded {
		return
	}
	// The entry too: a cached release goes from add to import without a
	// status pass, and a row at 0% reads as a stalled download.
	torrent.Progress = 1.0
	if placement := torrent.GetActiveProvider(); placement != nil {
		now := time.Now()
		placement.DownloadedAt = &now
		placement.Progress = 1.0
	}
}

// SendToDebrid submits a magnet to debrid service(s) - replaces debrid.Parse
func (m *Manager) SendToDebrid(ctx context.Context, importRequest *ImportRequest) (*debridTypes.Torrent, error) {
	debridTorrent := &debridTypes.Torrent{
		InfoHash: importRequest.Magnet.InfoHash,
		Magnet:   importRequest.Magnet,
		Name:     importRequest.Magnet.Name,
		Size:     importRequest.Magnet.Size,
		Files:    make(map[string]debridTypes.File),
	}

	clients := m.FilterDebrid(func(c common.Client) bool {
		if importRequest.SelectedDebrid != "" && c.Config().Name != importRequest.SelectedDebrid {
			return false
		}
		return true
	})

	if len(clients) == 0 {
		return nil, fmt.Errorf("no debrid clients available")
	}

	errs := make([]error, 0, len(clients))

	for _, db := range clients {
		overrideDownloadUncached := false

		if importRequest.DownloadUncached != nil {
			overrideDownloadUncached = *importRequest.DownloadUncached
		} else {
			overrideDownloadUncached = db.Config().DownloadUncached
		}
		debridTorrent.DownloadUncached = overrideDownloadUncached

		decision := m.hearsay.EvaluateAdd(db.Config().Provider, debridTorrent.InfoHash)
		if !overrideDownloadUncached && decision.Reject() {
			m.hearsay.DiscardAdd(decision)
			errs = append(errs, fmt.Errorf("%s: %s recently proven not cached, skipping submit", db.Config().Name, debridTorrent.InfoHash))
			continue
		}
		_logger := db.Logger()
		_logger.Info().
			Str("Provider", db.Config().Name).
			Str("Arr", importRequest.Arr.Name).
			Str("Hash", debridTorrent.InfoHash).
			Str("Name", debridTorrent.Name).
			Str("Action", string(importRequest.Action)).
			Msg("Processing torrent")

		dbt, err := db.SubmitMagnet(debridTorrent)
		if err != nil || dbt == nil || dbt.Id == "" {
			if errors.Is(err, customerror.TorrentBlockedError) {
				m.hearsay.RecordAdd(decision, false)
			} else {
				m.hearsay.DiscardAdd(decision)
			}
			if err == nil {
				err = fmt.Errorf("%s returned an empty torrent after submission", db.Config().Name)
			}
			errs = append(errs, err)
			continue
		}
		_logger.Info().Str("id", dbt.Id).Msgf("Entry: %s submitted to %s", dbt.Name, db.Config().Name)

		torrent, err := db.CheckStatus(ctx, dbt)
		reported := errors.Is(err, customerror.TorrentNotCachedError)
		if reported {
			m.hearsay.RecordAdd(decision, false)
		}
		if err != nil && torrent != nil && torrent.Id != "" {
			// Delete the torrent if it was not downloaded
			go func(id string) {
				_ = db.DeleteTorrent(id)
			}(torrent.Id)
		}
		if err != nil {
			if !reported {
				m.hearsay.DiscardAdd(decision)
			}
			errs = append(errs, err)
			continue
		}
		if torrent == nil {
			m.hearsay.DiscardAdd(decision)
			errs = append(errs, fmt.Errorf("torrent %s returned nil after checking status", dbt.Name))
			continue
		}
		m.hearsay.RecordAdd(decision, torrent.Status == debridTypes.TorrentStatusDownloaded)
		return torrent, nil
	}
	if len(errs) == 0 {
		return nil, fmt.Errorf("failed to process torrent: no clients available")
	}
	joinedErrors := errors.Join(errs...)
	return nil, fmt.Errorf("failed to process torrent: %w", joinedErrors)
}

// saveCompletedEntry writes a finished download's entry to the main
// store. Tests replace it to make that one write fail.
var saveCompletedEntry = func(m *Manager, entry *storage.Entry, callback func(t *storage.Entry)) error {
	return m.AddOrUpdate(entry, callback)
}

// Back-off between tries to save a finished download's entry after the
// data disk refused the write. Kept short: the queue pass (30 s by
// default) sets the pace; this only stops a fast pass from hammering a
// full disk.
const (
	entrySaveRetryFirst = 5 * time.Second
	entrySaveRetryMax   = 20 * time.Second
)

// isDataDiskWriteError reports whether a store error is the disk refusing
// a write (full, over quota, file too large, or another I/O error on a
// store file), as opposed to an entry that cannot be encoded.
func isDataDiskWriteError(err error) bool {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EFBIG) || errors.Is(err, syscall.EDQUOT) {
		return true
	}
	_, ok := errors.AsType[*fs.PathError](err)
	return ok
}

type entrySaveRetry struct {
	next  time.Time
	delay time.Duration
}

// entrySaveState tracks finished downloads whose entry save failed on the
// data disk. The zero value is ready to use.
type entrySaveState struct {
	mu      sync.Mutex
	retry   map[string]entrySaveRetry
	since   time.Time // first failed save since the last good one; zero when none
	lastErr string
}

// failed records a failed save and returns the wait before the next try.
func (s *entrySaveState) failed(infoHash string, err error, now time.Time) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retry == nil {
		s.retry = make(map[string]entrySaveRetry)
	}
	for h, r := range s.retry {
		if now.Sub(r.next) > time.Hour { // the row went away meanwhile
			delete(s.retry, h)
		}
	}
	delay := entrySaveRetryFirst
	if r, ok := s.retry[infoHash]; ok {
		delay = min(2*r.delay, entrySaveRetryMax)
	}
	s.retry[infoHash] = entrySaveRetry{next: now.Add(delay), delay: delay}
	if s.since.IsZero() {
		s.since = now
	}
	s.lastErr = err.Error()
	return delay
}

// saved clears the back-off for infoHash and the disk-full flag: a write
// went through.
func (s *entrySaveState) saved(infoHash string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.retry, infoHash)
	s.since = time.Time{}
	s.lastErr = ""
}

// waiting reports whether infoHash's next save try is still in the future.
func (s *entrySaveState) waiting(infoHash string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.retry[infoHash]
	return ok && now.Before(r.next)
}

// DataDiskFull reports since when finished downloads could not be saved
// to the data disk, with the last write error; a zero time when the last
// save went through.
func (m *Manager) DataDiskFull() (since time.Time, lastErr string) {
	m.entrySave.mu.Lock()
	defer m.entrySave.mu.Unlock()
	return m.entrySave.since, m.entrySave.lastErr
}
