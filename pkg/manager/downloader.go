package manager

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	grab "github.com/cavaliergopher/grab/v3"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sourcegraph/conc/pool"
)

type Downloader struct {
	manager *Manager
	logger  zerolog.Logger

	// ffprobeImportOnce lazily builds ffprobeImportChecker at most once per
	// process, the first time an import actually needs it (Repair.FFProbeOnImport
	// is checked fresh on every call, so flipping the toggle on later still
	// works) - see importFFProbeChecker. This also means a "checker
	// unavailable" verdict (missing binary / WebDAV disabled) is remembered
	// for the rest of the process instead of re-warning on every import.
	ffprobeImportOnce    sync.Once
	ffprobeImportChecker *ffprobeChecker
}

const (
	symlinkMountWaitTimeout     = 30 * time.Minute
	symlinkScanInitialInterval  = 100 * time.Millisecond
	symlinkScanMaxInterval      = 2 * time.Second
	symlinkReadyTimeout         = 2 * time.Minute
	symlinkReadyInitialInterval = 200 * time.Millisecond
	symlinkReadyMaxInterval     = 2 * time.Second
	symlinkLogEveryAttempts     = 10
	symlinkLogSampleSize        = 8
	localDownloadMaxAttempts    = 4
	defaultFileDownloadWorkers  = 5

	// ffprobeImportMinSize: a video file at least this size is always
	// checked at import. A smaller one is checked only when it is at least
	// 1/importSmallFileShare of the entry's largest video (see
	// importChecksFile), so an SD episode is checked while a clip bundled
	// with a film is not.
	ffprobeImportMinSize = 100 * 1024 * 1024 // 100 MiB

	// importSmallFileShare: a video under ffprobeImportMinSize is part of the
	// release's content, and checked at import, when it is at least 1/4 of
	// the entry's largest video.
	importSmallFileShare = 4

	// ffprobeImportInconclusiveRetries bounds how many extra ffprobe passes a
	// single file gets while it keeps coming back ok-but-inconclusive (a
	// cold-read timeout, not a verdict). A small file that times out fast
	// clears or exhausts this quickly; for a large REMUX the entry budget
	// below is the real limiter and this rarely bites. 2 => up to 3 passes.
	ffprobeImportInconclusiveRetries = 2

	// ffprobeImportEntryBudget caps the total wall-clock the import gate
	// spends on ffprobe verification for one entry - across every qualifying
	// file, every pass, and every back-off wait combined. The gate runs on
	// the shared download-completion path, so this is a hard ceiling: once
	// it's exhausted the remaining files are admitted (entry flagged dirty
	// for the next sweep), never rejected. A season pack of REMUXes on a slow
	// backing store shares this one budget rather than multiplying it per
	// file. One inconclusive pass on a ~40 GB REMUX is roughly 4-11 min
	// (size-scaled metadata + size-scaled decode), so this fits ~2 passes of
	// the largest realistic file, or one shot each at several smaller ones.
	ffprobeImportEntryBudget = 20 * time.Minute
)

// ffprobeImportRetryBackoffs is the wait before each successive inconclusive
// ffprobe verification retry for one file (index 0 = wait after the first
// pass). It has ffprobeImportInconclusiveRetries entries; the last value
// repeats if that count is ever raised past the slice length.
var ffprobeImportRetryBackoffs = []time.Duration{30 * time.Second, 60 * time.Second}

type downloadLogMeta struct {
	requestHost     string
	finalHost       string
	requestRange    string
	contentRange    string
	responseProto   string
	contentEncoding string
	statusCode      int
	transferMode    string
	parts           int
}

// NewDownloadManager creates a new download manager
func NewDownloadManager(manager *Manager) *Downloader {
	return &Downloader{
		manager: manager,
		logger:  manager.logger.With().Str("component", "downloader").Logger(),
	}
}

func (d *Downloader) download(torrent *storage.Entry) error {
	if err := d.operationContext().Err(); err != nil {
		return err
	}
	// Mark as in-flight up front so the queue scheduler skips this entry while
	// we're iterating seasons / creating symlinks (processSymlink only flips
	// this flag after its own directory scan, which is too late for the parent
	// of a multi-season torrent).
	torrent.IsDownloading = true
	_ = d.manager.queue.Update(torrent)

	var (
		isMultiSeason bool
		seasons       []SeasonInfo
	)
	if !torrent.SkipMultiSeason {
		isMultiSeason, seasons = d.detectMultiSeason(torrent)
	}
	torrentMountPath := d.manager.GetTorrentMountPath(torrent)
	if isMultiSeason {
		seasonResults := convertToMultiSeason(torrent, seasons)
		passed := 0
		var seasonErr error
		for done, result := range seasonResults {
			// The Arr reads the pack's row only: move it as seasons finish.
			// A season that fails counts as finished.
			torrent.Progress = float64(done) / float64(len(seasonResults))
			_ = d.manager.queue.Update(torrent)
			if saved, err := d.manager.queue.GetTorrent(result.InfoHash); err == nil && saved.IsComplete {
				passed++
				continue
			}
			if err := d.manager.queue.Add(result); err != nil {
				d.logger.Error().Err(err).Msgf("Failed to save season torrent")
				seasonErr = cmp.Or(seasonErr, fmt.Errorf("%s: %w", result.Name, err))
				continue
			}
			if err := d.process(result, torrentMountPath); err != nil {
				if errors.Is(err, context.Canceled) && d.operationContext().Err() != nil {
					return err
				}
				d.markAsError(result, err)
				seasonErr = cmp.Or(seasonErr, fmt.Errorf("%s: %w", result.Name, err))
				continue
			}
			passed++
		}
		torrent.Progress = 1
		// The Arr sees only the pack's row. It fails only when every season
		// failed (the Arr then blocklists it and searches again); with one
		// season through, the pack completes so that season imports, and the
		// failed season's episodes stay missing for a later search.
		if passed == 0 {
			d.markAsError(torrent, fmt.Errorf("every season of the pack failed: %w", seasonErr))
			return nil
		}
		// Parent has been fanned out into season entries; mark it complete so
		// it leaves the downloading queue instead of getting re-processed.
		// Its files stay active (they are the seasons' files), so no import
		// gate runs here: each season's completion above already checked
		// them, and a second pass would ask Usenet about every file again.
		if err := d.completeSplitParent(torrent); err != nil {
			if errors.Is(err, context.Canceled) && d.operationContext().Err() != nil {
				return err
			}
			d.markAsError(torrent, err)
		}
		return nil
	}
	return d.process(torrent, torrentMountPath)
}

func (d *Downloader) process(entry *storage.Entry, mountPath string) error {
	switch entry.Action {
	case config.DownloadActionDownload:
		return d.processDownload(entry)
	case config.DownloadActionSymlink:
		return d.processSymlink(entry, mountPath)
	case config.DownloadActionNone:
		if err := d.completeEntry(entry); err != nil {
			return err
		}
		// An Arr's grab keeps its row as Completed, as with the other
		// actions: the Arr reads the end of the download from the client's
		// history (built from queue rows) and removes the row itself. A
		// download no Arr tracks (no category, such as a watched NZB) would
		// keep its row for ever, so it leaves the queue here.
		if entry.Category == "" {
			_ = d.manager.queue.Delete(entry.InfoHash, true, nil)
		}
		return nil
	default:
		return d.processSymlink(entry, mountPath)
	}
}

// completeEntry is the single choke point every action (symlink, download,
// none) and both protocols (torrent, NZB) funnel through once their
// files are in place and servable via WebDAV, right before the entry is
// reported complete to the Arr. That makes it the natural home for the
// import-time validation gates: they run here, before markAsCompleted /
// notifyCompleted, so a confirmed-broken file never gets reported done.
//
// importAvailabilityGate runs first: it catches genuinely missing segments
// directly (independent of padding), which is what a front-loaded-damage
// grab needs, since the ffprobe gate below reads through the same shared
// padding path real playback uses and can otherwise be fooled by a
// container whose only damage is a zero-filled hole. A non-nil error from
// it is only ever returned after the release has already been blocklisted
// and re-grabbed (see importAvailabilityGate's doc comment) - a probe that
// merely failed to run is not conclusive and is swallowed internally rather
// than surfaced here - so cleaning up here is always cleaning up a release
// that's been given up on, never one that just couldn't be checked.
//
// statImportGate runs next: a header-only STAT census over every segment of
// each qualifying video file, catching a confirmed-dead segment anywhere in
// the file - not just the fraction paddingImportGate's overlay record
// actually saw fetched during the streaming import. Inconclusive checks fail
// open; only a positive dead-segment finding rejects (and re-grabs).
//
// paddingImportGate runs last, independently of whether ffprobe passed,
// failed to run, or timed out: padding can land outside the windows ffprobe
// actually reads, so it's a separate, unconditional check on the overlay
// store's padded-segment count rather than something ffprobe's verdict can
// stand in for.
func (d *Downloader) completeEntry(entry *storage.Entry) error {
	if err := d.runImportGates(entry); err != nil {
		return err
	}
	return d.finishEntry(entry)
}

// completeSplitParent completes the parent of a multi-season split once its
// season entries have been processed. It is completeEntry without the import
// gates: the parent's files are its seasons' files, and each season's
// completion has already checked them. A second pass would ask Usenet about
// every segment again, and a rejection here would clean up and re-grab under
// the NZB ID every season shares. download completes the parent once at
// least one season passed and fails it when none did; the seasons carry
// their own error state.
func (d *Downloader) completeSplitParent(entry *storage.Entry) error {
	return d.finishEntry(entry)
}

// runImportGates runs the import gates in order (see completeEntry). A
// rejection has already cleaned up the import when it returns.
func (d *Downloader) runImportGates(entry *storage.Entry) error {
	if err := d.importAvailabilityGate(entry); err != nil {
		// By this point processSymlink/processDownload has
		// already created the symlink tree (or downloaded the file) and,
		// for symlink NZB entries, warmed the DFS cache for it. The
		// rejection path this error feeds into (processAction ->
		// entry.MarkAsError) only ever flips the entry's error state, so
		// without this both would be left behind as permanent orphans.
		d.cleanupRejectedImport(entry)
		return err
	}
	if err := d.statImportGate(entry); err != nil {
		// Same cleanup rationale as the gates around it: the symlink tree /
		// DFS cache / overlay dir are already on disk by now, and the
		// rejection path only flips the entry's error state.
		d.cleanupRejectedImport(entry)
		return err
	}
	if err := d.ffprobeImportGate(entry); err != nil {
		// By this point processSymlink/processDownload has
		// already created the symlink tree (or downloaded the file) and,
		// for symlink NZB entries, warmed the DFS cache for it. The
		// rejection path this error feeds into (processAction ->
		// entry.MarkAsError) only ever flips the entry's error state, so
		// without this both would be left behind as permanent orphans.
		d.cleanupRejectedImport(entry)
		return err
	}
	if err := d.paddingImportGate(entry); err != nil {
		// Same cleanup rationale as the gates above.
		d.cleanupRejectedImport(entry)
		return err
	}
	return nil
}

// finishEntry reports an entry complete once its import gates (if any) have
// passed.
func (d *Downloader) finishEntry(entry *storage.Entry) error {
	// The gates read under the manager's context and let an import through
	// when a check is cut short. A shutdown cancels that context, so a check
	// it cut short says nothing: stop here instead of reporting the import
	// done, and processAction keeps the entry to import and check again after
	// the restart.
	if err := d.operationContext().Err(); err != nil {
		return err
	}
	d.markAsCompleted(entry)
	d.manager.strm.SyncEntryAsync(entry)
	d.notifyCompleted(entry)
	d.triggerArrRefresh(entry)
	return nil
}

// cleanupRejectedImport removes the on-disk artifacts a confirmed-rejected
// import leaves behind - whether rejected by importAvailabilityGate
// (confirmed-missing segments), ffprobeImportGate (unplayable container), or
// paddingImportGate (padded/zero-filled segments):
// the symlink tree (or downloaded file) at entry.DownloadPath(), the DFS
// cache dir backing it (if one was warmed), and the overlay manifest dir for
// this infohash. A season split frees only its own files from the parent's
// cache folder (RemoveEntryCache). RemoveEntryCacheDir carries its own
// safety checks (DFS mode + a configured cache dir, resolved path contained
// within it, and no other live entry still sharing the folder name), so
// it's always safe to call here even when there's nothing to remove.
// OverlayDeleteEntry is an os.RemoveAll under a per-nzbID lock and no-ops
// cleanly when no overlay dir exists; the reap "still the live owner?"
// guard is deliberately skipped because the entry is confirmed broken and
// being discarded here.
func (d *Downloader) cleanupRejectedImport(entry *storage.Entry) {
	d.removeImportFolder(entry)

	nzbID := entryNZBID(entry)
	if freed, ok := d.manager.Repair().RemoveEntryCache(entry); ok {
		d.logger.Info().Str("entry", entry.Name).Int64("bytes_freed", freed).
			Msg("Import: removed DFS cache dir for rejected import")
	}

	if d.manager.usenet != nil && nzbID != entry.InfoHash {
		// A season split out of a multi-season NZB shares the NZB's overlay
		// with its sibling seasons: remove only this season's file records,
		// and never mark the whole nzbID rejected (that would stop the
		// siblings recording damage).
		for name := range entry.Files {
			removed, err := d.manager.usenet.OverlayDeleteFile(nzbID, name)
			if err != nil {
				d.logger.Warn().Err(err).Str("entry", entry.Name).Str("nzb_id", nzbID).Str("file", name).
					Msg("Import: failed to remove overlay record for rejected season import")
			} else if removed {
				d.logger.Info().Str("entry", entry.Name).Str("nzb_id", nzbID).Str("file", name).
					Msg("Import: removed overlay record for rejected season import")
			}
		}
		return
	}

	if d.manager.usenet != nil {
		// Mark the nzbID rejected before removing the overlay dir: a fetcher
		// goroutine still draining reads from an already-open DFS handle for
		// this entry would otherwise re-create the manifest via
		// RecordDead/Decide right after the RemoveAll below.
		d.manager.usenet.OverlayMarkRejected(entry.InfoHash)

		// OverlayDeleteEntry is an unconditional RemoveAll with no removed
		// signal of its own, so probe the manifest first to only log when
		// there was actually an overlay dir to reap (mirrors ReapOverlay).
		// OverlayManifest is non-nil even with no directory (a missing
		// manifest loads fresh), so ask about the directory itself.
		hadOverlay := d.manager.usenet.OverlayEntryExists(entry.InfoHash)
		if err := d.manager.usenet.OverlayDeleteEntry(entry.InfoHash); err != nil {
			d.logger.Warn().Err(err).Str("entry", entry.Name).Str("infohash", entry.InfoHash).
				Msg("Import: failed to remove overlay dir for rejected import")
		} else if hadOverlay {
			d.logger.Info().Str("entry", entry.Name).Str("infohash", entry.InfoHash).
				Msg("Import: removed overlay dir for rejected import")
		}
	}
}

// removeImportFolder removes the release folder of an import that has failed
// (the symlink tree or the downloaded files). A folder another download of
// the same name also uses stays, and only this entry's links are taken out.
func (d *Downloader) removeImportFolder(entry *storage.Entry) {
	if symlinkPath, err := entryRemovablePath(entry); err != nil {
		d.logger.Warn().Err(err).Str("entry", entry.Name).
			Msg("Import: not removing files for failed import")
	} else if sharers := d.manager.queue.downloadPathSharers(entry, symlinkPath, nil); len(sharers) > 0 {
		// Another grab of this release name imports into the same folder:
		// take only this grab's links out of it.
		removed := removeOwnLinks(entry, symlinkPath, sharers)
		d.logger.Info().Str("entry", entry.Name).Str("path", symlinkPath).Int("links_removed", removed).
			Str("kept_for", sharers[0].Name).Msg("Import: folder is used by another download of this name; removed only this import's links")
	} else if err := os.RemoveAll(symlinkPath); err != nil {
		d.logger.Warn().Err(err).Str("entry", entry.Name).Str("path", symlinkPath).
			Msg("Import: failed to remove files for failed import")
	} else {
		d.logger.Info().Str("entry", entry.Name).Str("path", symlinkPath).
			Msg("Import: removed files for failed import")
	}
}

// importFFProbeChecker returns the shared ffprobe checker for the import
// gate, building it at most once (see ffprobeImportOnce). Repair.FFProbeOnImport
// itself is still read fresh on every call so toggling it on later (without a
// restart) takes effect on the next import.
func (d *Downloader) importFFProbeChecker() *ffprobeChecker {
	cfg := config.Get()
	if !cfg.Repair.FFProbeOnImport {
		return nil
	}
	d.ffprobeImportOnce.Do(func() {
		d.ffprobeImportChecker = newImportFFProbeChecker(cfg, d.manager, d.logger)
	})
	return d.ffprobeImportChecker
}

// ffprobeImportGate validates a newly-completed download with ffprobe before
// it's reported to the Arr as done. A file confirmed broken (two consecutive
// ffprobe failures - see ffprobeChecker.checkConfirmed, the same retry-once
// policy the repair sweep uses) fails the import instead of completing it, so the
// existing "download failed" propagation blocklists the release and lets the
// Arr grab another candidate - the same path today's parse/download failures
// already take, no new rejection machinery.
//
// Deliberately conservative, because wrongly rejecting a good release here is
// worse than letting a bad file through to the repair sweep, which will still catch
// it: an inconclusive pass (cold-read timeout, cancelled context) is retried a
// few times within a per-entry wall-clock budget (ffprobeImportEntryBudget,
// shared across the entry's files) and, if it never resolves, the import
// proceeds anyway with the entry flagged dirty so the next sweep re-probes it;
// a missing ffprobe binary, one that cannot run, or disabled WebDAV lets it
// proceed (after one WARN, see importFFProbeChecker and
// ffprobeChecker.runnable); and any unexpected error from the gate itself is
// swallowed and logged rather than failing the import - this gate must never
// be the reason a good download breaks.
//
// Only checks structural health - container parses, a video stream exists, a
// sane duration - plus a category-based ceiling (6h for a Sonarr grab, 12h
// otherwise), since there's no Arr ContentFile mapping yet to compare a
// precise expected runtime against. That comparison remains the repair sweep's job,
// which runs after the Arr has already imported the file.
//
// The whole function is wrapped in a recover(): a panic here must never take
// down the download-completion path every torrent and NZB funnels through,
// so an unexpected bug in the gate degrades to "proceed without validation"
// exactly like a missing binary or a timeout would.
func (d *Downloader) ffprobeImportGate(entry *storage.Entry) (err error) {
	defer func() {
		if r := recover(); r != nil {
			d.logger.Warn().Interface("panic", r).Str("entry", entry.Name).
				Msg("Import: ffprobe gate panicked; proceeding without validation")
			err = nil
		}
	}()

	// Usenet only, like the other import gates. A torrent was hash-checked
	// by the debrid service, so probing it only adds reads through the mount;
	// and a fresh torrent's file can 404 on the WebDAV path the probe opens,
	// which rejected good downloads as unreadable.
	if entry.Protocol != config.ProtocolNZB {
		return nil
	}

	checker := d.importFFProbeChecker()
	if checker == nil {
		return nil
	}

	ctx := d.manager.ctx
	if ctx == nil {
		ctx = context.Background()
	}

	kind := storage.ArrKindOther
	if a := d.manager.arr.GetOrCreate(entry.Category); a != nil {
		kind = arrKindFromType(a.Type)
	}
	expected := expectedRuntime{ArrKind: kind}

	// One wall-clock budget for the whole entry: every file's verification
	// passes and back-off waits draw from it, so a slow backing store can
	// delay a season pack's import by at most ffprobeImportEntryBudget, not
	// that per file. Files reached after it's spent are admitted dirty.
	budgetCtx, cancelBudget := context.WithTimeout(ctx, ffprobeImportEntryBudget)
	defer cancelBudget()

	largest := largestVideoSize(entry)
	for _, file := range entry.GetActiveFiles() {
		if ctx.Err() != nil {
			// Cancellation (shutdown) is inconclusive, never a rejection.
			return nil
		}
		if !importChecksFile(file, largest) {
			continue
		}
		// The probe opens the file by this hash (the internal WebDAV path),
		// not by a folder name. A season split out of a multi-season pack
		// is not stored until markAsCompleted, but its files carry the
		// parent's NZB ID, and the parent is stored with them.
		infoHash := file.InfoHash
		if infoHash == "" {
			infoHash = entry.InfoHash
		}
		// Bytes is set per file so both the metadata and decode probe
		// timeouts scale for a large import.
		exp := expected
		exp.Bytes = file.Size

		ok, conclusive, reason := d.verifyImportFile(budgetCtx, checker, entry, file.Name, infoHash, exp)
		if !ok {
			d.logger.Warn().Str("entry", entry.Name).Str("file", file.Name).Str("reason", reason).
				Msg("Import: ffprobe confirmed broken; rejecting download")
			d.markDeadPostingOnDeadSegment(entry, reason)
			if rerr := d.manager.Repair().RegrabImportGrab(ctx, entry, file.Name, reason); rerr != nil {
				d.logger.Warn().Err(rerr).Str("entry", entry.Name).Str("file", file.Name).
					Msg("Import: failed to blocklist + re-search via Arr")
			}
			return fmt.Errorf("ffprobe import check: %s", reason)
		}
		if !conclusive {
			// Every pass timed out or was cut short - the file is neither
			// confirmed good nor confirmed broken. Admit it (a good download
			// must never be held back by a slow backing store) but flag the
			// entry so the next repair sweep actually re-probes it instead of
			// inheriting a "passed import" it never earned.
			d.logger.Warn().Str("entry", entry.Name).Str("file", file.Name).
				Dur("entry_budget", ffprobeImportEntryBudget).
				Msg("Import: ffprobe verification stayed inconclusive after retries; admitting and flagging entry for re-probe")
			if d.manager.storage != nil {
				d.manager.storage.MarkEntryDirty(entry.Name, entry.Protocol, "import_ffprobe_inconclusive")
			}
		}
	}
	return nil
}

// verifyImportFile runs the import-gate ffprobe verification for one file,
// retrying while the result comes back ok-but-inconclusive (a cold-read
// timeout rather than a verdict). It stops at the first conclusive result, a
// broken verdict, ffprobeImportInconclusiveRetries extra passes, or the
// caller's ctx expiring (the shared per-entry ffprobeImportEntryBudget) -
// whichever is first.
//
// A fresh dead-segment signal is registered per pass, so a confirmed 430 seen
// on any attempt forces the broken verdict with no further retries.
//
// ok=false is a genuine broken verdict (caller rejects + re-grabs). ok=true
// with conclusive=false means "admit but flag dirty": every pass ran out of
// time and nothing was actually verified.
func (d *Downloader) verifyImportFile(ctx context.Context, checker *ffprobeChecker, entry *storage.Entry, fileName, infoHash string, exp expectedRuntime) (ok, conclusive bool, reason string) {
	// One budget for the whole file, deliberately shared across every pass:
	// the point is to cap what this file can cost the gate in total, so a
	// runaway read cannot simply be repeated ffprobeImportInconclusiveRetries
	// times. Registered for the life of the verification so every range
	// request the probe issues meters against it.
	budget := verifyBudgetFor(exp.Bytes)
	registerVerifyBudget(infoHash, fileName, budget)
	defer unregisterVerifyBudget(infoHash, fileName, budget)

	cause := &unverifiedCause{}
	ctx = contextWithUnverifiedCause(ctx, cause)

	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return true, false, ""
		}

		// Each pass says why it ended unverified, not the one before.
		*cause = unverifiedCause{}
		sig := NewDeadSegmentSignal()
		registerDeadSignal(infoHash, fileName, sig)
		// Coverage is not used here: the import gate never stamps
		// DecodeVerifiedAt, it only keys on conclusive - which a bounded head
		// scan of an unseekable file does set, ending the retry loop for it.
		ok, reason, conclusive, _ = checker.checkConfirmed(ctx, infoHash, fileName, exp, false, sig, budget)
		unregisterDeadSignal(infoHash, fileName, sig)

		if !ok {
			return false, conclusive, reason
		}
		if conclusive || attempt >= ffprobeImportInconclusiveRetries {
			return true, conclusive, reason
		}
		// A spent budget is terminal for this file: cut, a retry would be
		// refused at its first read; exhausted by a bounded head scan that
		// reached no verdict, a retry would only pay for the same scan again.
		// Admit-and-flag-dirty now instead of sleeping out the backoffs to
		// reach the same answer.
		if budget.Exceeded() {
			budgetStats(d.logger.Debug().Str("entry", entry.Name).Str("file", fileName), budget).
				Msg("Import: ffprobe verification hit its read budget; admitting and flagging dirty")
			return true, false, ""
		}
		// A binary that cannot run gives the same answer on every pass
		// until its next recheck, a minute away: admit now.
		if checker.cannotRun.Load() {
			return true, false, ""
		}
		// Our own WebDAV refused the probe: waiting changes nothing.
		if cause.refused {
			return true, false, ""
		}
		// A news server gave no answer for part of the file (down, busy,
		// over its quota): the next minute is unlikely to change that.
		if sig.PartialSeen() {
			d.logger.Debug().Str("entry", entry.Name).Str("file", fileName).
				Msg("Import: ffprobe verification read got no answer from a news server for part of the file; admitting unverified now")
			return true, false, ""
		}

		backoff := ffprobeImportRetryBackoffs[min(attempt, len(ffprobeImportRetryBackoffs)-1)]
		d.logger.Debug().Str("entry", entry.Name).Str("file", fileName).
			Int("attempt", attempt+1).Dur("backoff", backoff).Str("cause", cause.get()).
			Msg("Import: ffprobe verification inconclusive (" + importInconclusiveLabel(cause.get()) + "); retrying before admitting")
		select {
		case <-ctx.Done():
			return true, false, ""
		case <-time.After(backoff):
		}
	}
}

// importInconclusiveLabel names, for the import gate's retry message, why a
// pass ended without a verdict. A read that failed twice is noted as
// unverifiedInconclusive (checkConfirmed); the binary that cannot run and
// the refused probe, noted the same way, never reach the retry.
func importInconclusiveLabel(reason string) string {
	switch reason {
	case unverifiedTimeout:
		return "cold-read timeout"
	case unverifiedInconclusive:
		return "read failed"
	default:
		return reason
	}
}

// markDeadPostingOnDeadSegment records an NZB entry's posted-articles identity
// in the usenet dead-posting negative cache when, and only when, the import
// gate's broken verdict was a confirmed dead segment (NNTP 430). An identical
// re-list - the same NZB content back under a fresh grab ID, which the Arr's
// own re-search can produce even after RegrabImportGrab blocklists the release
// - then rejects at parse for deadPostingTTL instead of re-parsing,
// re-STATting and re-ffprobing to the same verdict.
//
// Scoped deliberately tight: only ffprobeReasonDeadSegment (the fetcher
// actually saw a 430), never an unreadable/decode/timeout verdict, because a
// same-name repost with fresh message-IDs could be perfectly good and hashes
// differently anyway. NZB protocol only.
func (d *Downloader) markDeadPostingOnDeadSegment(entry *storage.Entry, reason string) {
	if reason != ffprobeReasonDeadSegment || entry.Protocol != config.ProtocolNZB || d.manager.usenet == nil {
		return
	}
	switch marked, err := d.manager.usenet.MarkPostingDeadByNZBID(entryNZBID(entry)); {
	case err != nil:
		d.logger.Debug().Err(err).Str("entry", entry.Name).
			Msg("Import: dead-segment verdict but the NZB header lookup failed; identical re-lists will not be short-circuited")
	case !marked:
		d.logger.Debug().Str("entry", entry.Name).
			Msg("Import: dead-segment verdict but the NZB record has no persisted ContentHash (predates hash persistence); identical re-lists will not be short-circuited")
	default:
		d.logger.Info().Str("entry", entry.Name).
			Msg("Import: dead segment confirmed; marked the NZB posting as dead so an identical re-grab rejects at parse")
	}
}

// entryNZBID returns the nzbID entry's usenet state is stored under: its NZB
// record, overlay manifest, dead-posting mark, handler claim and the Arr's
// download ID. That is entry.InfoHash for an ordinary NZB entry. A season
// entry split out of a multi-season NZB (convertToMultiSeason) gets a
// generated InfoHash while each of its files keeps the NZB's, so the files
// are asked; streaming already resolves a file that way (GetEntryByName).
func entryNZBID(entry *storage.Entry) string {
	if entry == nil {
		return ""
	}
	fallback := ""
	for _, f := range entry.Files {
		if f == nil || f.InfoHash == "" {
			continue
		}
		if f.InfoHash == entry.InfoHash {
			return entry.InfoHash
		}
		if fallback == "" || f.InfoHash < fallback {
			fallback = f.InfoHash
		}
	}
	if fallback != "" {
		return fallback
	}
	return entry.InfoHash
}

// fileNZBID is entryNZBID for one file of entry.
func fileNZBID(entry *storage.Entry, file *storage.File) string {
	if file != nil && file.InfoHash != "" {
		return file.InfoHash
	}
	return entryNZBID(entry)
}

func (d *Downloader) markAsCompleted(entry *storage.Entry) {
	// Mark as completed
	entry.MarkAsCompleted(entry.DownloadPath())
	// Persist completion to the canonical entry store, not just the queue -
	// queue.Update only ever touches the separate active-download bucket, so
	// without this an entry's IsComplete/IsDownloading never reach the record
	// everything else (Browse, stale-NZB classification, etc.) actually reads.
	if err := d.manager.AddOrUpdate(entry, nil); err != nil {
		d.logger.Warn().Err(err).Str("name", entry.Name).Msg("Failed to persist completed entry to main storage")
	}
	_ = d.manager.queue.Update(entry)
}

func (d *Downloader) notifyCompleted(entry *storage.Entry) {
	// Send notification
	msg := fmt.Sprintf("Download completed: %s [%s] -> %s", entry.Name, entry.Category, entry.DownloadPath())
	d.manager.Notifications.Notify(notifications.Event{
		Type:    config.EventDownloadComplete,
		Status:  "success",
		Entry:   entry,
		Message: msg,
	})
}

func (d *Downloader) triggerArrRefresh(entry *storage.Entry) {
	go func() {
		a := d.manager.arr.GetOrCreate(entry.Category)
		if a == nil || a.Host == "" || a.Token == "" {
			return
		}
		if err := a.Refresh(); err != nil {
			d.logger.Debug().
				Err(err).
				Str("arr", a.Name).
				Str("entry", entry.Name).
				Msg("Failed to trigger Arr refresh")
		}
	}()
}

func (d *Downloader) markAsError(entry *storage.Entry, err error) {
	d.logger.Error().Err(err).Str("name", entry.Name).Msg("Failed to process action")
	_ = d.manager.failEntry(entry, err)
}

// failEntry records entry as failed in the queue and sends download_failed.
// Every path that fails a download goes through it. Two paths can fail the
// same download (a queued-entry pass can read a failed NZB before its job
// has returned), so nothing is sent when the queue row already says failed.
// The error is the queue save's; the notification is sent either way.
//
// A local fault (customerror.ClassLocal) is no fault of the release, and a
// Failed row is what the Arr blocklists: failEntry leaves the row as it is
// and only logs. Only a caller whose own retry goes on sets that class.
func (m *Manager) failEntry(entry *storage.Entry, err error) error {
	if customerror.ClassOf(err) == customerror.ClassLocal {
		m.logger.Error().Err(err).Str("name", entry.Name).
			Msg("Download not marked failed: the fault is local, not the release's; it stays queued and is tried again")
		return nil
	}
	m.failMu.Lock()
	stored, getErr := m.queue.GetTorrent(entry.InfoHash)
	notified := getErr == nil && stored.State == storage.EntryStateError
	entry.MarkAsError(err)
	saveErr := m.queue.Update(entry)
	m.failMu.Unlock()

	if notified || m.Notifications == nil {
		return saveErr
	}
	m.Notifications.Notify(notifications.Event{
		Type:    config.EventDownloadFailed,
		Status:  "error",
		Entry:   entry,
		Message: fmt.Sprintf("Download failed: %s [%s] - %s", entry.Name, entry.Category, err.Error()),
		Error:   err,
	})
	return saveErr
}

// processSymlink creates symlinks for torrent files
func (d *Downloader) processSymlink(entry *storage.Entry, mountPath string) error {
	files := entry.GetActiveFiles()
	torrentSymlinkPath, err := entryDownloadPath(entry)
	if err != nil {
		return err
	}
	d.logger.Debug().Str("mount_path", mountPath).Msgf("Creating symlinks for %d files in %s", len(files), torrentSymlinkPath)

	// Create symlink directory
	err = os.MkdirAll(torrentSymlinkPath, os.ModePerm)
	if err != nil {
		return fmt.Errorf("failed to create directory: %s: %v", torrentSymlinkPath, err)
	}

	filePaths, err := d.createSymlinksWhenMountFilesAppear(entry, files, mountPath, torrentSymlinkPath)
	if err != nil {
		return err
	}

	entry.IsDownloading = true
	_ = d.manager.queue.Update(entry)

	if err := d.waitForSymlinkFilesReady(filePaths, symlinkReadyTimeout); err != nil {
		return err
	}

	// Warm the mount cache for the first few files so a subsequent import scan is fast
	// Usenet parsing/probing deliberately avoids the streaming read-ahead
	// setting. A large playback window can turn a small import probe into a
	// substantial background download and hold an active slot unnecessarily.
	if !entry.IsNZB() && !config.Get().SkipPreCache && len(filePaths) > 0 {
		probeFiles := filePaths
		if len(probeFiles) > MaxNZBPreCacheFiles {
			probeFiles = probeFiles[:MaxNZBPreCacheFiles]
		}
		d.logger.Debug().Int("files", len(probeFiles)).Msgf("Warming cache for %s", entry.Name)
		if err := d.manager.WarmFileCache(probeFiles); err != nil {
			d.logger.Error().Msgf("Failed to warm cache: %s", err)
		} else {
			d.logger.Debug().Str("entry", entry.Name).Msgf("Warmed cache for %d/%d files", len(probeFiles), len(filePaths))
		}
	}

	return d.completeEntry(entry)
}

func (d *Downloader) createSymlinksWhenMountFilesAppear(entry *storage.Entry, files []*storage.File, mountPath string, symlinkDir string) ([]string, error) {
	remainingFiles := make(map[string]*storage.File, len(files))
	for _, file := range files {
		remainingFiles[file.Name] = file
	}

	filePaths := make([]string, 0, len(remainingFiles))
	deadline := time.Now().Add(symlinkMountWaitTimeout)
	delay := symlinkScanInitialInterval
	attempt := 0
	var lastScanErr error
	var scanErr error

	var checkDirectory func(string) error
	checkDirectory = func(dirPath string) error {
		entries, err := os.ReadDir(dirPath)
		if err != nil {
			if scanErr == nil {
				scanErr = err
			}
			return nil
		}

		for _, item := range entries {
			entryName := item.Name()
			fullPath := filepath.Join(dirPath, entryName)

			if item.IsDir() {
				if err := checkDirectory(fullPath); err != nil {
					return err
				}
				continue
			}

			if file, exists := remainingFiles[entryName]; exists {
				fileSymlinkPath, err := d.entryFilePath(entry, symlinkDir, file.Name)
				if err != nil {
					return err
				}
				if err := os.Symlink(fullPath, fileSymlinkPath); err != nil && !os.IsExist(err) {
					return fmt.Errorf("failed to create symlink %s -> %s: %w", fileSymlinkPath, fullPath, err)
				}
				filePaths = append(filePaths, fileSymlinkPath)
				delete(remainingFiles, entryName)
				d.manager.arrLibraryMap.record(arrLibraryMapEntry{EntryName: entry.Name, FileName: file.Name, InfoHash: entry.InfoHash}, fileSymlinkPath, fullPath)
				d.logger.Info().Str("entry", entry.GetFolder()).Str(logger.FieldSubject, file.Name).
					Str(logger.FieldStatus, logger.StatusOK).Msg("File is ready")
				continue
			}
		}
		return nil
	}

	for len(remainingFiles) > 0 {
		attempt++
		scanErr = nil
		if err := checkDirectory(mountPath); err != nil {
			return nil, err
		}
		lastScanErr = scanErr
		if len(remainingFiles) == 0 {
			break
		}

		if time.Now().After(deadline) {
			pending := pendingMountFileNames(remainingFiles, symlinkLogSampleSize)
			if lastScanErr != nil {
				return nil, fmt.Errorf("timeout waiting for mount files: %d files still pending (%s): last scan error: %w", len(remainingFiles), strings.Join(pending, ", "), lastScanErr)
			}
			return nil, fmt.Errorf("timeout waiting for mount files: %d files still pending (%s)", len(remainingFiles), strings.Join(pending, ", "))
		}

		if shouldLogSymlinkWaitAttempt(attempt) {
			d.logger.Debug().
				Err(lastScanErr).
				Str("entry", entry.Name).
				Str("mount_path", mountPath).
				Int("pending", len(remainingFiles)).
				Strs("sample", pendingMountFileNames(remainingFiles, symlinkLogSampleSize)).
				Msg("Waiting for mount files before creating symlinks")
		}

		if err := d.sleepUntilNextSymlinkAttempt(delay, deadline); err != nil {
			return nil, err
		}
		delay = nextSymlinkBackoff(delay, symlinkScanMaxInterval)
	}

	return filePaths, nil
}

func (d *Downloader) waitForSymlinkFilesReady(filePaths []string, timeout time.Duration) error {
	if len(filePaths) == 0 {
		return nil
	}

	pending := make(map[string]error, len(filePaths))
	for _, path := range filePaths {
		pending[path] = nil
	}

	deadline := time.Now().Add(timeout)
	delay := symlinkReadyInitialInterval
	attempt := 0

	for len(pending) > 0 {
		attempt++
		for path := range pending {
			if err := verifySymlinkFileReady(path); err != nil {
				pending[path] = err
				continue
			}
			delete(pending, path)
		}
		if len(pending) == 0 {
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for symlink files to be ready: %d files still pending (%s)", len(pending), strings.Join(pendingSymlinkFileStatuses(pending, symlinkLogSampleSize), ", "))
		}

		if shouldLogSymlinkWaitAttempt(attempt) {
			d.logger.Debug().
				Int("pending", len(pending)).
				Strs("sample", pendingSymlinkFileStatuses(pending, symlinkLogSampleSize)).
				Msg("Waiting for symlink files to resolve")
		}

		if err := d.sleepUntilNextSymlinkAttempt(delay, deadline); err != nil {
			return err
		}
		delay = nextSymlinkBackoff(delay, symlinkReadyMaxInterval)
	}

	return nil
}

func verifySymlinkFileReady(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("symlink not available: %w", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return fmt.Errorf("path is not a symlink")
	}

	targetInfo, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("symlink target not available: %w", err)
	}
	if targetInfo.IsDir() {
		return fmt.Errorf("symlink target is a directory")
	}

	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("symlink target cannot be opened: %w", err)
	}
	return f.Close()
}

func (d *Downloader) sleepUntilNextSymlinkAttempt(delay time.Duration, deadline time.Time) error {
	if remaining := time.Until(deadline); remaining < delay {
		delay = remaining
	}
	if delay <= 0 {
		return nil
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	ctx := d.operationContext()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (d *Downloader) operationContext() context.Context {
	if d.manager != nil && d.manager.ctx != nil {
		return d.manager.ctx
	}
	return context.Background()
}

func nextSymlinkBackoff(current time.Duration, maxDelay time.Duration) time.Duration {
	current *= 2
	if current > maxDelay {
		return maxDelay
	}
	return current
}

func shouldLogSymlinkWaitAttempt(attempt int) bool {
	return attempt == 1 || attempt%symlinkLogEveryAttempts == 0
}

func pendingMountFileNames(files map[string]*storage.File, limit int) []string {
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	return limitedStringSample(names, limit)
}

func pendingSymlinkFileStatuses(files map[string]error, limit int) []string {
	paths := make([]string, 0, len(files))
	for path := range files {
		paths = append(paths, path)
	}
	sort.Strings(paths)

	statuses := make([]string, 0, len(paths))
	for _, path := range paths {
		err := files[path]
		status := path
		if err != nil {
			status = fmt.Sprintf("%s: %s", path, err.Error())
		}
		statuses = append(statuses, status)
	}
	return limitedStringSample(statuses, limit)
}

func limitedStringSample(values []string, limit int) []string {
	if limit <= 0 || len(values) <= limit {
		return values
	}

	sample := append([]string(nil), values[:limit]...)
	sample = append(sample, fmt.Sprintf("... %d more", len(values)-limit))
	return sample
}

// processDownload downloads all files for an entry with progress tracking
// For torrents: uses HTTP download from debrid
// For NZBs: uses parallel NNTP segment download
func (d *Downloader) processDownload(entry *storage.Entry) error {
	// Check if this is a usenet entry
	if entry.IsNZB() {
		return d.processUsenetDownload(entry)
	}
	return d.processTorrentDownload(entry)
}

// processTorrentDownload downloads files from debrid via HTTP
func (d *Downloader) processTorrentDownload(entry *storage.Entry) error {
	files := entry.GetActiveFiles()
	d.logger.Info().Msgf("Downloading %d files...", len(files))

	totalSize := int64(0)
	for _, file := range files {
		totalSize += file.Size
	}
	downloadedFolder, err := entryDownloadPath(entry)
	if err != nil {
		return err
	}
	entry.SizeDownloaded = 0
	entry.IsDownloading = true
	entry.Progress = 0

	var progressMu sync.Mutex
	progressCallback := func(downloaded int64, speed int64) {
		progressMu.Lock()
		defer progressMu.Unlock()

		entry.SizeDownloaded += downloaded
		entry.Speed = speed
		if totalSize > 0 {
			entry.Progress = float64(entry.SizeDownloaded) / float64(totalSize)
		}
		entry.UpdatedAt = time.Now()
		_ = d.manager.queue.Update(entry)
	}

	// Resolve download links before spawning goroutines
	type downloadTask struct {
		file *storage.File
		link string
	}
	var tasks []downloadTask
	var linkErrs []error
	for _, file := range files {
		if _, err := d.entryFilePath(entry, downloadedFolder, file.Name); err != nil {
			return err
		}
		downloadLink, err := d.manager.linkService.GetLink(context.Background(), entry, file.Name)
		if err != nil {
			d.logger.Error().Msgf("Failed to get download link for %s: %v", file.Name, err)
			linkErrs = append(linkErrs, fmt.Errorf("%s: %w", file.Name, err))
			continue
		}
		tasks = append(tasks, downloadTask{file: file, link: downloadLink.DownloadLink})
	}

	// A release is never completed with a file missing: the Arr would import
	// what is there and not learn of the rest.
	if len(linkErrs) > 0 {
		// An earlier run, cut by a shutdown, may have left files here.
		if _, err := os.Stat(downloadedFolder); err == nil {
			d.removeImportFolder(entry)
		}
		return fmt.Errorf("no download link for %d of %d files of %s: %w",
			len(linkErrs), len(files), entry.Name, errors.Join(linkErrs...))
	}
	if len(tasks) == 0 {
		return fmt.Errorf("no valid download links available for %s", entry.Name)
	}
	if err := os.MkdirAll(downloadedFolder, os.ModePerm); err != nil {
		return fmt.Errorf("failed to create download directory: %s: %v", downloadedFolder, err)
	}

	maxWorkers := defaultFileDownloadWorkers
	if d.manager.config != nil && d.manager.config.MaxActiveDownloads > 0 {
		maxWorkers = d.manager.config.MaxActiveDownloads
	}
	p := pool.New().WithErrors().WithFirstError().WithMaxGoroutines(maxWorkers)
	for _, task := range tasks {
		p.Go(func() error {
			dest := filepath.Join(downloadedFolder, task.file.Name) // checked above
			// A file gets its final name only once it is whole, so one kept
			// from before a restart is not fetched again.
			if fi, err := os.Lstat(dest); err == nil && fi.Mode().IsRegular() && fi.Size() == task.file.Size {
				progressCallback(fi.Size(), 0)
				return nil
			}
			if err := d.localDownloader(
				task.link,
				dest,
				task.file.ByteRange,
				progressCallback,
			); err != nil {
				d.logger.Error().Msgf("Failed to download %s: %v", task.file.Name, err)
				return err
			}
			d.logger.Info().Msgf("Downloaded %s", task.file.Name)
			return nil
		})
	}

	if err := p.Wait(); err != nil {
		// As for NZB downloads below: a failed release leaves nothing behind,
		// one cut short by a shutdown is kept.
		if !(errors.Is(err, context.Canceled) && d.operationContext().Err() != nil) {
			d.removeImportFolder(entry)
		}
		return fmt.Errorf("download failed: %w", err)
	}
	if err := d.completeEntry(entry); err != nil {
		return err
	}
	d.logger.Info().Msgf("Downloaded all files for %s", entry.Name)
	return nil
}

// entryFilePath joins a file name onto the release folder dir and refuses
// a name that would leave it ("..", "../x", or the folder itself). Names
// from inside an NZB are cleaned by the parser, but records stored before
// that, and names a debrid provider sends, reach here as they are; one
// such name would write or link over a sibling release's file.
func (d *Downloader) entryFilePath(entry *storage.Entry, dir, name string) (string, error) {
	dest := filepath.Join(dir, name)
	rel, err := filepath.Rel(dir, dest)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		d.logger.Error().Str("entry", entry.Name).Str(logger.FieldSubject, name).
			Msg("Refusing a file name that leaves the release folder")
		return "", fmt.Errorf("file name %q is not inside the release folder %q", name, dir)
	}
	return dest, nil
}

// processUsenetDownload downloads NZB files via parallel NNTP segment fetching
func (d *Downloader) processUsenetDownload(entry *storage.Entry) error {
	if d.manager.usenet == nil {
		return fmt.Errorf("usenet client not configured")
	}

	files := entry.GetActiveFiles()
	d.logger.Info().Msgf("Downloading %d NZB files via usenet...", len(files))

	downloadedFolder, err := entryDownloadPath(entry)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(downloadedFolder, os.ModePerm); err != nil {
		return fmt.Errorf("failed to create download directory: %s: %v", downloadedFolder, err)
	}
	for _, file := range files {
		if _, err := d.entryFilePath(entry, downloadedFolder, file.Name); err != nil {
			return err
		}
	}

	totalSize := int64(0)
	for _, file := range files {
		totalSize += file.Size
	}

	entry.SizeDownloaded = 0
	entry.Progress = 0
	entry.IsDownloading = true
	_ = d.manager.queue.Update(entry)

	var progressMu sync.Mutex
	// Track per-file progress so we can compute the global total across all files
	fileProgress := make(map[string]int64)

	p := pool.New().WithErrors().WithFirstError()
	for _, file := range files {
		p.Go(func() error {
			destPath := filepath.Join(downloadedFolder, file.Name) // checked above
			destFile, err := os.Create(destPath)
			if err != nil {
				return fmt.Errorf("failed to create file %s: %w", file.Name, err)
			}
			defer destFile.Close()

			progressCallback := func(downloaded int64, speed int64) {
				progressMu.Lock()
				defer progressMu.Unlock()

				prev := fileProgress[file.Name]
				fileProgress[file.Name] = downloaded
				entry.SizeDownloaded += downloaded - prev
				entry.Speed = speed
				if totalSize > 0 {
					entry.Progress = float64(entry.SizeDownloaded) / float64(totalSize)
				}
				entry.UpdatedAt = time.Now()
				_ = d.manager.queue.Update(entry)
			}

			if err := d.manager.usenet.Download(d.manager.ctx, fileNZBID(entry, file), file.Name, destFile, progressCallback); err != nil {
				_ = os.Remove(destPath)
				return fmt.Errorf("failed to download %s: %w", file.Name, err)
			}

			d.logger.Info().Msgf("Downloaded NZB file: %s", file.Name)
			return nil
		})
	}

	err = p.Wait()

	if err != nil {
		// The Arr sees a failed download and may never ask for its files to
		// be removed. A download cut short by a shutdown is kept (the same
		// test processAction uses to keep the job).
		if !(errors.Is(err, context.Canceled) && d.operationContext().Err() != nil) {
			d.removeImportFolder(entry)
		}
		return fmt.Errorf("NZB download failed: %w", err)
	}

	if err := d.completeEntry(entry); err != nil {
		return err
	}
	d.logger.Info().Msgf("Downloaded all NZB files for %s", entry.Name)
	return nil
}

func (d *Downloader) detectMultiSeason(torrent *storage.Entry) (bool, []SeasonInfo) {
	torrentName := torrent.Name
	files := torrent.GetActiveFiles()

	// Find all seasons present in the files
	seasonsFound := findAllSeasons(files)

	// Check if this is actually a multi-season torrent
	isMultiSeason := len(seasonsFound) > 1 || hasMultiSeasonIndicators(torrentName)

	if !isMultiSeason {
		return false, nil
	}

	// Group files by season
	seasonGroups := groupFilesBySeason(files, seasonsFound)

	// Create SeasonInfo objects with proper naming
	var seasons []SeasonInfo
	for seasonNum, seasonFiles := range seasonGroups {
		if len(seasonFiles) == 0 {
			continue
		}

		// Generate season-specific name preserving all metadata
		seasonName := replaceMultiSeasonPattern(torrentName, seasonNum)

		seasons = append(seasons, SeasonInfo{
			SeasonNumber: seasonNum,
			Files:        seasonFiles,
			InfoHash:     generateSeasonHash(torrent.InfoHash, seasonNum),
			Name:         seasonName,
		})
	}

	// Season order, so the pack's progress follows it.
	slices.SortFunc(seasons, func(a, b SeasonInfo) int { return cmp.Compare(a.SeasonNumber, b.SeasonNumber) })

	// Only convert to multi-season if multiple season entries were actually created
	if len(seasons) <= 1 {
		return false, nil
	}

	d.logger.Info().Msgf("Multi-season torrent detected with seasons: %v", getSortedSeasons(seasonsFound))

	return true, seasons
}

// localDownloader downloads a file with grab and retries transient failures.
// The bytes go to filename+".part", renamed to filename once the file is
// whole. Each attempt observes that same destination, allowing grab to resume
// from the partial file instead of restarting a large transfer after a CDN
// interruption. A failed download removes it; one cut short by a shutdown
// keeps it for the next start to resume.
func (d *Downloader) localDownloader(downloadURL, filename string, byterange *[2]int64, progressCallback func(int64, int64)) error {
	ctx := d.operationContext()
	delay := config.DefaultRetryDelay
	reported := int64(0)
	var lastErr error
	partName := filename + ".part"

	for attempt := 1; attempt <= localDownloadMaxAttempts; attempt++ {
		err := d.localDownloadAttempt(downloadURL, partName, byterange, func(completed, speed int64) {
			if progressCallback != nil && completed != reported {
				progressCallback(completed-reported, speed)
			}
			reported = completed
		})
		if err == nil {
			return os.Rename(partName, filename)
		}
		lastErr = err
		if attempt == localDownloadMaxAttempts || !isRetryableDownloadError(err) {
			break
		}

		d.logger.Warn().
			Err(err).
			Str("file", filepath.Base(filename)).
			Int("attempt", attempt).
			Msg("Local download interrupted, retrying from partial file")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		if delay *= 2; delay > config.DefaultRetryDelayMax {
			delay = config.DefaultRetryDelayMax
		}
	}

	if !(errors.Is(lastErr, context.Canceled) && ctx.Err() != nil) {
		_ = os.Remove(partName)
	}
	return fmt.Errorf("local download failed after retries: %w", lastErr)
}

func (d *Downloader) localDownloadAttempt(downloadURL, filename string, byterange *[2]int64, progressCallback func(int64, int64)) error {
	startTime := time.Now()
	requestedRange := "full"
	req, err := grab.NewRequest(filename, downloadURL)
	if err != nil {
		return err
	}
	req = req.WithContext(d.operationContext())
	req.BufferSize = 1 << 20
	req.HTTPRequest.Header.Set("User-Agent", "Decypharr[QBitTorrent]")
	req.HTTPRequest.Header.Set("Accept", "*/*")
	req.HTTPRequest.Header.Set("Accept-Encoding", "identity")

	if byterange != nil {
		requestedRange = fmt.Sprintf("bytes=%d-%d", byterange[0], byterange[1])
		req.NoResume = true
		req.HTTPRequest.Header.Set("Range", requestedRange)
	}

	client := grab.NewClient()
	client.BufferSize = 1 << 20
	client.HTTPClient = d.manager.streamClient

	resp := client.Do(req)
	if resp == nil {
		return fmt.Errorf("grab returned nil response for %s", downloadURL)
	}

	var lastReported int64
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	defer func() {
		var downloaded atomic.Int64
		downloaded.Store(resp.BytesComplete())
		meta := d.buildDownloadLogMeta(req.HTTPRequest, resp.HTTPResponse, requestedRange, "grab", 1)
		d.logDownloadCompletion(filename, startTime, &downloaded, meta)
	}()

	for {
		select {
		case <-t.C:
			current := resp.BytesComplete()
			speed := int64(resp.BytesPerSecond())
			if current != lastReported && progressCallback != nil {
				progressCallback(current, speed)
				lastReported = current
			}
		case <-resp.Done:
			if progressCallback != nil {
				final := resp.BytesComplete()
				if final != lastReported {
					progressCallback(final, int64(resp.BytesPerSecond()))
				}
			}
			if err := resp.Err(); err != nil {
				return err
			}
			return nil
		}
	}
}

func isRetryableDownloadError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if status, ok := errors.AsType[grab.StatusCodeError](err); ok {
		switch int(status) {
		case http.StatusRequestTimeout,
			http.StatusTooEarly,
			http.StatusTooManyRequests,
			http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	}
	if errors.Is(err, grab.ErrBadLength) ||
		errors.Is(err, grab.ErrBadChecksum) ||
		errors.Is(err, grab.ErrNoFilename) ||
		errors.Is(err, grab.ErrFileExists) {
		return false
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (d *Downloader) buildDownloadLogMeta(req *http.Request, resp *http.Response, requestedRange, transferMode string, parts int) downloadLogMeta {
	meta := downloadLogMeta{
		requestHost:     req.URL.Host,
		requestRange:    requestedRange,
		contentRange:    "none",
		contentEncoding: "identity",
		responseProto:   "unknown",
		statusCode:      0,
		transferMode:    transferMode,
		parts:           parts,
	}

	if resp == nil {
		return meta
	}

	if resp.Request != nil && resp.Request.URL != nil {
		meta.finalHost = resp.Request.URL.Host
	}
	meta.responseProto = resp.Proto
	if resp.TLS != nil && resp.TLS.NegotiatedProtocol != "" {
		meta.responseProto = fmt.Sprintf("%s (alpn=%s)", resp.Proto, resp.TLS.NegotiatedProtocol)
	}
	if contentRange := resp.Header.Get("Content-Range"); contentRange != "" {
		meta.contentRange = contentRange
	}
	if encoding := resp.Header.Get("Content-Encoding"); encoding != "" {
		meta.contentEncoding = encoding
	}
	meta.statusCode = resp.StatusCode
	return meta
}

func (d *Downloader) logDownloadCompletion(filename string, startTime time.Time, downloaded *atomic.Int64, meta downloadLogMeta) {
	bytesDownloaded := downloaded.Load()
	elapsed := time.Since(startTime)
	speedMBps := float64(0)
	if elapsed > 0 {
		speedMBps = float64(bytesDownloaded) / elapsed.Seconds() / (1024 * 1024)
	}

	d.logger.Info().
		Str("file", filepath.Base(filename)).
		Str("request_host", meta.requestHost).
		Str("final_host", meta.finalHost).
		Str("request_range", meta.requestRange).
		Str("content_range", meta.contentRange).
		Str("response_proto", meta.responseProto).
		Str("content_encoding", meta.contentEncoding).
		Str("transfer_mode", meta.transferMode).
		Int("parts", meta.parts).
		Int64("status", int64(meta.statusCode)).
		Int64("bytes", bytesDownloaded).
		Dur("duration", elapsed).
		Float64("speed_mbps", speedMBps).
		Msg("download transfer completed")
}
