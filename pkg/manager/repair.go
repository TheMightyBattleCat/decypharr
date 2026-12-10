// The repair service is the manager's health-checker. When enabled in config
// it registers a recurring sweep that probes only the entries that need
// probing (unhealthy, dirty, or stale) and persists per-entry health live
// during the run.
package manager

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// RepairStatus is the snapshot returned by the /api/repair/status endpoint.
type RepairStatus struct {
	Enabled             bool                         `json:"enabled"`
	NextRunAt           *time.Time                   `json:"next_run_at,omitempty"`
	ActiveRun           *storage.RepairRun           `json:"active_run,omitempty"`
	LastRun             *storage.RepairRun           `json:"last_run,omitempty"`
	HealthCounts        map[storage.HealthStatus]int `json:"health_counts"`
	DecodeVerifiedCount int                          `json:"decode_verified_count"`
	// DecodeVerifiedPartialCount is how many of DecodeVerifiedCount were
	// stamped from a bounded head scan rather than a spread over the file.
	DecodeVerifiedPartialCount int `json:"decode_verified_partial_count"`
	// UnverifiedCount is how many healthy entries have a file their last probe
	// could not verify (storage.EntryHealth.IsUnverified).
	UnverifiedCount int `json:"unverified_count"`
}

// RepairRunOptions are one-off options for a manually-started repair run.
// Nil fields inherit the persisted repair config.
type RepairRunOptions struct {
	IgnoreLastChecked bool
	AutoRepair        *bool
	UnrestrictLink    bool
	ProtocolScope     string

	// ForceDecodeVerification re-runs the expensive frame-decode verification
	// pass even when the entry's decode fingerprint still matches (i.e. it was
	// already decode-clean at that file set). Recheck-only: the scheduled
	// sweep never sets this - forcing a decode on every previously-verified
	// entry would be a multi-hour, whole-library bandwidth drain. The operator
	// opts in per targeted recheck when they suspect mid-file rot the cheap
	// STAT/demux checks can't see.
	ForceDecodeVerification bool

	// Recheck marks this run as an operator-initiated targeted recheck (a
	// single entry, or one Arr media id) rather than a sweep. It only changes
	// logging: the "decode already verified, skipping decode windows" line is
	// promoted from Debug to Info so it's visible against the handful of
	// entries a recheck touches (a sweep processes thousands and would flood).
	Recheck bool
}

type ClearRepairStateResult struct {
	Statuses []storage.HealthStatus `json:"statuses"`
	Cleared  int                    `json:"cleared"`
}

const (
	repairSchedulerTag     = "repair-sweep"
	repairStopSchedulerTag = "repair-sweep-stop"
	repairDefaultWorkers   = 5
	repairDefaultRecheck   = 7 * 24 * time.Hour
	// repairDefaultDecodeVerifyTTL bounds how long a passed decode
	// verification is trusted before probeEntry re-runs the decode windows
	// despite a matching content fingerprint - see EntryHealth.DecodeVerifiedAt.
	repairDefaultDecodeVerifyTTL = 30 * 24 * time.Hour
	repairHistoryRetained        = 100
	// At most this many files probed concurrently within a single entry. The
	// outer worker count comes from cfg.Repair.Workers.
	repairFilesPerEntry    = 2
	repairStopDrainTimeout = 30 * time.Second
	// repairStopFinalRepairTimeout bounds the Arr delete + re-search pass run
	// when StopSchedule fires and auto-repair is enabled.
	repairStopFinalRepairTimeout = 5 * time.Minute
	// playbackRepairCooldown is the minimum gap between playback-failure
	// repairs for the SAME entry, enforced manager-side so it survives the
	// CacheItem/Downloaders being recreated by a repair. It exists to collapse
	// a burst of concurrent reads (and the immediate re-read after a re-grab
	// recreates the item) into a single repair, NOT to rate-limit progress.
	//
	// Kept short on purpose: when a re-grabbed replacement is ALSO dead (common
	// for purged releases with several bad copies on the indexers), the user
	// re-pressing play should be able to kick the next attempt — which
	// blocklists this bad copy too and pulls the next candidate — without
	// waiting minutes. It only needs to outlast one re-grab + import-attempt
	// cycle so concurrent reads during that window don't stampede; ~90s covers
	// a typical import attempt while still letting a genuinely-still-broken file
	// advance to the next release quickly.
	playbackRepairCooldown = 2 * time.Minute
)

// Repair is the health-check / auto-repair service. One instance per Manager.
type Repair struct {
	manager   *Manager
	scheduler gocron.Scheduler
	logger    zerolog.Logger

	mu             sync.Mutex
	parentCtx      context.Context
	activeRunID    string
	cancelRun      context.CancelFunc
	scheduled      bool
	stopScheduled  bool
	activeStopFunc func() // called by the stop job for the active run
	runWG          sync.WaitGroup

	// idleDeletes holds the InfoHashes whose delete waits for a stream to
	// close - see deleteEntryWhenIdle.
	idleDeletes sync.Map

	// deleteEntryFn replaces Manager.DeleteEntry for deleteEntryWhenIdle in
	// tests; nil means the real one.
	deleteEntryFn func(hash string) error

	// probeFileFn replaces probeFile for a sweep's file probes in tests; nil
	// means the real one.
	probeFileFn func(ctx context.Context, c *candidate, name string, opts RepairRunOptions, skipDecode bool) fileResult

	// coldPar2Slot lets one sweep PAR2 pass that fetches from Usenet run at
	// a time (see coldSweepRepair).
	coldPar2Slot sync.Mutex

	// lastPlaybackRepair tracks, per entry name, when a playback-failure repair
	// was last kicked off. This lives on the manager (not the per-file
	// Downloaders) so the cooldown SURVIVES the file being deleted and
	// re-imported: a repair recreates the CacheItem — and with it a fresh
	// Downloaders whose own cooldown resets to zero — so without a
	// manager-level guard a still-dead re-grab would re-escalate instantly and
	// churn. Guarded by playbackRepairMu.
	playbackRepairMu   sync.Mutex
	lastPlaybackRepair map[string]time.Time

	// staleNZBProgress is a live snapshot of an in-progress stale-NZB
	// preview or cleanup pass, polled by the modal's progress endpoint. See
	// stale_nzb_progress.go.
	staleNZBProgress atomic.Pointer[StaleNZBProgress]

	// handlers coordinates the four auto-repair call sites (playback-failure
	// escalation, the repair sweep, the PAR2 worker, and manual repair-now)
	// so an entry already being handled by one is never double-queued or
	// double-re-grabbed by another. See repair_handler_registry.go and the
	// policy in repair_policy.go.
	handlers *repairHandlerRegistry

	// regrabGuard stops the automatic re-grab path from looping forever
	// across nzbIDs when every candidate release shares the same missing
	// articles (a posting dead at the source). See regrab_guard.go.
	regrabGuard *regrabGuard

	// postingID returns the posting identity of an entry's NZB (see
	// nzbPostingIdentity), "" when it can't be told. A field so tests can
	// stand in for the NZB store.
	postingID func(infoHash string) string

	// arrRefs caches the overlay orphan filter's Arr lookup
	// (BuildArrReferencedSet). Read only by the overlay path; see
	// arr_refs_cache.go.
	arrRefs *arrRefsCache

	// rechecks holds, per RecheckEntry run ID, a channel closed when that
	// recheck ends (see WaitRecheck). Entries are dropped
	// recheckDoneRetention after the end.
	rechecks sync.Map // map[string]chan struct{}
}

// NewRepair builds the repair service for the given manager. Call
// Repair.Start to register the recurring sweep with the scheduler.
func NewRepair(m *Manager) *Repair {
	r := &Repair{
		manager:     m,
		scheduler:   m.scheduler,
		logger:      logger.New("repair"),
		parentCtx:   context.Background(),
		handlers:    newRepairHandlerRegistry(defaultRepairHandlerTTL),
		regrabGuard: newRegrabGuard(),
		arrRefs:     newArrRefsCache(),
	}
	if m.storage != nil {
		r.regrabGuard.attach(m.storage, r.logger)
	}
	r.postingID = r.lookupPostingIdentity
	return r
}

func (r *Repair) cfg() config.RepairConfig { return config.Get().Repair }

func normalizeRepairProtocolScope(scope string) string {
	switch strings.ToLower(strings.TrimSpace(scope)) {
	case "all", "both":
		return "all"
	case string(config.ProtocolTorrent):
		return string(config.ProtocolTorrent)
	case string(config.ProtocolNZB):
		return string(config.ProtocolNZB)
	default:
		return ""
	}
}

func (r *Repair) effectiveProtocolScope(opts RepairRunOptions) string {
	if scope := normalizeRepairProtocolScope(opts.ProtocolScope); scope != "" {
		return scope
	}
	if r.cfg().SkipNZBRepair {
		return string(config.ProtocolTorrent)
	}
	return "all"
}

func repairProtocolMatches(scope string, protocol config.Protocol) bool {
	switch normalizeRepairProtocolScope(scope) {
	case "", "all":
		return true
	case string(config.ProtocolTorrent):
		return protocol == config.ProtocolTorrent
	case string(config.ProtocolNZB):
		return protocol == config.ProtocolNZB
	default:
		return true
	}
}

func (r *Repair) workers() int {
	if w := r.cfg().Workers; w > 0 {
		return w
	}
	return repairDefaultWorkers
}

func (r *Repair) recheckInterval() time.Duration {
	raw := r.cfg().RecheckInterval
	if raw == "" {
		return repairDefaultRecheck
	}
	d, err := utils.ParseDuration(raw)
	if err != nil || d <= 0 {
		return repairDefaultRecheck
	}
	return d
}

// decodeVerifyTTL bounds how long EntryHealth.DecodeVerifiedAt is trusted -
// see probeEntry's decodeStale check and RepairConfig.DecodeVerifyTTL's doc
// comment for why this exists.
func (r *Repair) decodeVerifyTTL() time.Duration {
	raw := r.cfg().DecodeVerifyTTL
	if raw == "" {
		return repairDefaultDecodeVerifyTTL
	}
	d, err := utils.ParseDuration(raw)
	if err != nil || d <= 0 {
		return repairDefaultDecodeVerifyTTL
	}
	return d
}

// Start registers the recurring sweep with the scheduler if repair is
// enabled. It also reconciles any orphaned state left by a previous process:
// runs marked running flip to cancelled; entries stuck on `repairing` revert
// to their previous status. Call it once per process - ApplyConfig is the
// live-config path, since reconciling would mark a live sweep as orphaned.
func (r *Repair) Start(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.parentCtx = ctx

	r.reconcileOrphans()
	// Deferred deletes finish whether or not the sweep is enabled.
	r.resumeIdleDeletes()

	return r.scheduleLocked()
}

// scheduleLocked (re)registers the sweep and stop-schedule jobs from the live
// config, leaving a running sweep alone. Both are registered or neither: a
// sweep without its stop schedule would never be stopped. Caller holds r.mu.
func (r *Repair) scheduleLocked() error {
	r.scheduler.RemoveByTags(repairSchedulerTag, repairStopSchedulerTag)
	r.scheduled = false
	r.stopScheduled = false

	cfg := r.cfg()
	if !cfg.Enabled {
		r.logger.Info().Msg("Repair disabled in config")
		return nil
	}
	if strings.TrimSpace(cfg.Schedule) == "" {
		return fmt.Errorf("repair enabled but schedule is empty")
	}

	jd, err := utils.ConvertToJobDef(cfg.Schedule)
	if err != nil {
		return fmt.Errorf("invalid repair schedule %q: %w", cfg.Schedule, err)
	}
	var stopJD gocron.JobDefinition
	stopSchedule := strings.TrimSpace(cfg.StopSchedule)
	if stopSchedule != "" {
		if stopJD, err = utils.ConvertToJobDef(stopSchedule); err != nil {
			return fmt.Errorf("invalid repair stop schedule %q: %w", stopSchedule, err)
		}
	}

	if _, err := r.scheduler.NewJob(jd,
		gocron.NewTask(func() {
			if _, err := r.runSweep(storage.RepairTriggerScheduled, RepairRunOptions{}); err != nil {
				r.logger.Warn().Err(err).Msg("Scheduled repair sweep skipped")
			}
		}),
		gocron.WithTags(repairSchedulerTag),
	); err != nil {
		return fmt.Errorf("failed to register repair sweep: %w", err)
	}
	r.scheduled = true
	r.logger.Info().Str("schedule", cfg.Schedule).Msg("Repair sweep scheduled")

	if stopSchedule != "" {
		if _, err := r.scheduler.NewJob(stopJD,
			gocron.NewTask(func() {
				r.stopActiveRepairSweep()
			}),
			gocron.WithTags(repairStopSchedulerTag),
		); err != nil {
			// A zero interval parses, and is refused only here.
			r.scheduler.RemoveByTags(repairSchedulerTag)
			r.scheduled = false
			return fmt.Errorf("failed to register repair stop schedule %q: %w", stopSchedule, err)
		}
		r.stopScheduled = true
		r.logger.Info().Str("stop_schedule", stopSchedule).Msg("Repair sweep stop schedule registered")
	}
	return nil
}

// Stop cancels any running sweep and unregisters the scheduled job. It blocks
// until the sweep goroutine exits (bounded by repairStopDrainTimeout) so
// in-flight saves don't race with storage.Close.
func (r *Repair) Stop() {
	r.mu.Lock()
	cancel := r.cancelRun
	r.cancelRun = nil
	r.activeRunID = ""
	r.activeStopFunc = nil
	if r.scheduled {
		r.scheduler.RemoveByTags(repairSchedulerTag)
		r.scheduled = false
	}
	if r.stopScheduled {
		r.scheduler.RemoveByTags(repairStopSchedulerTag)
		r.stopScheduled = false
	}
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}

	done := make(chan struct{})
	go func() {
		r.runWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(repairStopDrainTimeout):
		r.logger.Warn().Dur("timeout", repairStopDrainTimeout).Msg("Repair: drain timed out")
	}
}

// ApplyConfig reconciles the scheduler with the latest repair config. Called
// after every settings save (the general Settings form and the Repair page).
// It only reschedules: a sweep already running keeps running, unless the save
// turned Repair off.
func (r *Repair) ApplyConfig() error {
	if r.manager.usenet != nil {
		// Padding caps (PadMaxRunSegments/PadMaxTotalSegments/PadMaxByteRatio)
		// live on the overlay store, not the scheduler - refresh them here so
		// a saved change applies without a restart, same as everything else
		// ApplyConfig reconciles.
		r.manager.usenet.ApplyOverlayPolicy()
	}
	r.mu.Lock()
	wasScheduled := r.scheduled
	err := r.scheduleLocked()
	turnedOff := wasScheduled && !r.cfg().Enabled
	r.mu.Unlock()
	if turnedOff {
		if stopErr := r.stopRun("repair turned off"); stopErr == nil {
			r.logger.Info().Msg("Repair turned off; stopped the running sweep")
		}
	}
	return err
}

// RunNow triggers a manual sweep. Returns the new run ID.
func (r *Repair) RunNow(opts RepairRunOptions) (string, error) {
	return r.runSweep(storage.RepairTriggerManual, opts)
}

// ClearStates clears persisted repair-health state for selected statuses. It
// does not touch files, Arrs, debrid placements, or run history.
func (r *Repair) ClearStates(statuses []storage.HealthStatus) (ClearRepairStateResult, error) {
	result := ClearRepairStateResult{Statuses: statuses}
	if len(statuses) == 0 {
		return result, errors.New("at least one status is required")
	}

	r.mu.Lock()
	activeID := r.activeRunID
	r.mu.Unlock()
	if activeID != "" {
		return result, fmt.Errorf("repair already running (run %s)", activeID)
	}

	cleared, err := r.manager.storage.ClearEntryHealthByStatuses(statuses)
	if err != nil {
		return result, err
	}
	result.Cleared = cleared
	return result, nil
}

// ClearDecodeVerification zeroes the decode-clean fingerprint on every
// EntryHealth record, so the next sweep re-runs the expensive decode
// verification pass. Unlike ClearStates this does NOT require the sweep
// to be idle - clearing fingerprints while a sweep is running is safe
// (the sweep will just re-verify entries it hasn't reached yet).
func (r *Repair) ClearDecodeVerification() (int, error) {
	return r.manager.storage.ClearAllDecodeVerification()
}

// StopRun cancels the currently-active sweep, if any. The run record is also
// flipped to cancelled in storage immediately so the UI sees the stop on the
// next poll, even before the goroutine unwinds.
func (r *Repair) StopRun() error {
	return r.stopRun("stopped by user")
}

// stopRun cancels the active sweep, recording reason on its run record.
func (r *Repair) stopRun(reason string) error {
	r.mu.Lock()
	cancel := r.cancelRun
	id := r.activeRunID
	r.mu.Unlock()
	if cancel == nil {
		return errors.New("no active repair run")
	}

	if id != "" {
		if run, err := r.manager.storage.GetRepairRun(id); err == nil && run != nil && run.Status == storage.RepairRunRunning {
			run.Status = storage.RepairRunCancelled
			run.Stage = storage.RepairStageDone
			run.CancelReason = reason
			run.CompletedAt = time.Now()
			if err := r.manager.storage.SaveRepairRun(run); err != nil {
				r.logger.Warn().Err(err).Str("run_id", id).Msg("Stop: failed to persist optimistic cancel")
			}
		}
	}

	r.logger.Info().Str("run_id", id).Msg("Cancelling repair run")
	cancel()
	return nil
}

// stopActiveRepairSweep is invoked by the StopSchedule job. Unlike StopRun, this is
// not a user-initiated abort: the repair sweep is marked completed (not cancelled),
// and whether whatever was found broken up to this point gets repaired is
// decided by AutoRepair. With no active repair sweep this is a no-op.
func (r *Repair) stopActiveRepairSweep() {
	r.mu.Lock()
	cancel := r.cancelRun
	id := r.activeRunID
	stopFunc := r.activeStopFunc
	r.mu.Unlock()
	if cancel == nil {
		return
	}

	r.logger.Info().Str("run_id", id).Msg("Repair sweep stop schedule fired; stopping repair sweep")
	if stopFunc != nil {
		stopFunc()
	}
	cancel()
}

// Status reports the current repair state for the API.
func (r *Repair) Status() RepairStatus {
	cfg := r.cfg()
	verified, partial, unverified := r.manager.storage.CountDecodeVerified(r.manager.EntryNameHasBackingEntry)
	st := RepairStatus{
		Enabled:                    cfg.Enabled,
		HealthCounts:               r.manager.storage.CountEntryHealthByStatus(),
		DecodeVerifiedCount:        verified,
		DecodeVerifiedPartialCount: partial,
		UnverifiedCount:            unverified,
	}
	if next := r.nextScheduledRun(); next != nil {
		st.NextRunAt = next
	}

	r.mu.Lock()
	activeID := r.activeRunID
	r.mu.Unlock()
	if activeID != "" {
		if run, err := r.manager.storage.GetRepairRun(activeID); err == nil {
			st.ActiveRun = run
		}
	}

	if runs, err := r.manager.storage.ListRepairRuns(); err == nil {
		for _, run := range runs {
			if st.ActiveRun != nil && run.ID == st.ActiveRun.ID {
				continue
			}
			if run.Status == storage.RepairRunRunning {
				continue
			}
			st.LastRun = run
			break
		}
	}
	return st
}

// repairWindowOpen reports whether bandwidth-heavy repair-adjacent work
// (currently: the PAR2 repair worker) is allowed to run right now, reusing
// the repair sweep's Schedule/StopSchedule pair as a recurring time window
// rather than a one-shot "stop the active sweep" trigger:
//
//   - No StopSchedule configured (or repair not enabled/scheduled at all):
//     always open - there's no window to respect.
//   - Otherwise, open exactly when the StopSchedule job's next fire is
//     sooner than the main Schedule job's next fire - i.e. we're past a
//     Schedule fire and haven't yet hit the following Stop, the same
//     "currently inside the sweep's allowed span" state StopSchedule's
//     existing single-active-run behavior encodes, just evaluated without
//     requiring a run to actually be in flight.
//
// This is a heuristic over two independently-evaluated cron/interval
// schedules, not a rigorous interval-membership test - it assumes the usual
// "Schedule opens a maintenance window, StopSchedule closes it" shape and
// can misjudge more exotic (e.g. sub-minute, or non-recurring) schedule
// combinations. Good enough for gating a background worker that would
// otherwise just wait for the next tick anyway.
func (r *Repair) repairWindowOpen() bool {
	cfg := r.cfg()
	if strings.TrimSpace(cfg.StopSchedule) == "" {
		return true
	}

	r.mu.Lock()
	scheduled := r.scheduled
	stopScheduled := r.stopScheduled
	r.mu.Unlock()
	if !scheduled || !stopScheduled {
		return true
	}

	var nextMain, nextStop time.Time
	var haveMain, haveStop bool
	for _, j := range r.scheduler.Jobs() {
		for _, tag := range j.Tags() {
			switch tag {
			case repairSchedulerTag:
				if next, err := j.NextRun(); err == nil {
					nextMain, haveMain = next, true
				}
			case repairStopSchedulerTag:
				if next, err := j.NextRun(); err == nil {
					nextStop, haveStop = next, true
				}
			}
		}
	}
	if !haveMain || !haveStop {
		return true
	}
	return nextStop.Before(nextMain)
}

func (r *Repair) nextScheduledRun() *time.Time {
	if !r.scheduled {
		return nil
	}
	for _, j := range r.scheduler.Jobs() {
		for _, tag := range j.Tags() {
			if tag != repairSchedulerTag {
				continue
			}
			if next, err := j.NextRun(); err == nil {
				return &next
			}
		}
	}
	return nil
}

// reconcileOrphans cleans up state left by a previous process that died
// mid-sweep. Called from Start under r.mu.
func (r *Repair) reconcileOrphans() {
	s := r.manager.storage
	if s == nil {
		return
	}

	if runs, err := s.ListRepairRuns(); err == nil {
		now := time.Now()
		n := 0
		for _, run := range runs {
			if run == nil || run.Status != storage.RepairRunRunning {
				continue
			}
			run.Status = storage.RepairRunCancelled
			run.Stage = storage.RepairStageDone
			run.CompletedAt = now
			run.CancelReason = "interrupted by restart"
			if err := s.SaveRepairRun(run); err != nil {
				r.logger.Warn().Err(err).Str("run_id", run.ID).Msg("Reconcile: failed to persist orphaned run")
				continue
			}
			n++
		}
		if n > 0 {
			r.logger.Info().Int("count", n).Msg("Reconciled orphaned repair runs")
		}
	}

	cleared := 0
	_ = s.ForEachEntryHealth(func(state *storage.EntryHealth) error {
		if state == nil || state.ActiveRunID == "" {
			return nil
		}
		if state.PreviousStatus != "" {
			state.Status = state.PreviousStatus
		} else {
			state.Status = storage.HealthUnknown
		}
		state.ActiveRunID = ""
		state.PreviousStatus = ""
		if err := s.SaveEntryHealth(state); err == nil {
			cleared++
		}
		return nil
	})
	if cleared > 0 {
		r.logger.Info().Int("count", cleared).Msg("Reverted entries stuck on 'repairing'")
	}
}

// runSweep is the entry-point shared by RunNow and the scheduled callback. It
// guards against concurrent runs, persists the run record, then dispatches.
func (r *Repair) runSweep(trigger storage.RepairRunTrigger, opts RepairRunOptions) (string, error) {
	cfg := r.cfg()
	if !cfg.Enabled && trigger == storage.RepairTriggerScheduled {
		return "", errors.New("repair disabled")
	}

	r.mu.Lock()
	if r.activeRunID != "" {
		id := r.activeRunID
		r.mu.Unlock()
		return id, errors.New("repair already running")
	}

	runCtx, cancel := context.WithCancel(r.parentCtx)
	stopState := &repairStopState{}
	sourceParts := []string{string(cfg.Source)}
	if opts.IgnoreLastChecked {
		sourceParts = append(sourceParts, "ignore-last-checked")
	}
	if opts.AutoRepair != nil {
		if *opts.AutoRepair {
			sourceParts = append(sourceParts, "auto-repair")
		} else {
			sourceParts = append(sourceParts, "no-auto-repair")
		}
	}
	if opts.UnrestrictLink {
		sourceParts = append(sourceParts, "unrestrict-link")
	}
	if scope := normalizeRepairProtocolScope(opts.ProtocolScope); scope != "" {
		sourceParts = append(sourceParts, "protocol-"+scope)
	}
	run := &storage.RepairRun{
		ID:        uuid.NewString(),
		Trigger:   trigger,
		Status:    storage.RepairRunRunning,
		Stage:     storage.RepairStageSelecting,
		StartedAt: time.Now(),
		Source:    strings.Join(sourceParts, ":"),
	}
	r.activeRunID = run.ID
	r.cancelRun = cancel
	r.activeStopFunc = stopState.set
	r.mu.Unlock()

	if err := r.manager.storage.SaveRepairRun(run); err != nil {
		r.mu.Lock()
		r.activeRunID = ""
		r.cancelRun = nil
		r.activeStopFunc = nil
		r.mu.Unlock()
		cancel()
		return "", fmt.Errorf("failed to persist repair run: %w", err)
	}

	r.runWG.Go(func() {
		defer func() {
			r.mu.Lock()
			if r.activeRunID == run.ID {
				r.activeRunID = ""
				r.cancelRun = nil
				r.activeStopFunc = nil
			}
			r.mu.Unlock()
			cancel()
		}()
		r.executeSweep(runCtx, run, opts, stopState)
	})

	r.logger.Info().Str("run_id", run.ID).Str("trigger", string(trigger)).
		Str(logger.FieldStatus, logger.StatusStart).Str(logger.FieldNote, string(trigger)).
		Msg("Repair sweep started")
	return run.ID, nil
}

func (r *Repair) finalizeRun(run *storage.RepairRun, status storage.RepairRunStatus, errStr, cancelReason string) {
	// A user-initiated cancel that already landed in storage must not be
	// clobbered by a sweep that completed successfully after Stop was pressed.
	if existing, err := r.manager.storage.GetRepairRun(run.ID); err == nil && existing != nil && existing.Status == storage.RepairRunCancelled {
		status = storage.RepairRunCancelled
		if cancelReason == "" {
			cancelReason = existing.CancelReason
		}
	}

	run.Status = status
	run.Stage = storage.RepairStageDone
	run.CompletedAt = time.Now()
	if errStr != "" {
		run.Error = errStr
	}
	if cancelReason != "" {
		run.CancelReason = cancelReason
	}
	if err := r.manager.storage.SaveRepairRun(run); err != nil {
		r.logger.Warn().Err(err).Str("run_id", run.ID).Msg("Failed to persist final run state")
	}
	if err := r.manager.storage.PruneRepairRuns(repairHistoryRetained); err != nil {
		r.logger.Warn().Err(err).Msg("Failed to prune the repair run history")
	}
	r.logRunFinished(run)

	if r.manager.Notifications != nil {
		if event := notificationEventFor(status); event != "" {
			r.manager.Notifications.Notify(notifications.Event{
				Type:    event,
				Status:  string(status),
				Message: discordContextFor(run),
			})
		}
	}

	// Repair scans the full entry set and allocates aggressively (sonic JSON
	// decode, appendLog.ReadAt buffers). Hand the freed heap back to the OS
	// so RSS doesn't sit at the post-repair peak.
	debug.FreeOSMemory()
}

// logRunFinished is a sweep's closing INFO line: how it ended, how long it
// ran and what it found.
func (r *Repair) logRunFinished(run *storage.RepairRun) {
	ev, status := r.logger.Info(), logger.StatusOK
	switch run.Status {
	case storage.RepairRunFailed:
		ev, status = r.logger.Warn(), logger.StatusFail
	case storage.RepairRunCancelled:
		status = logger.StatusWarn
	}
	if !run.StartedAt.IsZero() && run.CompletedAt.After(run.StartedAt) {
		ev = ev.Dur(logger.FieldTook, run.CompletedAt.Sub(run.StartedAt))
	}
	reason := run.Error
	if reason == "" {
		reason = run.CancelReason
	}
	if reason != "" {
		ev = ev.Str("reason", reason)
	}
	// A FixBroken / Clear / Replace batch runs through the same finish as a
	// sweep; it used to log as "Repair sweep completed", indistinguishable
	// from one (fourteen "0 probed • 25 repaired" sweeps on 09-18 were
	// Replace batches). Sweeps keep their message.
	kind := "sweep"
	for _, p := range []string{"fix-broken", "clear-broken", "replace"} {
		if strings.HasPrefix(run.Source, p) {
			kind = "batch"
			break
		}
	}
	ev.Str("run_id", run.ID).Str(logger.FieldStatus, status).Str("trigger", string(run.Trigger)).
		Str(logger.FieldNote, fmt.Sprintf("%d probed • %d broken • %d repaired", run.Stats.Probed, run.Stats.Broken, run.Stats.Repaired)).
		Msgf("Repair %s %s", kind, run.Status)
}

func notificationEventFor(status storage.RepairRunStatus) config.NotificationEvent {
	switch status {
	case storage.RepairRunCompleted:
		return config.EventRepairComplete
	case storage.RepairRunFailed:
		return config.EventRepairFailed
	case storage.RepairRunCancelled:
		return config.EventRepairCancelled
	}
	return ""
}

func discordContextFor(run *storage.RepairRun) string {
	const dateFmt = "2006-01-02 15:04:05"
	return fmt.Sprintf(
		"\n**Run**: %s\n**Trigger**: %s\n**Source**: %s\n**Status**: %s\n**Started**: %s\n**Completed**: %s\n**Probed**: %d (broken: %d, repaired: %d)\n",
		run.ID, run.Trigger, run.Source, run.Status,
		run.StartedAt.Format(dateFmt), run.CompletedAt.Format(dateFmt),
		run.Stats.Probed, run.Stats.Broken, run.Stats.Repaired,
	)
}

// repairStopState communicates a StopSchedule-triggered stop from
// stopActiveRepairSweep (called on the scheduler goroutine) into the running
// repair sweep. set is called at most once; get is read after the probing context
// is observed as cancelled.
type repairStopState struct {
	mu      sync.Mutex
	stopped bool
}

func (s *repairStopState) set() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopped = true
}

func (s *repairStopState) get() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped
}

func (r *Repair) saveRun(run *storage.RepairRun) {
	if run.StartedAt.IsZero() {
		// A pseudo run (playback-triggered repair or a manual single-entry
		// recheck-and-fix) - both build a bare &storage.RepairRun{} purely to
		// reuse healBrokenEntry's Stats bookkeeping, never a real sweep pass,
		// and never set StartedAt. Persisting it anyway wrote a ghost history
		// row: zero StartedAt (rendered client-side as an LMT-offset garbage
		// date), empty Status/Trigger/Stage, and Stats.Repaired=1 with
		// everything else 0. Every genuine run sets StartedAt at construction
		// before ever reaching here, so this is a safe, precise filter.
		return
	}
	if err := r.manager.storage.SaveRepairRun(run); err != nil {
		r.logger.Trace().Err(err).Str("run_id", run.ID).Msg("Failed to persist run progress")
	}
}

func (r *Repair) saveHealth(state *storage.EntryHealth) {
	if err := r.manager.storage.SaveEntryHealth(state); err != nil {
		r.logger.Trace().Err(err).Str("entry", state.EntryName).Msg("Failed to persist entry health")
	}
}

// ReinsertEntry attempts to fix a torrent by re-inserting it across debrids.
// Used by the link service and by the repair auto-heal pass.
func (m *Manager) ReinsertEntry(ctx context.Context, entry *storage.Entry) error {
	if m.fixer == nil {
		return fmt.Errorf("fixer not initialized")
	}
	res, err := m.fixer.FixTorrent(ctx, entry, false)
	if err != nil {
		return err
	}
	if !res.Success {
		return fmt.Errorf("failed to re-insert torrent")
	}
	return nil
}

// linkOf returns the resolvable link/id for a torrent file in its active
// provider placement, or "" when no link is available.
func linkOf(entry *storage.Entry, name string) string {
	pe := entry.GetActiveProvider()
	if pe == nil || pe.Files == nil {
		return ""
	}
	f, ok := pe.Files[name]
	if !ok || f == nil {
		return ""
	}
	return cmp.Or(f.Link, f.Id)
}
