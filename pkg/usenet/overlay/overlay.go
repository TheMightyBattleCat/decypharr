// Package overlay tracks Usenet articles confirmed missing during playback
// (430 across every provider) and the bytes that eventually replace them.
//
// It is the shared store behind two cooperating features:
//   - playback padding: a dead article is recorded here and, within a strict
//     per-file cap, zero-filled at read time instead of stalling/killing the
//     stream.
//   - PAR2 repair: a background job reconstructs a dead article's true bytes
//     and writes them here as a patch; the reader prefers a patch over both
//     the live NNTP fetch and padding, so a repaired range plays perfectly.
//
// State is persisted per NZB ID under a manifest.json plus one blob file per
// patched segment, so padding/repair state survives process restarts and a
// segment already known dead never needs to be re-classified from scratch.
package overlay

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
)

const manifestVersion = 1

const manifestFileName = "manifest.json"

// Verdict summarizes a single logical file's damage state.
type Verdict string

const (
	VerdictClean    Verdict = "clean"    // no confirmed-dead segments
	VerdictDegraded Verdict = "degraded" // dead segments within the padding caps - playable with glitches
	VerdictFailed   Verdict = "failed"   // beyond the caps, or not a paddable container - unwatchable, legacy repair
)

// SegmentStatus is the lifecycle state of one dead segment record.
type SegmentStatus string

const (
	StatusDead    SegmentStatus = "dead"    // confirmed missing, not yet padded or repaired
	StatusPadded  SegmentStatus = "padded"  // being served as zero-fill
	StatusPatched SegmentStatus = "patched" // real bytes recovered via PAR2 and stored as a patch blob
)

// Decision is the outcome of consulting the padding policy for one segment.
type Decision int

const (
	DecisionFail Decision = iota
	DecisionPad
	// DecisionPatch: the segment already has a PAR2 patch (written after
	// the caller last looked). Nothing was changed; serve the patch.
	DecisionPatch
)

// DeadSegment is one confirmed-missing article recorded against a logical file.
type DeadSegment struct {
	Index     int    `json:"index"`
	MessageID string `json:"message_id"`
	// Bytes is the segment's length in READER space - what
	// SegmentCache.SegmentDataSize said the slot holds when the damage was
	// recorded. It stays put when the segment is later patched: the pad-cap
	// accounting (policy.go) and the GUI damage totals both skip patched
	// records, so nothing reads it for those, and keeping it is what lets
	// WritePatch check a repaired patch against the length the reader will
	// actually give it.
	Bytes  int64         `json:"bytes"`
	Status SegmentStatus `json:"status"`
	// PatchBytes is the length of the PAR2-reconstructed blob, in the
	// repair's own segment geometry. Recorded separately from Bytes because
	// the two are computed from different sources and a divergence between
	// them is a bug worth being able to see after the fact. Zero unless
	// Status is StatusPatched. Absent from older manifests.
	PatchBytes int64 `json:"patch_bytes,omitempty"`
}

// FileEntry is the per-logical-filename record inside an NZB's manifest.
type FileEntry struct {
	DeadSegments     []DeadSegment `json:"dead_segments"`
	Verdict          Verdict       `json:"verdict"`
	CoverageFraction float64       `json:"coverage_fraction,omitempty"`
}

// Manifest is the whole-NZB record persisted as overlay/<nzbID>/manifest.json.
type Manifest struct {
	Version int                   `json:"version"`
	Files   map[string]*FileEntry `json:"files"`
}

// Store is the on-disk overlay store, rooted next to the stored-NZB records
// directory (see pkg/manager/stale_nzb.go for that location convention) -
// deliberately NOT under the DFS cache, which gets cleared routinely and
// would silently forget every dead-segment/patch record on a cache wipe.
type Store struct {
	root   string
	logger zerolog.Logger

	locksMu sync.Mutex
	locks   map[string]*sync.Mutex

	// loggedPads dedupes the "segment padded" log line to once per
	// (entry, segment) per process, across every reader session that hits it.
	loggedPads sync.Map // map[string]struct{}

	// rejected holds nzbIDs whose import was rejected and torn down
	// (cleanupRejectedImport). Once marked, RecordDead/Decide silently no-op
	// for that nzbID so a straggling fetcher goroutine - still serving reads
	// from an already-open DFS file handle - can't re-create the overlay
	// manifest that cleanup just removed. In-memory only; cleared on restart,
	// which is correct because restart also closes every such handle.
	rejected sync.Map // map[string]struct{}

	// repairEnqueue is set by the manager-level PAR2 worker (commit 4); nil
	// until then, in which case EnqueueRepair is a no-op. Receives the
	// entry's current total (non-patched) dead-segment count alongside
	// nzbID, so an automatic-trigger gate (e.g. a minimum-damage threshold)
	// can decide without a second lookup.
	repairEnqueue atomic.Pointer[func(nzbID string, deadSegments int)]

	// viewerPadNotify is told each time a viewer's read is padded past the
	// caps - see SetViewerPadNotifier.
	viewerPadNotify atomic.Pointer[func(nzbID, file string)]

	// failedNotify is set by the manager-level owner to be told whenever a
	// file's verdict transitions to failed (i.e. needs re-grab) - nil until
	// then, in which case the transition is silently dropped, exactly as it
	// was before notifications existed for this.
	failedNotify atomic.Pointer[func(nzbID, file string)]

	// damageClearedNotify is told which dead/padded records DeleteEntry,
	// DeleteFile or ClearFileDamage removed - see SetDamageClearedNotifier.
	damageClearedNotify atomic.Pointer[func(nzbID string, removed map[string][]DeadSegment)]

	// policy holds the current padding caps. nil until SetPolicy is called,
	// in which case Policy() falls back to DefaultPolicy() - the original,
	// pre-configurable behavior.
	policy atomic.Pointer[Policy]

	// sweepEntries holds nzbIDs currently under an ffprobe sweep probe. While
	// an entry is in this set the fetcher refuses to pad its dead segments -
	// the real 430 propagates up so ffprobe sees the corruption and the sweep
	// re-grabs - and PAR2 auto-enqueue is deferred for it to keep NNTP
	// bandwidth for the probe. Scoped per-entry so playback of every other
	// entry keeps full padding + PAR2 protection. In-memory only; cleared on
	// restart, which is correct because a restart also ends any sweep.
	//
	// The value is a *sweepEntry carrying a deadSeen latch: any 430 observed
	// for the entry while it's under the probe (a concurrent playback read, or
	// the probe's own verification read) sets it, so the repair sweep's
	// probeFile can short-circuit straight to a broken verdict instead of
	// waiting for ffprobe - whose sampling windows can miss the damaged range
	// entirely.
	sweepEntries sync.Map // map[string]*sweepEntry, keyed by nzbID

	// manifestGens holds, per nzbID, the generation of its last manifest
	// write or removal in this process (see ManifestGeneration). Values come
	// from genSeq, so they only grow and keys are never deleted.
	manifestGens sync.Map // map[string]uint64
	genSeq       atomic.Uint64

	// saveWindow is how long decide holds a pad decision in memory before
	// writing it (see saveDecisionLocked). 0 writes every decision at once.
	saveWindow time.Duration
	// pend holds, per nzbID, the manifest decide has not written yet and
	// when it was last written. Entries are read and changed under the
	// nzbID's lock; pendMu guards only the map.
	pendMu sync.Mutex
	pend   map[string]*pendingManifest
	// timerSeq numbers armed flush timers, so a timer that fired while it
	// was being replaced leaves the new one alone.
	timerSeq atomic.Uint64
	// closed is set by Close: decisions after it are written at once.
	closed atomic.Bool
	// manifestWrites counts manifest files written, for tests.
	manifestWrites atomic.Uint64
}

// manifestSaveWindow is NewStore's saveWindow. Each manifest write is
// fsynced (a few ms, more on a busy disk) and decide runs inside a viewer's
// read, so a run of newly dead segments is written once per window rather
// than once per segment.
const manifestSaveWindow = 250 * time.Millisecond

// pendingManifest is one nzbID's entry in Store.pend.
type pendingManifest struct {
	// data is the encoded manifest decide recorded but has not written; nil
	// when the file on disk is current. Kept encoded so every load decodes
	// its own copy.
	data     []byte
	lastSave time.Time // last successful write of the manifest
	timer    *time.Timer
	timerSeq uint64 // the armed timer's number (Store.timerSeq)
}

// sweepEntry is the per-nzbID value in Store.sweepEntries. deadSeen is a
// one-way latch (never cleared while the entry stays in the set); the entry is
// removed wholesale by ClearSweepEntry when the probe finishes.
type sweepEntry struct {
	deadSeen atomic.Bool
}

// NewStore creates (if needed) the overlay root directory and returns a Store
// rooted there.
func NewStore(root string, logger zerolog.Logger) (*Store, error) {
	if root == "" {
		return nil, fmt.Errorf("overlay: root path is required")
	}
	if err := os.MkdirAll(root, 0755); err != nil {
		return nil, fmt.Errorf("overlay: create root dir: %w", err)
	}
	removeStaleTempFiles(root, staleTempAge, time.Now(), logger)
	return &Store{
		root:       root,
		logger:     logger,
		locks:      make(map[string]*sync.Mutex),
		saveWindow: manifestSaveWindow,
		pend:       make(map[string]*pendingManifest),
	}, nil
}

// staleTempAge is how old a leftover patch/manifest temp file must be before
// NewStore removes it. A live write renames its temp file within moments, so
// anything this old was left by a crash or a kill mid-write.
const staleTempAge = time.Hour

// removeStaleTempFiles deletes the patch-*.tmp and manifest-*.tmp files that
// writeFileAtomic and saveManifestLocked leave in an entry directory when the
// process dies between create and rename. Only regular files directly inside
// an entry directory, matching those two patterns and last modified before
// now-maxAge, are removed; anything else is left alone. Errors are logged and
// skipped: a stray temp file is harmless, so it never fails the store open.
func removeStaleTempFiles(root string, maxAge time.Duration, now time.Time, logger zerolog.Logger) {
	entries, err := os.ReadDir(root)
	if err != nil {
		logger.Warn().Err(err).Str("root", root).Msg("overlay: list entries for temp-file cleanup")
		return
	}
	cutoff := now.Add(-maxAge)
	removed := 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(root, e.Name())
		files, err := os.ReadDir(dir)
		if err != nil {
			logger.Warn().Err(err).Str("dir", dir).Msg("overlay: list entry for temp-file cleanup")
			continue
		}
		for _, f := range files {
			if !f.Type().IsRegular() || !isOverlayTempName(f.Name()) {
				continue
			}
			info, err := f.Info()
			if err != nil || !info.ModTime().Before(cutoff) {
				continue
			}
			path := filepath.Join(dir, f.Name())
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				logger.Warn().Err(err).Str("path", path).Msg("overlay: remove stale temp file")
				continue
			}
			removed++
		}
	}
	if removed > 0 {
		logger.Info().Int("removed", removed).Msg("overlay: removed stale temp files left by an interrupted write")
	}
}

// isOverlayTempName reports whether name is a temp file from
// writeFileAtomic ("patch-*.tmp") or saveManifestLocked ("manifest-*.tmp").
func isOverlayTempName(name string) bool {
	for _, pattern := range []string{"patch-*.tmp", "manifest-*.tmp"} {
		if ok, _ := filepath.Match(pattern, name); ok {
			return true
		}
	}
	return false
}

// SetRepairEnqueuer installs the callback EnqueueRepair invokes after a
// segment is padded. fn may be nil to disable enqueuing.
func (s *Store) SetRepairEnqueuer(fn func(nzbID string, deadSegments int)) {
	if s == nil {
		return
	}
	if fn == nil {
		s.repairEnqueue.Store(nil)
		return
	}
	s.repairEnqueue.Store(&fn)
}

func (s *Store) enqueueRepair(nzbID string) {
	if s == nil {
		return
	}
	p := s.repairEnqueue.Load()
	if p == nil || *p == nil {
		return
	}
	deadSegments := 0
	if pending, err := s.PendingRepair(nzbID); err == nil {
		for _, segs := range pending {
			deadSegments += len(segs)
		}
	}
	(*p)(nzbID, deadSegments)
}

// SetFailedNotifier installs the callback invoked whenever a file's verdict
// freshly transitions to failed (see Decide). fn may be nil to disable it.
func (s *Store) SetFailedNotifier(fn func(nzbID, file string)) {
	if s == nil {
		return
	}
	if fn == nil {
		s.failedNotify.Store(nil)
		return
	}
	s.failedNotify.Store(&fn)
}

func (s *Store) notifyFailed(nzbID, file string) {
	if s == nil {
		return
	}
	if p := s.failedNotify.Load(); p != nil && *p != nil {
		(*p)(nzbID, file)
	}
}

// SetViewerPadNotifier installs the callback invoked each time a viewer's
// read is padded past the caps (see DecideForViewer) - on every such pad,
// not only the transition, since a file failed before the viewer opened it
// still needs its repair started. Called with the entry's lock held. fn may
// be nil to disable it.
func (s *Store) SetViewerPadNotifier(fn func(nzbID, file string)) {
	if s == nil {
		return
	}
	if fn == nil {
		s.viewerPadNotify.Store(nil)
		return
	}
	s.viewerPadNotify.Store(&fn)
}

func (s *Store) notifyViewerPad(nzbID, file string) {
	if p := s.viewerPadNotify.Load(); p != nil && *p != nil {
		(*p)(nzbID, file)
	}
}

// SetDamageClearedNotifier installs the callback told, after DeleteEntry,
// DeleteFile or ClearFileDamage, which non-patched (dead or padded) records
// it removed, keyed by file. Those records were the only note of where a
// viewer was served zero-fill, and the DFS cache may still hold it. Called
// after the entry's lock is released, and only when something non-patched
// was removed. fn may be nil to disable it.
func (s *Store) SetDamageClearedNotifier(fn func(nzbID string, removed map[string][]DeadSegment)) {
	if s == nil {
		return
	}
	if fn == nil {
		s.damageClearedNotify.Store(nil)
		return
	}
	s.damageClearedNotify.Store(&fn)
}

func (s *Store) notifyDamageCleared(nzbID string, removed map[string][]DeadSegment) {
	if s == nil || len(removed) == 0 {
		return
	}
	if p := s.damageClearedNotify.Load(); p != nil && *p != nil {
		(*p)(nzbID, removed)
	}
}

// unpatchedOf returns fe's dead and padded (non-patched) records, or nil.
func unpatchedOf(fe *FileEntry) []DeadSegment {
	if fe == nil {
		return nil
	}
	var out []DeadSegment
	for _, d := range fe.DeadSegments {
		if d.Status != StatusPatched {
			out = append(out, d)
		}
	}
	return out
}

// SetPolicy installs the padding caps Decide consults. Call it once at
// startup and again whenever the source config changes live - Decide never
// re-derives or re-clamps these values itself.
func (s *Store) SetPolicy(p Policy) {
	if s == nil {
		return
	}
	s.policy.Store(&p)
}

// Policy returns the currently installed padding caps, or DefaultPolicy() if
// SetPolicy was never called.
func (s *Store) Policy() Policy {
	if s == nil {
		return DefaultPolicy()
	}
	if p := s.policy.Load(); p != nil {
		return *p
	}
	return DefaultPolicy()
}

// MarkRejected records that nzbID's import was rejected and its overlay
// state torn down, so any subsequent RecordDead/Decide for it silently
// no-ops (see the rejected field). Idempotent; nil-Store safe.
func (s *Store) MarkRejected(nzbID string) {
	if s == nil || nzbID == "" {
		return
	}
	s.rejected.Store(nzbID, struct{}{})
}

// ClearRejected undoes MarkRejected, for an nzbID that is being added again.
func (s *Store) ClearRejected(nzbID string) {
	if s == nil || nzbID == "" {
		return
	}
	s.rejected.Delete(nzbID)
}

// ErrEntryRejected is WritePatch's answer for an nzbID whose entry was torn
// down (MarkRejected) while a repair was still running for it.
var ErrEntryRejected = errors.New("overlay: entry was deleted; patch not written")

// ErrPatchGeometry is wrapped by WritePatch's refusal of a patch whose length
// is not the reader's slot for that segment. The refusal is structural: the
// same pass run again cuts the same bytes and meets it again.
var ErrPatchGeometry = errors.New("repair and reader segment geometry disagree")

// isRejected reports whether MarkRejected was called for nzbID.
func (s *Store) isRejected(nzbID string) bool {
	if s == nil {
		return false
	}
	_, ok := s.rejected.Load(nzbID)
	return ok
}

// MarkSweepEntry records that nzbID is under an ffprobe sweep probe. While
// marked, the fetcher refuses to pad this entry's dead segments and PAR2
// auto-enqueue is deferred for it. Idempotent; nil-Store safe.
func (s *Store) MarkSweepEntry(nzbID string) {
	if s == nil || nzbID == "" {
		return
	}
	// LoadOrStore so a repeat mark for an already-tracked entry keeps the
	// existing *sweepEntry (and any deadSeen latch already set on it).
	s.sweepEntries.LoadOrStore(nzbID, &sweepEntry{})
}

// ClearSweepEntry removes nzbID from the sweep set once its probe finishes.
// Idempotent; nil-Store safe.
func (s *Store) ClearSweepEntry(nzbID string) {
	if s == nil || nzbID == "" {
		return
	}
	s.sweepEntries.Delete(nzbID)
}

// IsEntrySweepActive reports whether nzbID is currently under a sweep probe.
// nil-Store safe (returns false).
func (s *Store) IsEntrySweepActive(nzbID string) bool {
	if s == nil || nzbID == "" {
		return false
	}
	_, ok := s.sweepEntries.Load(nzbID)
	return ok
}

// MarkSweepDead latches the deadSeen flag for nzbID's sweep entry, recording
// that a confirmed-dead (NNTP 430) segment was observed for it while it's
// under a probe. No-op if nzbID isn't currently sweep-active. nil-Store safe.
func (s *Store) MarkSweepDead(nzbID string) {
	if s == nil || nzbID == "" {
		return
	}
	if v, ok := s.sweepEntries.Load(nzbID); ok {
		v.(*sweepEntry).deadSeen.Store(true)
	}
}

// IsEntrySweepDead reports whether MarkSweepDead has been called for nzbID's
// current sweep entry. False if nzbID isn't sweep-active. nil-Store safe.
func (s *Store) IsEntrySweepDead(nzbID string) bool {
	if s == nil || nzbID == "" {
		return false
	}
	if v, ok := s.sweepEntries.Load(nzbID); ok {
		return v.(*sweepEntry).deadSeen.Load()
	}
	return false
}

// Handle binds a Store to one nzbID, for the common case of a reader/sweep
// working against a single NZB. Every method is nil-receiver safe so a
// caller can hold a possibly-nil *Handle (overlay disabled) without an extra
// branch at every call site.
type Handle struct {
	store *Store
	nzbID string
}

// Handle returns a Handle bound to nzbID. Safe to call on a nil Store (the
// returned Handle is then also effectively nil/no-op via its own nil check).
func (s *Store) Handle(nzbID string) *Handle {
	if s == nil {
		return nil
	}
	return &Handle{store: s, nzbID: nzbID}
}

func (h *Handle) NzbID() string {
	if h == nil {
		return ""
	}
	return h.nzbID
}

// IsSweepActive reports whether this entry is currently under a sweep probe.
// nil-Handle safe (returns false).
func (h *Handle) IsSweepActive() bool {
	if h == nil {
		return false
	}
	return h.store.IsEntrySweepActive(h.nzbID)
}

// MarkSweepDead records that a confirmed-dead segment was observed for this
// entry while it's under a sweep probe. No-op if the entry isn't sweep-active.
// nil-Handle safe.
func (h *Handle) MarkSweepDead() {
	if h == nil {
		return
	}
	h.store.MarkSweepDead(h.nzbID)
}

// IsSweepDead reports whether MarkSweepDead has been called for this entry's
// current sweep probe. nil-Handle safe (returns false).
func (h *Handle) IsSweepDead() bool {
	if h == nil {
		return false
	}
	return h.store.IsEntrySweepDead(h.nzbID)
}

func (h *Handle) PatchBytes(file string, segIndex int) ([]byte, bool) {
	if h == nil {
		return nil, false
	}
	return h.store.PatchBytes(h.nzbID, file, segIndex)
}

// PatchedSegments returns the indices of file's patched segments.
func (h *Handle) PatchedSegments(file string) []int {
	if h == nil {
		return nil
	}
	return h.store.PatchedSegments(h.nzbID, file)
}

func (h *Handle) WritePatch(file string, segIndex int, data []byte) error {
	if h == nil {
		return fmt.Errorf("overlay: nil handle")
	}
	return h.store.WritePatch(h.nzbID, file, segIndex, data)
}

func (h *Handle) RecordDead(file string, segIndex int, msgID string, bytes int64) error {
	if h == nil {
		return fmt.Errorf("overlay: nil handle")
	}
	return h.store.RecordDead(h.nzbID, file, segIndex, msgID, bytes)
}

func (h *Handle) Decide(file string, segIndex int, msgID string, segBytes, fileSize int64, totalSegments int) (Decision, Verdict) {
	if h == nil {
		return DecisionFail, VerdictFailed
	}
	return h.store.Decide(h.nzbID, file, segIndex, msgID, segBytes, fileSize, totalSegments)
}

// DecideForViewer is Decide for a read serving a client's stream - see
// Store.DecideForViewer.
func (h *Handle) DecideForViewer(file string, segIndex int, msgID string, segBytes, fileSize int64, totalSegments int) (Decision, Verdict) {
	if h == nil {
		return DecisionFail, VerdictFailed
	}
	return h.store.DecideForViewer(h.nzbID, file, segIndex, msgID, segBytes, fileSize, totalSegments)
}

func (h *Handle) Verdict(file string) Verdict {
	if h == nil {
		return VerdictClean
	}
	return h.store.Verdict(h.nzbID, file)
}

func (h *Handle) ShouldLogPad(file string, segIndex int) bool {
	if h == nil {
		return false
	}
	return h.store.ShouldLogPad(h.nzbID, file, segIndex)
}

func (h *Handle) EnqueueRepair() {
	if h == nil {
		return
	}
	h.store.enqueueRepair(h.nzbID)
}

// lockFor returns the per-nzbID mutex, creating it on first use. Guards the
// manifest read-modify-write cycle so concurrent segment failures across
// multiple files/readers of the same NZB never race each other's save.
func (s *Store) lockFor(nzbID string) *sync.Mutex {
	s.locksMu.Lock()
	defer s.locksMu.Unlock()
	l, ok := s.locks[nzbID]
	if !ok {
		l = &sync.Mutex{}
		s.locks[nzbID] = l
	}
	return l
}

// ErrInvalidNZBID is returned for an nzbID that is not a single, ordinary
// path element under the store root.
var ErrInvalidNZBID = errors.New("overlay: invalid nzb id")

// validNZBID reports whether nzbID names one directory directly under the
// store root. An empty ID, "." or "..", or one containing a path separator
// would let a join leave the root (".." is <data>/usenet, the NZB records).
func validNZBID(nzbID string) error {
	if nzbID == "" || nzbID == "." || nzbID == ".." || strings.ContainsAny(nzbID, `/\`) {
		return fmt.Errorf("%w: %q", ErrInvalidNZBID, nzbID)
	}
	return nil
}

func (s *Store) entryDir(nzbID string) (string, error) {
	if err := validNZBID(nzbID); err != nil {
		return "", err
	}
	return filepath.Join(s.root, nzbID), nil
}

func (s *Store) manifestPath(nzbID string) (string, error) {
	dir, err := s.entryDir(nzbID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, manifestFileName), nil
}

// patchPath names a patch blob deterministically from the logical filename's
// FNV-1a hash plus its segment index, so arbitrary filenames (any character,
// any length) never need sanitizing into a filesystem-safe path component.
func (s *Store) patchPath(nzbID, file string, segIndex int) (string, error) {
	dir, err := s.entryDir(nzbID)
	if err != nil {
		return "", err
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(file))
	return filepath.Join(dir, fmt.Sprintf("patch_%x_%d.bin", h.Sum64(), segIndex)), nil
}

// loadManifestLocked reads the manifest for nzbID, or returns a fresh empty
// one if none exists yet. Caller must hold lockFor(nzbID).
func (s *Store) loadManifestLocked(nzbID string) (*Manifest, error) {
	path, err := s.manifestPath(nzbID)
	if err != nil {
		return nil, err
	}
	var data []byte
	if p := s.pendingLocked(nzbID, false); p != nil && p.data != nil {
		// Decisions not written yet (see saveDecisionLocked).
		data = p.data
	} else if data, err = os.ReadFile(path); err != nil {
		if os.IsNotExist(err) {
			return &Manifest{Version: manifestVersion, Files: make(map[string]*FileEntry)}, nil
		}
		return nil, fmt.Errorf("overlay: read manifest: %w", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("overlay: decode manifest: %w", err)
	}
	if m.Files == nil {
		m.Files = make(map[string]*FileEntry)
	}
	if m.Version == 0 {
		m.Version = manifestVersion
	}
	return &m, nil
}

// saveManifestLocked writes the manifest atomically (tmp file + rename) so a
// crash or concurrent read never observes a partially-written manifest.
// Decisions decide still held in memory are part of m (it was loaded with
// them), so they are written too. Caller must hold lockFor(nzbID).
func (s *Store) saveManifestLocked(nzbID string, m *Manifest) error {
	data, err := encodeManifest(m)
	if err != nil {
		return err
	}
	return s.writeManifestLocked(nzbID, data)
}

func encodeManifest(m *Manifest) ([]byte, error) {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("overlay: encode manifest: %w", err)
	}
	return data, nil
}

// writeManifestLocked writes an encoded manifest (see saveManifestLocked)
// and marks nzbID's in-memory decisions written. Caller must hold
// lockFor(nzbID).
func (s *Store) writeManifestLocked(nzbID string, data []byte) error {
	dir, err := s.entryDir(nzbID)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("overlay: create entry dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, "manifest-*.tmp")
	if err != nil {
		return fmt.Errorf("overlay: create tmp manifest: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: write tmp manifest: %w", err)
	}
	// Flush before the rename: without it a crash can keep the rename but
	// not the data, leaving an empty manifest.
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: sync tmp manifest: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: close tmp manifest: %w", err)
	}
	if err := os.Rename(tmpPath, filepath.Join(dir, manifestFileName)); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: rename tmp manifest: %w", err)
	}
	s.manifestWrites.Add(1)
	p := s.pendingLocked(nzbID, true)
	p.data = nil
	p.lastSave = time.Now()
	s.bumpManifestGen(nzbID)
	return nil
}

// saveDecisionLocked persists m for decide. A viewer's read waits on it, so
// the first decision after a quiet saveWindow is written at once and later
// ones are held in memory (every load sees them) until a timer writes them
// together at the end of the window. Any other manifest write, and Close,
// writes them sooner. A crash loses at most one window of decisions; the
// next read of those segments decides them again. Caller must hold
// lockFor(nzbID).
func (s *Store) saveDecisionLocked(nzbID string, m *Manifest) {
	data, err := encodeManifest(m)
	if err != nil {
		return
	}
	p := s.pendingLocked(nzbID, true)
	window := s.saveWindow
	since := time.Since(p.lastSave)
	if window <= 0 || s.closed.Load() || since >= window {
		if s.writeManifestLocked(nzbID, data) == nil || window <= 0 {
			return
		}
		// Not written: keep it in memory and try again when the timer fires.
		since = 0
	}
	p.data = data
	s.bumpManifestGen(nzbID)
	if p.timer != nil || s.closed.Load() {
		return
	}
	seq := s.timerSeq.Add(1)
	p.timerSeq = seq
	p.timer = time.AfterFunc(window-since, func() { s.flushTimerFired(nzbID, seq) })
}

// flushTimerFired writes nzbID's held decisions when the timer numbered seq
// fires, unless that timer was stopped or replaced meanwhile.
func (s *Store) flushTimerFired(nzbID string, seq uint64) {
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	p := s.pendingLocked(nzbID, false)
	if p == nil || p.timer == nil || p.timerSeq != seq {
		return
	}
	p.timer = nil
	s.flushLocked(nzbID, p)
}

// flush writes nzbID's held decisions now, if it has any.
func (s *Store) flush(nzbID string) {
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	p := s.pendingLocked(nzbID, false)
	if p == nil {
		return
	}
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	s.flushLocked(nzbID, p)
}

// flushLocked writes p's held decisions. An entry rejected, or whose
// directory was removed outside the store, is not written back: the held
// decisions are dropped instead. Caller must hold lockFor(nzbID).
func (s *Store) flushLocked(nzbID string, p *pendingManifest) {
	if p.data == nil {
		return
	}
	dir, err := s.entryDir(nzbID)
	if err != nil {
		return
	}
	if _, statErr := os.Stat(dir); s.isRejected(nzbID) || os.IsNotExist(statErr) {
		p.data = nil
		s.bumpManifestGen(nzbID)
		return
	}
	if err := s.writeManifestLocked(nzbID, p.data); err != nil {
		s.logger.Warn().Err(err).Str("nzb", nzbID).Msg("overlay: write held pad decisions")
	}
}

// Close writes every decision decide still holds in memory and stops the
// flush timers. Decisions after Close are written at once. Nil-Store safe.
func (s *Store) Close() {
	if s == nil {
		return
	}
	s.closed.Store(true)
	// Only the IDs here: an entry's fields are read under its own lock.
	s.pendMu.Lock()
	ids := make([]string, 0, len(s.pend))
	for id := range s.pend {
		ids = append(ids, id)
	}
	s.pendMu.Unlock()
	for _, id := range ids {
		s.flush(id)
	}
}

// pendingLocked returns nzbID's pend entry, creating it when create is set
// (nil otherwise). Caller must hold lockFor(nzbID).
func (s *Store) pendingLocked(nzbID string, create bool) *pendingManifest {
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	p := s.pend[nzbID]
	if p == nil && create {
		if s.pend == nil {
			s.pend = make(map[string]*pendingManifest)
		}
		p = &pendingManifest{}
		s.pend[nzbID] = p
	}
	return p
}

// dropPendingLocked forgets nzbID's held decisions and stops its timer, for
// a path that removes the entry's directory. Caller must hold lockFor(nzbID).
func (s *Store) dropPendingLocked(nzbID string) {
	s.pendMu.Lock()
	defer s.pendMu.Unlock()
	if p := s.pend[nzbID]; p != nil {
		if p.timer != nil {
			p.timer.Stop()
		}
		delete(s.pend, nzbID)
	}
}

// bumpManifestGen gives nzbID a new manifest generation. Called after every
// manifest write and entry-directory removal, never before, so a reader
// that took the generation before loading the manifest can only pair it
// with that manifest or a newer one.
func (s *Store) bumpManifestGen(nzbID string) {
	s.manifestGens.Store(nzbID, s.genSeq.Add(1))
}

// ManifestGeneration returns a number that changes whenever nzbID's
// manifest is written or its overlay directory removed by this process. 0
// means neither has happened since the process started. A caller that
// caches something derived from the manifest takes the generation first,
// then loads the manifest, and can reuse its result while the generation
// stays the same.
func (s *Store) ManifestGeneration(nzbID string) uint64 {
	if s == nil {
		return 0
	}
	if v, ok := s.manifestGens.Load(nzbID); ok {
		return v.(uint64)
	}
	return 0
}

func writeFileAtomic(dir, finalPath string, data []byte) error {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("overlay: create dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, "patch-*.tmp")
	if err != nil {
		return fmt.Errorf("overlay: create tmp patch: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: write tmp patch: %w", err)
	}
	// Flush before the rename: without it a crash can keep the rename but
	// not the data, leaving an empty patch under a "patched" record.
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: sync tmp patch: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: close tmp patch: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("overlay: rename tmp patch: %w", err)
	}
	return nil
}

func fileEntryLocked(m *Manifest, file string) *FileEntry {
	fe := m.Files[file]
	if fe == nil {
		fe = &FileEntry{Verdict: VerdictClean}
		m.Files[file] = fe
	}
	return fe
}

func sortDeadSegments(fe *FileEntry) {
	sort.Slice(fe.DeadSegments, func(i, j int) bool {
		return fe.DeadSegments[i].Index < fe.DeadSegments[j].Index
	})
}

// RecordDead records segIndex as a confirmed-dead article for file. Idempotent:
// a segment already present (in any status) is left untouched.
func (s *Store) RecordDead(nzbID, file string, segIndex int, msgID string, bytes int64) error {
	if s.isRejected(nzbID) {
		// Import was rejected and torn down; a straggling fetcher must not
		// re-create the manifest. Do this before any lock or file I/O.
		return nil
	}
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	// Again under the lock: a fetcher that passed the check above while the
	// teardown held this lock would otherwise re-create the manifest.
	if s.isRejected(nzbID) {
		return nil
	}

	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return err
	}
	fe := fileEntryLocked(m, file)
	for i := range fe.DeadSegments {
		if fe.DeadSegments[i].Index == segIndex {
			return nil
		}
	}
	fe.DeadSegments = append(fe.DeadSegments, DeadSegment{
		Index: segIndex, MessageID: msgID, Bytes: bytes, Status: StatusDead,
	})
	sortDeadSegments(fe)
	recomputeVerdictLocked(fe)
	return s.saveManifestLocked(nzbID, m)
}

// DeadMove asks MoveDeadSegments to move the not-yet-patched record at From,
// whose article is MessageID, to index To, where the NZB record now holds
// that article. Bytes is the reader's slot length at To (0 keeps the
// recorded one).
type DeadMove struct {
	From, To  int
	MessageID string
	Bytes     int64
	// Dropped is set on a returned move whose To already held a record of
	// the same article: the record at From was a stale duplicate and is gone.
	Dropped bool
}

// MoveDeadSegments re-indexes file's dead records whose articles the NZB
// record now holds at another index (a volume reorder permuted the file's
// segments after the damage was recorded). All moves are applied under one
// lock, so two dead records swapping places both move. A move is skipped
// when the record at From is missing, names another article or is patched,
// or when its To would be shared with another record. A To that already
// holds a record of the same article drops the one at From instead. Returns
// the moves applied (dropped ones flagged).
func (s *Store) MoveDeadSegments(nzbID, file string, moves []DeadMove) ([]DeadMove, error) {
	if s.isRejected(nzbID) {
		return nil, nil
	}
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	if s.isRejected(nzbID) {
		return nil, nil
	}
	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return nil, err
	}
	fe := m.Files[file]
	if fe == nil {
		return nil, nil
	}
	at := make(map[int]int, len(fe.DeadSegments)) // index → position in fe.DeadSegments
	for i, d := range fe.DeadSegments {
		at[d.Index] = i
	}
	valid := make(map[int]DeadMove, len(moves)) // keyed by From
	for _, mv := range moves {
		i, ok := at[mv.From]
		if !ok || mv.From == mv.To || mv.To < 0 {
			continue
		}
		if d := fe.DeadSegments[i]; d.MessageID != mv.MessageID || d.Status == StatusPatched {
			continue
		}
		valid[mv.From] = mv
	}
	drop := make(map[int]DeadMove) // keyed by From
	for from, mv := range valid {
		if j, ok := at[mv.To]; ok && fe.DeadSegments[j].MessageID == mv.MessageID {
			if _, moving := valid[mv.To]; !moving {
				mv.Dropped = true
				drop[from] = mv
			}
		}
	}
	for from := range drop {
		delete(valid, from)
	}
	// Refuse moves whose target another record would also occupy; each
	// refusal can free or block another target, so repeat until stable.
	for changed := true; changed; {
		changed = false
		taken := make(map[int]int, len(fe.DeadSegments))
		for _, d := range fe.DeadSegments {
			if _, gone := drop[d.Index]; gone {
				continue
			}
			idx := d.Index
			if mv, ok := valid[d.Index]; ok {
				idx = mv.To
			}
			taken[idx]++
		}
		for from, mv := range valid {
			if taken[mv.To] > 1 {
				delete(valid, from)
				changed = true
			}
		}
	}
	if len(valid) == 0 && len(drop) == 0 {
		return nil, nil
	}

	var applied []DeadMove
	kept := fe.DeadSegments[:0]
	for _, d := range fe.DeadSegments {
		if mv, gone := drop[d.Index]; gone {
			applied = append(applied, mv)
			continue
		}
		if mv, ok := valid[d.Index]; ok {
			d.Index = mv.To
			if mv.Bytes > 0 {
				d.Bytes = mv.Bytes
			}
			applied = append(applied, mv)
		}
		kept = append(kept, d)
	}
	fe.DeadSegments = kept
	sortDeadSegments(fe)
	recomputeVerdictLocked(fe)
	if err := s.saveManifestLocked(nzbID, m); err != nil {
		return nil, err
	}
	return applied, nil
}

// PatchBytes returns the recovered bytes for a patched segment, if PAR2
// repair has already written one. The bytes are stored fully post-processed
// (final logical file bytes) - callers serve them as-is, with no further
// SegmentDataStart/trim handling.
func (s *Store) PatchBytes(nzbID, file string, segIndex int) ([]byte, bool) {
	mu := s.lockFor(nzbID)
	mu.Lock()
	m, err := s.loadManifestLocked(nzbID)
	mu.Unlock()
	if err != nil {
		return nil, false
	}
	fe := m.Files[file]
	if fe == nil {
		return nil, false
	}
	want := int64(-1)
	for _, d := range fe.DeadSegments {
		if d.Index == segIndex && d.Status == StatusPatched {
			want = expectedPatchLen(d)
			break
		}
	}
	if want < 0 {
		return nil, false
	}
	path, err := s.patchPath(nzbID, file, segIndex)
	if err != nil {
		return nil, false
	}
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return nil, false
	}
	if err == nil && (want == 0 || int64(len(data)) == want) {
		return data, true
	}
	// Missing or the wrong length: a crash after the rename can leave a
	// patch file empty or short under a manifest that says "patched".
	// Serving it would give the player a short segment, and nothing would
	// repair it again (sweeps and the reader skip patched segments).
	s.unpatchBroken(nzbID, file, segIndex)
	return nil, false
}

// expectedPatchLen is the length a patched record's blob must have: the
// PatchBytes WritePatch stored from len(data). Zero (a manifest written
// before PatchBytes existed) means unknown, and the length is not checked.
func expectedPatchLen(d DeadSegment) int64 {
	return d.PatchBytes
}

// unpatchBroken flips segIndex's patched record back to dead and removes
// its patch file, after PatchBytes found the file missing or the wrong
// length. The file is checked again under the lock, so a WritePatch that
// replaced it in the meantime is left alone.
func (s *Store) unpatchBroken(nzbID, file string, segIndex int) {
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	if s.isRejected(nzbID) {
		return
	}
	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return
	}
	fe := m.Files[file]
	if fe == nil {
		return
	}
	idx := -1
	for i := range fe.DeadSegments {
		if fe.DeadSegments[i].Index == segIndex && fe.DeadSegments[i].Status == StatusPatched {
			idx = i
			break
		}
	}
	if idx < 0 {
		return
	}
	want := expectedPatchLen(fe.DeadSegments[idx])
	path, err := s.patchPath(nzbID, file, segIndex)
	if err != nil {
		return
	}
	info, err := os.Stat(path)
	if err == nil && (want == 0 || info.Size() == want) {
		return
	}
	if err != nil && !os.IsNotExist(err) {
		return
	}
	got := int64(0)
	if err == nil {
		got = info.Size()
	}
	s.logger.Warn().Str("nzb", nzbID).Str("file", file).Int("segment", segIndex).
		Int64("patch_bytes", got).Int64("want_bytes", want).
		Msg("overlay: patch file missing or the wrong length; segment marked dead for repair")
	fe.DeadSegments[idx].Status = StatusDead
	fe.DeadSegments[idx].PatchBytes = 0
	recomputeVerdictLocked(fe)
	if err := s.saveManifestLocked(nzbID, m); err != nil {
		s.logger.Warn().Err(err).Str("nzb", nzbID).Msg("overlay: save manifest after unpatching a broken patch")
		return
	}
	_ = os.Remove(path)
}

// PatchedSegments returns the indices of file's segments PAR2 has written a
// patch for (one manifest read).
func (s *Store) PatchedSegments(nzbID, file string) []int {
	mu := s.lockFor(nzbID)
	mu.Lock()
	m, err := s.loadManifestLocked(nzbID)
	mu.Unlock()
	if err != nil {
		return nil
	}
	fe := m.Files[file]
	if fe == nil {
		return nil
	}
	var out []int
	for _, d := range fe.DeadSegments {
		if d.Status == StatusPatched {
			out = append(out, d.Index)
		}
	}
	return out
}

// WritePatch stores repaired bytes for segIndex and marks it patched. Called
// by the PAR2 repair worker (commit 4) once a segment's true bytes have been
// reconstructed and verified.
func (s *Store) WritePatch(nzbID, file string, segIndex int, data []byte) error {
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	// A PAR2 pass keeps running after its entry is deleted; its patch must
	// not re-create the torn-down overlay directory.
	if s.isRejected(nzbID) {
		return ErrEntryRejected
	}

	// Validate BEFORE writing anything. The patch's length comes from the
	// repair's segment geometry (Par2SegmentRef.Bytes, anchored on
	// FileDesc.Length); the reader will lay it into a slot sized by its own
	// geometry (NZBSegment.Bytes). Those are independent computations, and
	// when the yEnc source-size probe has succeeded they genuinely differ -
	// measured at +3-7KB on a 768000-byte article. A patch of the wrong
	// length is not merely useless (SegmentCache.Put now refuses it): if it
	// were persisted, the record would flip to StatusPatched and the file
	// would report itself repaired while playback still failed.
	//
	// Bytes on the existing StatusDead record is exactly the number to check
	// against - RecordDead stored the reader's own SegmentDataSize there.
	// Only check when we have one; a patch for a segment with no prior record
	// (or no recorded length) can't be validated, and refusing it would be a
	// regression rather than a safeguard.
	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return err
	}
	fe := fileEntryLocked(m, file)
	idx := -1
	for i := range fe.DeadSegments {
		if fe.DeadSegments[i].Index == segIndex {
			idx = i
			break
		}
	}
	if idx >= 0 {
		if want := fe.DeadSegments[idx].Bytes; want > 0 && int64(len(data)) != want {
			return fmt.Errorf("patch for segment %d is %d bytes but the reader's slot is %d (%w by %+d; refusing to record a patch that cannot be served)",
				segIndex, len(data), want, ErrPatchGeometry, int64(len(data))-want)
		}
	}

	dir, err := s.entryDir(nzbID)
	if err != nil {
		return err
	}
	path, err := s.patchPath(nzbID, file, segIndex)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(dir, path, data); err != nil {
		return err
	}

	if idx >= 0 {
		fe.DeadSegments[idx].Status = StatusPatched
		fe.DeadSegments[idx].PatchBytes = int64(len(data))
	} else {
		fe.DeadSegments = append(fe.DeadSegments, DeadSegment{
			Index: segIndex, Bytes: int64(len(data)), Status: StatusPatched,
			PatchBytes: int64(len(data)),
		})
		sortDeadSegments(fe)
	}
	recomputeVerdictLocked(fe)
	return s.saveManifestLocked(nzbID, m)
}

// Verdict returns file's current damage verdict (clean if it has never had a
// dead segment recorded).
func (s *Store) Verdict(nzbID, file string) Verdict {
	mu := s.lockFor(nzbID)
	mu.Lock()
	m, err := s.loadManifestLocked(nzbID)
	mu.Unlock()
	if err != nil {
		return VerdictClean
	}
	fe := m.Files[file]
	if fe == nil {
		return VerdictClean
	}
	return fe.Verdict
}

// SetCoverageFraction records the fraction of the file's segments that the
// damage sampler verified. Persisted so the API/GUI can show the coverage
// context alongside the damage ratio.
func (s *Store) SetCoverageFraction(nzbID, file string, frac float64) error {
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	if s.isRejected(nzbID) {
		return nil
	}

	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return err
	}
	fe := m.Files[file]
	if fe == nil {
		return nil
	}
	fe.CoverageFraction = frac
	return s.saveManifestLocked(nzbID, m)
}

// PendingRepair returns, for every file in nzbID's manifest with at least
// one non-patched (dead or padded) segment, that file's dead segments -
// patched ones are excluded, since they're already fixed. Returns an empty
// map (not an error) if nzbID has no manifest yet or nothing pending. Used
// by the PAR2 repair job to discover what needs reconstructing without
// having observed every RecordDead/Decide call itself.
func (s *Store) PendingRepair(nzbID string) (map[string][]DeadSegment, error) {
	mu := s.lockFor(nzbID)
	mu.Lock()
	m, err := s.loadManifestLocked(nzbID)
	mu.Unlock()
	if err != nil {
		return nil, err
	}

	out := make(map[string][]DeadSegment)
	for file, fe := range m.Files {
		var pending []DeadSegment
		for _, d := range fe.DeadSegments {
			if d.Status != StatusPatched {
				pending = append(pending, d)
			}
		}
		if len(pending) > 0 {
			out[file] = pending
		}
	}
	return out, nil
}

// ListNZBIDs returns every nzbID with a directory under the store root (i.e.
// any recorded overlay state - dead segments and/or patches), unsorted.
// Empty (nil error) if the root doesn't exist yet (nothing has ever been
// recorded). Used by the overlay management API to enumerate every entry
// with overlay state without the caller needing to already know which
// entries have any.
func (s *Store) ListNZBIDs() ([]string, error) {
	if s == nil {
		return nil, nil
	}
	entries, err := os.ReadDir(s.root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("overlay: list entries: %w", err)
	}
	ids := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			ids = append(ids, e.Name())
		}
	}
	return ids, nil
}

// GetManifest returns nzbID's full manifest (every file's dead segments and
// verdict) - an empty one, not an error, if nzbID has no overlay state yet.
// A public, locked wrapper around loadManifestLocked for read-only
// introspection callers (the overlay management API) that need more than
// PendingRepair's already-narrowed view.
func (s *Store) GetManifest(nzbID string) (*Manifest, error) {
	if s == nil {
		return &Manifest{Version: manifestVersion, Files: make(map[string]*FileEntry)}, nil
	}
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	return s.loadManifestLocked(nzbID)
}

// DiskUsage returns nzbID's real on-disk byte totals: patchBytes sums every
// patch_*.bin blob (PAR2-repaired segment data written by WritePatch), and
// manifestBytes is the manifest.json file's own size. Both are 0 (nil error)
// if nzbID has no overlay directory on disk.
func (s *Store) DiskUsage(nzbID string) (patchBytes, manifestBytes int64, err error) {
	if s == nil {
		return 0, 0, nil
	}
	dir, err := s.entryDir(nzbID)
	if err != nil {
		return 0, 0, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0, nil
		}
		return 0, 0, fmt.Errorf("overlay: disk usage: %w", err)
	}
	for _, e := range entries {
		info, ierr := e.Info()
		if ierr != nil {
			continue
		}
		switch {
		case e.Name() == manifestFileName:
			manifestBytes = info.Size()
		case strings.HasPrefix(e.Name(), "patch_"):
			patchBytes += info.Size()
		}
	}
	return patchBytes, manifestBytes, nil
}

// FilePatchBytes returns the real on-disk size of every patch blob written
// for file's patched segments, given its FileEntry (as returned by
// GetManifest). Missing blobs (already reclaimed, or never flushed) are
// skipped rather than erroring.
func (s *Store) FilePatchBytes(nzbID, file string, fe *FileEntry) int64 {
	if s == nil || fe == nil {
		return 0
	}
	var total int64
	for _, d := range fe.DeadSegments {
		if d.Status != StatusPatched {
			continue
		}
		path, err := s.patchPath(nzbID, file, d.Index)
		if err != nil {
			return 0
		}
		if info, err := os.Stat(path); err == nil {
			total += info.Size()
		}
	}
	return total
}

// EntryExists reports whether nzbID has an overlay directory on disk.
func (s *Store) EntryExists(nzbID string) bool {
	if s == nil {
		return false
	}
	dir, err := s.entryDir(nzbID)
	if err != nil {
		return false
	}
	_, err = os.Stat(dir)
	return err == nil
}

// DeleteEntry removes nzbID's entire overlay directory (manifest + every
// patch blob). Called wherever a stored NZB record is torn down - keyed by
// nzbID (unique), avoiding the name-twin hazard the DFS cache has.
func (s *Store) DeleteEntry(nzbID string) error {
	dir, err := s.entryDir(nzbID)
	if err != nil {
		return err
	}
	mu := s.lockFor(nzbID)
	mu.Lock()
	var removed map[string][]DeadSegment
	if s.damageClearedNotify.Load() != nil {
		if m, lerr := s.loadManifestLocked(nzbID); lerr == nil {
			for name, fe := range m.Files {
				if segs := unpatchedOf(fe); len(segs) > 0 {
					if removed == nil {
						removed = make(map[string][]DeadSegment)
					}
					removed[name] = segs
				}
			}
		}
	}
	s.dropPendingLocked(nzbID)
	err = os.RemoveAll(dir)
	s.bumpManifestGen(nzbID)
	mu.Unlock()
	// The mutex stays in s.locks: goroutines may still hold or wait on it,
	// and deleting it let a later lockFor mint a second mutex for the same
	// nzbID, so writers under the two could lose each other's updates.

	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("overlay: delete entry: %w", err)
	}
	s.notifyDamageCleared(nzbID, removed)
	return nil
}

// ClearFileDamage removes dead and padded segment records from file's
// FileEntry and resets its verdict to clean, while preserving any patched
// segments (PAR2-recovered real bytes). If no patched segments remain the
// FileEntry is removed entirely (same as DeleteFile for the no-patch case).
// Returns patchesPreserved=true when at least one patched segment was kept.
func (s *Store) ClearFileDamage(nzbID, file string) (patchesPreserved bool, err error) {
	if s == nil {
		return false, nil
	}
	var cleared []DeadSegment
	patchesPreserved, err = s.clearFileDamage(nzbID, file, &cleared)
	if err == nil && len(cleared) > 0 {
		s.notifyDamageCleared(nzbID, map[string][]DeadSegment{file: cleared})
	}
	return patchesPreserved, err
}

// clearFileDamage is ClearFileDamage under the entry's lock; it sets
// *cleared to the non-patched records it removed.
func (s *Store) clearFileDamage(nzbID, file string, cleared *[]DeadSegment) (patchesPreserved bool, err error) {
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()

	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return false, err
	}
	fe, ok := m.Files[file]
	if !ok {
		return false, nil
	}
	*cleared = unpatchedOf(fe)

	var patched []DeadSegment
	for _, d := range fe.DeadSegments {
		if d.Status == StatusPatched {
			patched = append(patched, d)
		}
	}

	if len(patched) == 0 {
		delete(m.Files, file)
		if len(m.Files) == 0 {
			dir, dirErr := s.entryDir(nzbID)
			if dirErr != nil {
				return false, dirErr
			}
			s.dropPendingLocked(nzbID)
			rmErr := os.RemoveAll(dir)
			s.bumpManifestGen(nzbID)
			if rmErr != nil && !os.IsNotExist(rmErr) {
				return false, fmt.Errorf("overlay: clear file damage (last in entry): %w", rmErr)
			}
			return false, nil
		}
		return false, s.saveManifestLocked(nzbID, m)
	}

	fe.DeadSegments = patched
	fe.Verdict = VerdictClean
	fe.CoverageFraction = 0
	return true, s.saveManifestLocked(nzbID, m)
}

// UnfailRepaired clears the Failed verdict of every file of nzbID whose
// recorded damage is now all patched, and returns those files.
// recomputeVerdictLocked keeps Failed through WritePatch, so a file PAR2 had
// fully repaired stayed Failed; with nothing pending, par2Usable then says
// no, and the playback policy re-grabbed the file PAR2 had just fixed. A file
// with any segment still dead or padded keeps its verdict.
func (s *Store) UnfailRepaired(nzbID string) ([]string, error) {
	if s == nil {
		return nil, nil
	}
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()
	if s.isRejected(nzbID) {
		return nil, nil
	}

	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return nil, err
	}
	var cleared []string
	for name, fe := range m.Files {
		if fe.Verdict != VerdictFailed || len(fe.DeadSegments) == 0 {
			continue
		}
		allPatched := true
		for _, d := range fe.DeadSegments {
			if d.Status != StatusPatched {
				allPatched = false
				break
			}
		}
		if !allPatched {
			continue
		}
		fe.Verdict = VerdictClean
		cleared = append(cleared, name)
	}
	if len(cleared) == 0 {
		return nil, nil
	}
	sort.Strings(cleared)
	return cleared, s.saveManifestLocked(nzbID, m)
}

// DeleteFile removes file's overlay record (dead segments + verdict) from
// nzbID's manifest and every patch blob written for it, without touching any
// other file recorded against the same nzbID. If file was the manifest's
// only entry, the whole directory is removed (equivalent to DeleteEntry).
// Used by the overlay management API's "reclaim disk" action, which must not
// discard a sibling file's still-live damage record just because one file in
// the release is fine now.
//
// removed reports whether there was actually anything to delete: false with
// a nil error means the call ran cleanly but found no matching record (a
// no-op, not a failure) - callers must not treat that as success. A non-nil
// err means the delete itself failed (e.g. I/O error), independent of
// whether a record existed.
func (s *Store) DeleteFile(nzbID, file string) (removed bool, err error) {
	if s == nil {
		return false, nil
	}
	var cleared []DeadSegment
	removed, err = s.deleteFile(nzbID, file, &cleared)
	if removed && err == nil && len(cleared) > 0 {
		s.notifyDamageCleared(nzbID, map[string][]DeadSegment{file: cleared})
	}
	return removed, err
}

// deleteFile is DeleteFile under the entry's lock; it sets *cleared to the
// non-patched records it removed.
func (s *Store) deleteFile(nzbID, file string, cleared *[]DeadSegment) (removed bool, err error) {
	mu := s.lockFor(nzbID)
	mu.Lock()
	defer mu.Unlock()

	m, err := s.loadManifestLocked(nzbID)
	if err != nil {
		return false, err
	}
	fe, ok := m.Files[file]
	if !ok {
		return false, nil
	}
	*cleared = unpatchedOf(fe)
	for _, d := range fe.DeadSegments {
		if d.Status == StatusPatched {
			if path, err := s.patchPath(nzbID, file, d.Index); err == nil {
				_ = os.Remove(path)
			}
		}
	}
	delete(m.Files, file)

	if len(m.Files) == 0 {
		dir, err := s.entryDir(nzbID)
		if err != nil {
			return false, err
		}
		s.dropPendingLocked(nzbID)
		err = os.RemoveAll(dir)
		s.bumpManifestGen(nzbID)
		if err != nil && !os.IsNotExist(err) {
			return false, fmt.Errorf("overlay: delete file (last in entry): %w", err)
		}
		return true, nil
	}
	if err := s.saveManifestLocked(nzbID, m); err != nil {
		return false, err
	}
	return true, nil
}

// ShouldLogPad reports whether this is the first time (this process) that
// (nzbID, file, segIndex) has been padded, atomically marking it logged.
func (s *Store) ShouldLogPad(nzbID, file string, segIndex int) bool {
	key := nzbID + "\x00" + file + "\x00" + strconv.Itoa(segIndex)
	_, loaded := s.loggedPads.LoadOrStore(key, struct{}{})
	return !loaded
}

// videoContainerExts gates the padding policy: only these extensions are
// eligible to be padded/degraded. Every other file type fails immediately on
// a confirmed-dead segment, exactly like today.
var videoContainerExts = map[string]struct{}{
	".mkv": {}, ".mp4": {}, ".avi": {}, ".ts": {}, ".m2ts": {}, ".mov": {}, ".wmv": {},
}

// IsVideoContainer reports whether filename's extension is eligible for
// playback padding.
func IsVideoContainer(filename string) bool {
	ext := strings.ToLower(filepath.Ext(filename))
	_, ok := videoContainerExts[ext]
	return ok
}
