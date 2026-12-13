package manager

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/par2"
)

const (
	// par2BackoffBase is the first retry delay after a transient failure,
	// doubling each subsequent consecutive failure (5m, 10m, 20m, ...) up to
	// par2BackoffCap - replaces the previous behavior of re-attempting on
	// every triggering event (a playback read of the still-padded segment,
	// or the next repair sweep pass), which for a job that itself takes
	// ~15-20 minutes to fail (a full sequential streaming pass over the
	// release before concluding there's nothing usable) meant a near-constant
	// hammer of provider bandwidth for an attempt very likely to fail the
	// same way again immediately.
	par2BackoffBase = 5 * time.Minute
	// par2BackoffCap bounds how long automatic retries ever back off to.
	par2BackoffCap = 6 * time.Hour
	// par2BackoffMaxShift bounds the doubling exponent so the shift itself
	// never overflows time.Duration - par2BackoffBase<<11 already exceeds
	// par2BackoffCap by a wide margin, so anything beyond this just clamps.
	par2BackoffMaxShift = 11
	// par2SuspectAttemptLimit is how many consecutive attempts a suspect
	// failure (see par2FailureClass.suspect) gets before it is taken at its
	// word and made terminal: 5m, 10m and 20m of backoff between them.
	par2SuspectAttemptLimit = 3
	// par2UnconfirmedPairingLimit is how many consecutive attempts may end on
	// the same posted file's unconfirmed pairing (see par2UnconfirmedPairing)
	// before the outcome is terminal: a file none of whose slices can be
	// read is never confirmed by another pass.
	par2UnconfirmedPairingLimit = 3
	// par2TransportShortfallLimit is how many consecutive attempts may end on
	// the same transient shortfall (see par2TransportShortfall) before the
	// outcome is terminal, provided the first of them is at least
	// par2TransportShortfallWindow old. PAR2 articles that time out or reset
	// on every provider pass after pass for that long are not coming back on
	// the next one.
	par2TransportShortfallLimit = 6
	// par2TransportShortfallWindow is how long the same transient shortfall
	// must keep coming back before it can turn terminal. The backoff puts
	// six passes about 2.5 hours apart from the first, which a provider
	// outage can outlast; a whole day cannot be that.
	par2TransportShortfallWindow = 24 * time.Hour
)

// par2BackoffDuration returns how long to wait before the next automatic
// retry, given attemptCount consecutive failures (1 = the first failure).
func par2BackoffDuration(attemptCount int) time.Duration {
	if attemptCount <= 0 {
		return 0
	}
	shift := attemptCount - 1
	if shift > par2BackoffMaxShift {
		shift = par2BackoffMaxShift
	}
	d := par2BackoffBase * time.Duration(uint64(1)<<uint(shift))
	if d <= 0 || d > par2BackoffCap {
		return par2BackoffCap
	}
	return d
}

// name is the class for the log: transient, suspect, terminal, or
// terminal_after_suspect (a suspect failure that recurred past
// par2SuspectAttemptLimit).
func (c par2FailureClass) name() string {
	switch {
	case c.terminal && c.suspect:
		return "terminal_after_suspect"
	case c.terminal:
		return "terminal"
	case c.suspect:
		return "suspect"
	default:
		return "transient"
	}
}

// par2FailureClass is the outcome of classifyPar2Failure.
type par2FailureClass struct {
	// terminal means retrying can never succeed without external state
	// changing (new PAR2 data being posted, the Arr re-acquiring the
	// release) - the automatic path must stop re-enqueuing entirely, and the
	// overlay management API surfaces this file as "unrepairable (reason)"
	// with only a manual retry allowed (which always re-evaluates from
	// scratch - see Par2Repair.Enqueue).
	terminal bool
	// reason is the human-readable classification, surfaced verbatim in the
	// persisted Par2RepairState.TerminalReason and the overlay list.
	reason string
	// suspect marks a failure that looks terminal but can be manufactured by
	// this code rather than the posting: intact slices failing their
	// checksum, or articles decoding shorter than the geometry expected.
	// Both were produced on a wholly intact release by estimated article
	// boundaries (Deep in Orbit S02E01, 2026-09-22), so neither is trusted on
	// a single attempt. It backs off like a transient failure and becomes
	// terminal after par2SuspectAttemptLimit consecutive attempts, which a
	// genuinely damaged posting reaches while a transient cause (a provider
	// serving a bad copy) gets a chance to clear.
	suspect bool
}

// par2Class is the retry class runRepair gives a failure it builds itself
// (see par2Failure): transient backs off and retries, suspect backs off and
// turns terminal after par2SuspectAttemptLimit, terminal stops automatic
// retries.
type par2Class uint8

const (
	par2Transient par2Class = iota + 1
	par2Suspect
	par2Terminal
)

// par2Classed is a failure that carries its own class. classifyPar2Failure
// takes the outermost one in the chain over anything its text says: the text
// carries names taken from the release (file names, PAR2 volume names), and a
// name containing "(transient:" or "recovery slice" must not flip a verdict.
type par2Classed interface {
	error
	par2Class() par2Class
}

// par2Failure is a runRepair failure with its class decided where it is
// built. The text is cause's, unchanged, and is for the log and the
// persisted reason only.
type par2Failure struct {
	class par2Class
	cause error
}

func (f *par2Failure) Error() string        { return f.cause.Error() }
func (f *par2Failure) Unwrap() error        { return f.cause }
func (f *par2Failure) par2Class() par2Class { return f.class }

// par2Fail gives err class; nil stays nil.
func par2Fail(class par2Class, err error) error {
	if err == nil {
		return nil
	}
	return &par2Failure{class: class, cause: err}
}

// par2Failf is fmt.Errorf with class.
func par2Failf(class par2Class, format string, args ...any) error {
	return &par2Failure{class: class, cause: fmt.Errorf(format, args...)}
}

// par2UnconfirmedPairing is the transient failure of a pass that withheld
// patches because posted file posted's pairing with its PAR2 file was not
// confirmed by a read (see unconfirmedPairingErr). recordPar2Outcome counts
// consecutive ones naming the same file.
type par2UnconfirmedPairing struct {
	par2Failure
	posted string
}

// par2TerminalSubstrings are runRepair failure messages that can never
// resolve themselves on a bare retry: no PAR2 data was ever retained for
// this release, every retained PAR2 file failed to fetch (recovery data
// confirmed gone, not merely slow), or the PAR2 index/posted-file mapping
// is structurally inconsistent with what's on disk. runRepair's own exits
// carry their class (see par2Failure); this list is the fallback for an
// untyped error, and the phrases stay in those exits' text for the log.
// Anything NOT matched here defaults to
// transient (backed off, not given up on) - a false "transient" costs an
// extra backed-off retry; a false "terminal" would silently stop ever
// trying again, which is the worse mistake to risk.
var par2TerminalSubstrings = []string{
	"no PAR2 data available",
	"no PAR2 data and backfill failed",
	"no PAR2 recovery volumes retained",
	"failed to fetch any PAR2 file",
	"no posted file matched the PAR2 recovery set",
	"match posted files:",
	"is not part of any matched posted file",
	"no posted-file fetcher for file",
	"map dead segment",
	"exceeds the",
	"recovery slices fetched/available",
	"recovery slice",
	"parse PAR2 index",
	// A release with several recovery sets where no damaged file belongs to
	// exactly one of them (see choosePar2Set): no pass can pick a set to
	// repair with, so retrying cannot help.
	"could not be tied to one of the release's",
	// An intact slice confirmed missing across every provider (a hard 430,
	// not a timeout) pushed the damaged set beyond what recovery data can
	// cover - see runRepair's retry loop. No amount of retrying fixes a
	// genuinely-gone article; only new PAR2/source data posted later could.
	"more damage than recorded",
	// Same failure, but caught when a transient (non-notFound) repairErr
	// aborts the round first while genuine not-found slices had already
	// accumulated in this or a prior round - see the round-cap return in
	// runRepair. The typed nntp.IsArticleNotFoundError check above can't
	// see this case because repairErr itself isn't an nntp.Error here.
	"confirmed missing across every provider",
	// The same, for intact articles every provider serves CRC-bad (see
	// causeCorrupt): no retry fetches a good copy.
	"corrupt on every provider",
	// The solve rebuilt a dead segment but its patch cannot be placed: the
	// reader's slot and the posted article disagree (see
	// writeRecordedPatches). Every pass cuts the same bytes into the same
	// slot, so a retry repeats the full read only to be refused again.
	"cannot be patched: reader slot and article disagree",
}

// par2SuspectSubstrings are failures classified suspect (see
// par2FailureClass.suspect) rather than terminal outright. The short-read
// half of runRepair's round-cap return - every unreadable slice was a backing
// article that decoded to fewer bytes than its recorded size, with no
// confirmed 430 among them (see deadCause) - used to be terminal. Spurious
// short reads did reappear on a healthy release: estimated article
// boundaries (fixed by postedFileFetcher.resolveGeometry) put them there.
var par2SuspectSubstrings = []string{
	"decoded shorter than their recorded size",
	// An intact slice whose fetched bytes failed their IFSC (par2.RepairWith
	// skips and reports it rather than accumulating it): a mis-served copy
	// or a drifted boundary, not proof the posting is damaged.
	"failed their PAR2 checksum",
}

// classifyPar2Failure decides whether err (a runRepair failure) should back
// off and retry automatically, or stop trying entirely until a manual
// repair-now. A context deadline/cancellation - the job simply ran out of
// time or was shut down mid-pass, proving nothing about whether the data is
// actually available - is always transient.
func classifyPar2Failure(err error) par2FailureClass {
	if err == nil {
		return par2FailureClass{}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return par2FailureClass{}
	}
	if errors.Is(err, par2.ErrChecksumMismatch) {
		if par2.IsIntactChecksumAbort(err) {
			return par2FailureClass{suspect: true, reason: "intact slices failed their own checksum (CRC canary) - offset mapping or a mis-served copy"}
		}
		return par2FailureClass{terminal: true, reason: "checksum verification failed (CRC canary) - retained recovery/intact data can't be trusted"}
	}
	// A partial not-found (a provider gave no answer) is not confirmed: the
	// class, or the text, decides below.
	if nntp.IsArticleNotFoundError(err) && !nntp.IsPartialNotFound(err) {
		return par2FailureClass{terminal: true, reason: "source article(s) confirmed missing across every provider"}
	}
	msg := err.Error()
	// A failure that carries its class: the class decides, not the text.
	// After the typed checks above, which a classed wrapper does not hide
	// (a 430 under a transient-tagged error stays terminal, a cancelled
	// parse under a terminal one stays transient).
	var classed par2Classed
	if errors.As(err, &classed) {
		switch classed.par2Class() {
		case par2Terminal:
			return par2FailureClass{terminal: true, reason: msg}
		case par2Suspect:
			return par2FailureClass{suspect: true, reason: msg}
		default:
			return par2FailureClass{}
		}
	}
	// Untyped errors (from other packages, or not yet converted) fall back to
	// the text.
	//
	// An error runRepair explicitly tagged "(transient: ...)" is a
	// structurally-terminal-looking failure (no posted-file fetcher, dead
	// segment not in any matched file) whose actual cause this pass was a
	// fetch/hash failure during posted-file matching - retrying can fetch
	// the bytes and match the file. This tag always wins over the terminal
	// substring list below.
	if strings.Contains(msg, "(transient:") {
		return par2FailureClass{}
	}
	// A PAR2 index parse that failed on a packet MD5 mismatch (see
	// par2.walkPackets) is far more likely a mis-served or mis-decoded
	// article during the volume fetch than genuine structural corruption:
	// fetchWholePar2File does no length check, no per-article retry, and
	// caches nothing, so a bare retry re-fetches from scratch and can clear
	// it. Genuinely structural parse failures ("no Main packet found", "no
	// PAR2 packets found in any source", "belongs to a different recovery
	// set") use different messages and still fall through to terminal via
	// the "parse PAR2 index" substring below. Must precede that loop.
	if strings.Contains(msg, "packet MD5 mismatch") {
		return par2FailureClass{}
	}
	// A suspect cause is checked before the terminal list: when the repair's
	// early stop fires, the round-cap error wraps "more than the N spare
	// recovery slices can cover", which matched the terminal "recovery slice"
	// entry and made a short-read or bad-checksum failure terminal on its
	// first attempt. A cause proving the data really is gone still makes the
	// mix terminal.
	if !strings.Contains(msg, "confirmed missing across every provider") && !strings.Contains(msg, "corrupt on every provider") {
		for _, s := range par2SuspectSubstrings {
			if strings.Contains(msg, s) {
				return par2FailureClass{suspect: true, reason: msg}
			}
		}
	}
	for _, s := range par2TerminalSubstrings {
		if strings.Contains(msg, s) {
			return par2FailureClass{terminal: true, reason: msg}
		}
	}
	return par2FailureClass{}
}

// par2OutcomeClass is classifyPar2Failure for the attempts-th consecutive
// failure: a suspect failure turns terminal once it has recurred
// par2SuspectAttemptLimit times.
func par2OutcomeClass(err error, attempts int) par2FailureClass {
	class := classifyPar2Failure(err)
	if class.suspect && attempts >= par2SuspectAttemptLimit {
		class.terminal = true
		class.reason = fmt.Sprintf("%s (after %d attempts)", class.reason, attempts)
	}
	return class
}

// par2ShouldAutoEnqueue reports whether nzbID's persisted repair state
// permits an automatic (non-manual) enqueue right now: no state yet, or the
// last outcome wasn't terminal and any backoff window has elapsed. Only
// consulted by Enqueue - the automatic-trigger primitive - never by RunNow,
// so a manual "repair now" always overrides and re-evaluates from scratch
// regardless of prior terminal/backoff state.
func (p *Par2Repair) par2ShouldAutoEnqueue(nzbID string) bool {
	state, err := p.manager.storage.GetPar2RepairState(nzbID)
	if err != nil || state == nil {
		return true
	}
	if state.Terminal {
		p.logger.Debug().Str("entry", nzbID).Str("reason", state.TerminalReason).
			Msg("par2 repair: skipping auto-enqueue, marked unrepairable (terminal) - use manual repair now to retry")
		return false
	}
	if !state.NextRetryAt.IsZero() && time.Now().Before(state.NextRetryAt) {
		p.logger.Debug().Str("entry", nzbID).Time("next_retry_at", state.NextRetryAt).
			Msg("par2 repair: skipping auto-enqueue, still in backoff window")
		return false
	}
	return true
}

// recordPar2Outcome updates nzbID's persisted repair state after one
// attempt (automatic or manual - RunNow's attempts update this exactly the
// same way, so a manual retry's own outcome is what determines whether
// future AUTOMATIC attempts resume). A nil err (success) clears all
// backoff/terminal state entirely - best-effort, logged not returned, since
// a state-tracking failure must never affect the repair pass itself.
//
// It returns the failure's classification for this attempt (see
// par2OutcomeClass), which is what the persisted state records.
func (p *Par2Repair) recordPar2Outcome(nzbID string, err error, deadSegmentsDiscovered int) par2FailureClass {
	if err == nil {
		// Only clear a state that exists: a first-attempt success has none,
		// and deleting it logged "key not found" on every one.
		if st, gerr := p.manager.storage.GetPar2RepairState(nzbID); gerr == nil && st != nil {
			if derr := p.manager.storage.DeletePar2RepairState(nzbID); derr != nil {
				p.logger.Debug().Err(derr).Str("entry", nzbID).Msg("par2 repair: failed to clear repair state after success")
			}
		}
		return par2FailureClass{}
	}

	state, gerr := p.manager.storage.GetPar2RepairState(nzbID)
	if gerr != nil || state == nil {
		state = &storage.Par2RepairState{NzbID: nzbID}
	}
	state.LastAttempt = time.Now()
	state.AttemptCount++
	state.LastError = err.Error()
	state.DeadSegmentsDiscovered = deadSegmentsDiscovered
	if classifyPar2Failure(err).suspect {
		state.SuspectCount++
	}

	// The suspect limit counts suspect failures only: a transient failure
	// (a timeout) says nothing about whether the suspect cause recurs.
	class := par2OutcomeClass(err, state.SuspectCount)

	// An unconfirmed pairing is transient because a pass that reads one
	// slice of the file confirms it. When the same file comes back
	// par2UnconfirmedPairingLimit times in a row, no read is coming: only a
	// re-grab replaces the file.
	var unconfirmed *par2UnconfirmedPairing
	if errors.As(err, &unconfirmed) {
		if state.UnconfirmedFile == unconfirmed.posted {
			state.UnconfirmedCount++
		} else {
			state.UnconfirmedFile, state.UnconfirmedCount = unconfirmed.posted, 1
		}
		if !class.terminal && state.UnconfirmedCount >= par2UnconfirmedPairingLimit {
			class.terminal = true
			class.reason = fmt.Sprintf("posted file %q can never be confirmed against its PAR2 file: re-grab the release", unconfirmed.posted)
		}
	} else {
		state.UnconfirmedFile, state.UnconfirmedCount = "", 0
	}

	// A shortfall left by PAR2 fetches that failed without a 430 is
	// transient: the data may still be there. The same shortfall (same
	// damaged and fetched counts) par2TransportShortfallLimit times in a row,
	// over at least par2TransportShortfallWindow, means it is not coming
	// back: only a re-grab replaces the release.
	var shortfall *par2TransportShortfall
	if errors.As(err, &shortfall) {
		if state.ShortfallReason == shortfall.shortfall && !state.ShortfallSince.IsZero() {
			state.ShortfallCount++
		} else {
			state.ShortfallReason, state.ShortfallCount, state.ShortfallSince = shortfall.shortfall, 1, state.LastAttempt
		}
		if !class.terminal && state.ShortfallCount >= par2TransportShortfallLimit &&
			state.LastAttempt.Sub(state.ShortfallSince) >= par2TransportShortfallWindow {
			class.terminal = true
			class.reason = fmt.Sprintf("%s (the same shortfall %d passes in a row since %s: re-grab the release)",
				err.Error(), state.ShortfallCount, state.ShortfallSince.UTC().Format(time.RFC3339))
		}
	} else {
		state.ShortfallReason, state.ShortfallCount, state.ShortfallSince = "", 0, time.Time{}
	}

	state.Terminal = class.terminal
	if class.terminal {
		state.TerminalReason = class.reason
		state.NextRetryAt = time.Time{}
	} else {
		state.TerminalReason = ""
		state.NextRetryAt = time.Now().Add(par2BackoffDuration(state.AttemptCount))
	}

	if serr := p.manager.storage.SavePar2RepairState(state); serr != nil {
		p.logger.Debug().Err(serr).Str("entry", nzbID).Msg("par2 repair: failed to persist repair state")
	}
	if class.terminal {
		p.manager.markHealthDirty(nzbID, "par2_terminal")
	}
	return class
}
