package reader

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// forceMissingMessageIDs is a one-time (per process), test-only set of
// message IDs the fetch layer treats as permanently missing (as if every
// provider had returned 430), without ever attempting a real NNTP fetch.
// Populated once at startup from DECYPHARR_FORCE_MISSING_SEGMENTS
// (comma-separated message IDs); empty/unset in production, so this is a
// no-op there. Lets E2E tests exercise padding/PAR2 repair deterministically
// instead of depending on an actually-broken article somewhere upstream.
var forceMissingMessageIDs = sync.OnceValue(func() map[string]struct{} {
	raw := os.Getenv("DECYPHARR_FORCE_MISSING_SEGMENTS")
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	set := make(map[string]struct{})
	for _, id := range strings.Split(raw, ",") {
		id = strings.TrimSpace(id)
		if id != "" {
			set[id] = struct{}{}
		}
	}
	return set
})

func isForcedMissing(messageID string) bool {
	set := forceMissingMessageIDs()
	if len(set) == 0 {
		return false
	}
	_, ok := set[messageID]
	return ok
}

// maxDownloadTimeoutStreak is how many consecutive DownloadTimeout expiries on
// the SAME segment are tolerated before it is treated as unfetchable and handed
// to the confirmed-missing path (pad + queue a repair), exactly as a 430 is.
//
// Why this exists: an article that times out instead of returning 430 was
// previously retried forever. doFetch's cancel/deadline branch calls
// ReleaseFetching, which resets the slot to Empty WITHOUT MarkFailed, so the
// segment was never classified, never padded and never queued for repair - the
// next read simply started over. Observed live on Grant S04E10 segment 139
// (~100MB): reads spanning it blocked until DFS's 90s no-progress watchdog
// killed them, and because a stall is transient by design the downloader's
// error budget was wiped every 2 minutes. The file looped for 55 minutes and
// could never reach repair, while every neighbouring offset read in under 1.5s.
//
// How fast this escalates, for the DFS playback path: within one DFS stream
// attempt, fetchWithRetry's first try hits the 60s DownloadTimeout while the
// caller is still alive (so it counts), and its second try is cut short by the
// 90s no-progress watchdog (so it does not). That is exactly ONE increment per
// DFS stream attempt, and DFS makes 3 of those per `download error` cycle - so
// a wedged segment escalates inside the FIRST cycle, roughly 4.5 minutes in,
// instead of looping for the better part of an hour.
//
// 3 is deliberately conservative: a merely slow segment gets three full
// DownloadTimeout windows to land, and any success clears the streak.
const maxDownloadTimeoutStreak = 3

// bodyIdleDivisor sets a fetch's body idle deadline to DownloadTimeout
// divided by it (20 s of the default 60 s): a provider that stops sending,
// before the status line or partway through the body, then fails inside
// the fetch's window and failover asks the next provider. At the full
// NNTP idle deadline (60 s plus the janitor's sweep) DownloadTimeout ran
// out first, and every try began on the stalled provider again.
const bodyIdleDivisor = 3

// segmentTimeouts is what the timed-out fetches of one segment heard:
// the providers that timed out on it (the next fetch asks them last) and
// every provider that gave any outcome for it (the pad waits for them all).
type segmentTimeouts struct {
	timedOut []string
	heard    []string
}

// noteDownloadTimeout records one DownloadTimeout expiry for segIdx and returns
// the resulting consecutive count.
func (sf *SegmentFetcher) noteDownloadTimeout(segIdx int) int {
	sf.timeoutStreakMu.Lock()
	defer sf.timeoutStreakMu.Unlock()
	sf.timeoutStreak[segIdx]++
	return sf.timeoutStreak[segIdx]
}

// noteTimeoutOutcomes adds what each provider answered in one timed-out
// fetch of segIdx to its record.
func (sf *SegmentFetcher) noteTimeoutOutcomes(segIdx int, outcomes []nntp.ProviderOutcome) {
	if len(outcomes) == 0 {
		return
	}
	sf.timeoutStreakMu.Lock()
	defer sf.timeoutStreakMu.Unlock()
	if sf.timeoutHosts == nil {
		sf.timeoutHosts = make(map[int]*segmentTimeouts)
	}
	rec := sf.timeoutHosts[segIdx]
	if rec == nil {
		rec = &segmentTimeouts{}
		sf.timeoutHosts[segIdx] = rec
	}
	for _, o := range outcomes {
		if o.Kind == "timeout" && !slices.Contains(rec.timedOut, o.Host) {
			rec.timedOut = append(rec.timedOut, o.Host)
		}
		if !slices.Contains(rec.heard, o.Host) {
			rec.heard = append(rec.heard, o.Host)
		}
	}
}

// timedOutHosts returns the providers that timed out on segIdx since its
// last success, for the next fetch to ask last.
func (sf *SegmentFetcher) timedOutHosts(segIdx int) []string {
	sf.timeoutStreakMu.Lock()
	defer sf.timeoutStreakMu.Unlock()
	if rec := sf.timeoutHosts[segIdx]; rec != nil {
		return slices.Clone(rec.timedOut)
	}
	return nil
}

// noteForeignBody records that host served a different upload's article for
// one of this file's segments; see foreignHosts.
func (sf *SegmentFetcher) noteForeignBody(host string) {
	sf.foreignHostsMu.Lock()
	defer sf.foreignHostsMu.Unlock()
	if !slices.Contains(sf.foreignHosts, host) {
		sf.foreignHosts = append(sf.foreignHosts, host)
	}
}

// noteRightBody records that host served this file's own article for a
// segment, so it is no longer asked last for the file's other segments.
func (sf *SegmentFetcher) noteRightBody(host string) {
	sf.foreignHostsMu.Lock()
	defer sf.foreignHostsMu.Unlock()
	if i := slices.Index(sf.foreignHosts, host); i >= 0 {
		sf.foreignHosts = slices.Delete(sf.foreignHosts, i, i+1)
	}
}

// foreignBodyHosts returns the providers that served a different upload's
// article for this file, for the fetches to ask last.
func (sf *SegmentFetcher) foreignBodyHosts() []string {
	sf.foreignHostsMu.Lock()
	defer sf.foreignHostsMu.Unlock()
	return slices.Clone(sf.foreignHosts)
}

// unheardProviders returns the configured providers no timed-out fetch of
// segIdx has had an outcome from (nil without a client).
func (sf *SegmentFetcher) unheardProviders(segIdx int) []string {
	if sf.client == nil {
		return nil
	}
	sf.timeoutStreakMu.Lock()
	defer sf.timeoutStreakMu.Unlock()
	var heard []string
	if rec := sf.timeoutHosts[segIdx]; rec != nil {
		heard = rec.heard
	}
	var unheard []string
	for _, h := range sf.client.ProviderHosts() {
		if !slices.Contains(heard, h) {
			unheard = append(unheard, h)
		}
	}
	return unheard
}

// clearDownloadTimeout forgets any timeout streak for segIdx. Called on every
// successful download so a segment that is merely slow (or briefly unreachable)
// never accumulates its way to a permanent verdict.
func (sf *SegmentFetcher) clearDownloadTimeout(segIdx int) {
	sf.timeoutStreakMu.Lock()
	defer sf.timeoutStreakMu.Unlock()
	if len(sf.timeoutStreak) == 0 && len(sf.timeoutHosts) == 0 {
		return
	}
	delete(sf.timeoutStreak, segIdx)
	delete(sf.timeoutHosts, segIdx)
}

// hadTimeout reports whether some provider timed out in outcomes.
func hadTimeout(outcomes []nntp.ProviderOutcome) bool {
	return slices.ContainsFunc(outcomes, func(o nntp.ProviderOutcome) bool { return o.Kind == "timeout" })
}

// articleUnservable reports whether err means no provider can serve the
// article: missing everywhere (430), or every provider's copy corrupt (the
// failover returns the decode error once it has tried them all). Either way
// the overlay decides - pad and queue a repair - instead of failing the
// read: a corrupt-everywhere article used to fail playback on every read and
// never reach the overlay or a repair.
func articleUnservable(err error) bool {
	return nntp.IsArticleNotFoundError(err) || nntp.IsCorruptArticleError(err)
}

// escalateTimeoutStreak counts a fetch that ran out of time against segIdx
// and, once the same segment has burned maxDownloadTimeoutStreak consecutive
// windows, returns the confirmed-missing error in err's place so doFetch pads
// it and queues a repair - an article that only ever times out is unfetchable
// in practice though no provider said 430. Any other err is returned as is.
//
// A fetch the caller walked away from (DFS's no-progress watchdog, a closed
// player) or the fetcher's own shutdown says nothing about the article and is
// not counted. "Ran out of time" arrives in three shapes that all count:
// context.DeadlineExceeded when DownloadTimeout expires on an article that
// keeps trickling just under the body idle deadline,
// *nntp.Error{ErrorTypeTimeout} when the connection goes idle first, and
// another provider's failure (a refusal, a hang-up) after one timed out.
//
// The pad also waits until every configured provider has had an outcome
// in one of the segment's timed-out fetches: a provider the earlier tries
// never reached may hold the article. A provider that is never reached
// (down for good, over its quota) holds the pad back for at most
// maxDownloadTimeoutStreak more tries, so no segment loops for good.
//
// Never on a verification read (ContextWithoutPadding): the conversion exists
// so playback can pad a wedged article, and a verification read never pads -
// for it the synthetic 430 would only trip the DeadSegmentSignal, turning a
// few minutes of provider trouble into a "dead_segment_detected: NNTP 430"
// verdict and a dead-posting mark no provider ever justified. It keeps the
// timeout, which ffprobe reads as an inconclusive transport failure. The
// streak still counts, so the next playback read escalates as before.
func (sf *SegmentFetcher) escalateTimeoutStreak(ctx context.Context, segIdx int, err error, timeout time.Duration) error {
	isCtxDeadline := errors.Is(err, context.DeadlineExceeded)
	outcomes := nntp.FailoverOutcomes(err)
	if !isCtxDeadline && !nntp.IsTimeoutError(err) && (!hadTimeout(outcomes) || articleUnservable(err)) {
		return err
	}
	if ctx.Err() != nil || sf.ctx.Err() != nil {
		return err
	}
	streak := sf.noteDownloadTimeout(segIdx)
	sf.noteTimeoutOutcomes(segIdx, outcomes)
	if streak < maxDownloadTimeoutStreak || paddingDisabled(ctx) {
		return err
	}
	if unheard := sf.unheardProviders(segIdx); len(unheard) > 0 && streak < 2*maxDownloadTimeoutStreak {
		sf.logger.Debug().
			Int("segment", segIdx).
			Int("timeouts", streak).
			Strs("unheard", unheard).
			Msg("segment timed out again; not padding before every provider was asked")
		return err
	}
	shape := "nntp_idle_timeout"
	if isCtxDeadline {
		shape = "download_timeout"
	} else if !nntp.IsTimeoutError(err) {
		shape = "timeout_then_failure"
	}
	sf.logger.Warn().
		Int("segment", segIdx).
		Int("timeouts", streak).
		Dur("download_timeout", timeout).
		Str("shape", shape).
		Strs("timed_out", sf.timedOutHosts(segIdx)).
		Msg("segment repeatedly timed out; treating as unfetchable")
	// The verdict is made and the slot ends up OnDisk (padded) or Failed
	// either way, so stop tracking this segment rather than retaining an
	// entry per timed-out segment for the life of the fetcher. A later
	// re-fetch starts counting from scratch.
	sf.clearDownloadTimeout(segIdx)
	return &nntp.Error{
		Type:    nntp.ErrorTypeArticleNotFound,
		Message: fmt.Sprintf("article unfetchable: fetch timed out on %d consecutive attempts (%s)", streak, shape),
	}
}

// SegmentFetcher handles downloading segments from NNTP with deduplication and retry.
//
// Key features:
//   - Request deduplication: Only one goroutine fetches a segment at a time
//   - Semaphore for connection limiting
//   - Background prefetch queue for read-ahead
//   - Streams directly to disk via cache's StreamWriter
type SegmentFetcher struct {
	client *nntp.Client
	cache  *SegmentCache
	config Config
	logger zerolog.Logger
	stats  *ReaderStats

	// Concurrency control
	semaphore chan struct{} // Limits concurrent downloads

	// lostMarkFetching, when set (tests only), runs in doFetch after a
	// failed MarkFetching and before the slot's state is read, so a test
	// can land another read's state change in that window.
	lostMarkFetching func(segIdx int)

	// Request deduplication
	inFlight   map[int]*fetchPromise
	inFlightMu sync.Mutex

	// Consecutive whole-download-timeout failures per segment. A segment that
	// keeps exhausting DownloadTimeout without ever returning a 430 is
	// unfetchable in practice but classified transient, so it would otherwise
	// be retried forever - see noteDownloadTimeout.
	timeoutStreak   map[int]int
	timeoutStreakMu sync.Mutex
	// timeoutHosts is, per segment with a streak, which providers timed
	// out and which had any outcome; under timeoutStreakMu, made on first
	// use and cleared with the streak.
	timeoutHosts map[int]*segmentTimeouts

	// Committed articles whose yEnc part number matched their segment number,
	// counted up to partNumberTrust - see articleMismatch.
	partNumbersMatched atomic.Int32

	// The yEnc name, size and total each posted file's committed articles
	// carry, learned once two agree - see identityLearner.
	identity identityLearner

	// foreignHosts are the providers that served a different upload's
	// article for one of this file's segments. A provider holding reused
	// Message-IDs for a file tends to hold them for its other segments
	// too, so the later fetches ask it last (not never: it may be the
	// only one with an article). One that then serves a right body is
	// taken off the list again.
	foreignHosts   []string
	foreignHostsMu sync.Mutex

	// misses keeps which providers have lacked this file's articles, so one
	// that lacks many is asked after the others - see missRouter.
	misses missRouter

	// Background prefetch
	prefetchCh     chan int
	prefetchQueued []atomic.Uint64 // one deduplication bit per segment
	prefetchWg     sync.WaitGroup

	// patched has one bit per segment the overlay holds a PAR2 patch for:
	// seeded when the fetcher is built, set by MarkPatched when a repair
	// lands on this live reader. doFetch serves those from the patch
	// without asking any provider - see servePatch.
	patched []atomic.Uint64

	// padded has one bit per segment whose cached bytes are the overlay's
	// zero-fill rather than the article: set by handleConfirmedMissing's pad,
	// cleared when a real fetch or a patch refills the slot. The reader is
	// shared by playback and verification reads, so a slot one read padded
	// must not be handed to a read that may not see padding - see padUnfit.
	padded []atomic.Uint64

	// slowLog rate-limits the "slow segment fetch" line - see noteSlowFetch.
	slowLog slowFetchLog

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
}

// fetchPromise allows multiple goroutines to wait for the same segment download.
type fetchPromise struct {
	done chan struct{}
	err  error
}

// NewSegmentFetcher creates a new segment fetcher.
func NewSegmentFetcher(
	ctx context.Context,
	client *nntp.Client,
	cache *SegmentCache,
	config Config,
	stats *ReaderStats,
	logger zerolog.Logger,
) *SegmentFetcher {
	ctx, cancel := context.WithCancel(ctx)

	maxConns := config.MaxConnections
	if maxConns < 1 {
		maxConns = 8
	}

	// An ffprobe verification read's background prefetch (FetchRangeWindowed)
	// runs at VerificationConnections wide. Give it its OWN slots on top of
	// maxConns rather than sharing: the prefetch keeps its workers busy
	// continuously, so a shared semaphore would starve the foreground
	// EnsureSegmentsConcurrent (which needs slots for the exact segments the
	// read is blocked on right now) behind the prefetch's far-ahead fetches -
	// observed live as multi-second foreground stalls. numPrefetchWorkers and
	// EnsureSegmentsConcurrent still bound themselves by maxConns.
	semCap := maxConns
	if config.VerificationConnections > 0 {
		semCap = maxConns + config.VerificationConnections
	}

	sf := &SegmentFetcher{
		client:        client,
		cache:         cache,
		config:        config,
		logger:        logger.With().Str("component", "fetcher").Logger(),
		stats:         stats,
		semaphore:     make(chan struct{}, semCap),
		inFlight:      make(map[int]*fetchPromise),
		timeoutStreak: make(map[int]int),
		prefetchCh:    make(chan int, 256), // Buffer for prefetch hints
		// A packed atomic bitmap keeps duplicate suppression cheap even for
		// very large NZBs: 100k segments consume about 12 KiB, versus roughly
		// 400 KiB for one atomic.Bool per segment.
		prefetchQueued: make([]atomic.Uint64, (cache.SegmentCount()+63)/64),
		patched:        make([]atomic.Uint64, (cache.SegmentCount()+63)/64),
		padded:         make([]atomic.Uint64, (cache.SegmentCount()+63)/64),
		ctx:            ctx,
		cancel:         cancel,
	}
	for _, idx := range config.Overlay.PatchedSegments(config.OverlayFile) {
		sf.MarkPatched(idx)
	}
	sf.identity.init(cache.GetSegment, cache.SegmentCount())

	// Start fewer prefetch workers than foreground connection slots. Seeky
	// callers such as ffprobe can jump to the tail while head read-ahead is
	// still running; reserving at least one slot prevents background prefetch
	// from starving the blocking read that the caller is waiting on.
	numPrefetchWorkers := maxConns - 1
	if numPrefetchWorkers > 0 {
		for i := range numPrefetchWorkers {
			sf.prefetchWg.Add(1)
			go sf.prefetchWorker(i)
		}
	}

	return sf
}

// Fetch downloads a segment synchronously, with deduplication.
// Multiple goroutines calling Fetch for the same segment will share the download.
func (sf *SegmentFetcher) Fetch(ctx context.Context, segIdx int) error {
	err := sf.fetch(ctx, segIdx)
	if sf.padsThisReadOnly(ctx, err) {
		return err
	}
	if paddingDisabled(ctx) && err != nil && nntp.IsPartialNotFound(err) {
		// A verification read that got no answer from some provider. The
		// checker sees only a failed read (noAnswerReadError below), so
		// tell it why: the import gate then admits the file at once
		// instead of waiting a minute for a provider that may stay down.
		// Here, not in fetch, so a read that shared another read's fetch
		// or met a slot left Failed trips it too.
		DeadSignalFromContext(ctx).TripPartial()
	}
	return noAnswerReadError(segIdx, err)
}

// noAnswerError is a partial not-found or corrupt copy (some provider gave
// no answer for the article) as every read but a client's own unbuffered
// playback gets it. It unwraps to neither the 430 nor the decode error and
// says a retry can help, so nothing above takes it for a dead segment or a
// permanent failure: not a verification read's checker, not the DFS
// downloaders' breaker and re-grab escalation, not a pre-cache burst. The
// provider that was down, cooling down, over its quota or busy may hold
// the article.
type noAnswerError struct{ msg string }

func (e *noAnswerError) Error() string     { return e.msg }
func (e *noAnswerError) IsRetryable() bool { return true }

// noAnswerReadError turns a partial not-found or corrupt copy into a
// noAnswerError. However the read got it - a fresh fetch, a slot another
// read left Failed, or a shared in-flight fetch - the 430 is not passed on,
// and fetchWithRetry asks the providers again.
func noAnswerReadError(segIdx int, err error) error {
	if err == nil || !nntp.IsPartialNotFound(err) {
		return err
	}
	return &noAnswerError{msg: fmt.Sprintf("segment %d: no provider that answered served the article, but %s gave no answer: %v",
		segIdx, strings.Join(nntp.UnaskedProviders(err), ", "), err)}
}

// padsThisReadOnly reports whether err is a partial not-found or corrupt
// copy that this read gets zero-filled in its own buffer (readFromCache)
// while nothing is recorded or stored: the next read asks the providers
// again. Only a client's unbuffered playback read (WebDAV) gets it, so the
// player keeps going; a buffered one (the DFS downloaders, whose bytes go
// into the durable cache) gets a noAnswerError and retries, and so does
// every background read. Never for an entry under a sweep probe, nor with
// playback padding switched off.
func (sf *SegmentFetcher) padsThisReadOnly(ctx context.Context, err error) bool {
	if err == nil || !nntp.IsPartialNotFound(err) || !articleUnservable(err) {
		return false
	}
	ov := sf.config.Overlay
	return ov != nil && !sf.config.PaddingOff &&
		isPlaybackRead(ctx) && !bufferedPlayback(ctx) && !burstNoFill(ctx) && !copyOut(ctx) &&
		!ov.IsSweepActive()
}

// readPads is the set of segments a read zero-fills in its own buffer (see
// padsThisReadOnly). Safe for EnsureSegmentsConcurrent's workers; a nil set
// takes nothing.
type readPads struct {
	mu   sync.Mutex
	segs map[int]struct{}
}

func (r *readPads) add(segIdx int) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.segs == nil {
		r.segs = make(map[int]struct{})
	}
	r.segs[segIdx] = struct{}{}
	return true
}

func (r *readPads) has(segIdx int) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.segs[segIdx]
	return ok
}

func (sf *SegmentFetcher) fetch(ctx context.Context, segIdx int) error {
retry:
	// Fast path: already cached, or wait out an in-progress eviction so we
	// don't dedup/fetch against a segment whose disk range is mid-punch.
	for {
		state := sf.cache.GetState(segIdx)
		if state == StateEvicting {
			if err := sf.cache.WaitForEvictionRelease(ctx, segIdx); err != nil {
				return err
			}
			continue // slot is Empty now; re-evaluate
		}
		switch state {
		case StateOnDisk:
			return sf.padUnfit(ctx, segIdx)
		case StateFailed:
			if sf.recoverFailedForPlayback(ctx, segIdx) {
				return nil
			}
			if sf.cache.GetState(segIdx) != StateFailed {
				continue // another reader took the slot meanwhile
			}
			if err := sf.cache.GetError(segIdx); err != nil {
				if nntp.IsPartialNotFound(err) {
					// Some provider gave no answer for it: that is no
					// result to keep, so this read asks them again.
					sf.cache.ResetFailed(segIdx)
					continue
				}
				return err
			}
			// Failed with no recorded cause is not a result: fetch again
			// rather than report success for a slot that holds nothing.
			sf.cache.ResetFailed(segIdx)
			continue
		}
		break
	}

	// Check if someone else is already fetching
	sf.inFlightMu.Lock()
	if promise, ok := sf.inFlight[segIdx]; ok {
		sf.inFlightMu.Unlock()
		// Wait for existing fetch. The leader fetched under its own ctx: a
		// pad it was allowed is not one this read may use, and a
		// cancellation of its ctx is not this read's.
		select {
		case <-promise.done:
			err := promise.err
			if err == nil {
				return sf.padUnfit(ctx, segIdx)
			}
			if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) &&
				ctx.Err() == nil && sf.ctx.Err() == nil {
				goto retry
			}
			// The leader (a read-ahead, a pre-cache burst) found the
			// article gone but took no overlay decision this read may
			// take: back to the top, where the Failed slot gets it.
			if deadForPlayback(ctx, err) {
				goto retry
			}
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-sf.ctx.Done():
			return sf.ctx.Err()
		}
	}

	// We're the first - create promise
	promise := &fetchPromise{done: make(chan struct{})}
	sf.inFlight[segIdx] = promise
	sf.inFlightMu.Unlock()

	// Actually fetch
	err := sf.doFetch(ctx, segIdx)
	promise.err = err
	close(promise.done)

	// Cleanup
	sf.inFlightMu.Lock()
	delete(sf.inFlight, segIdx)
	sf.inFlightMu.Unlock()

	return err
}

// doFetch performs the actual NNTP download.
func (sf *SegmentFetcher) doFetch(ctx context.Context, segIdx int) error {
	seg := sf.cache.GetSegment(segIdx)
	if seg == nil {
		return ErrSegmentNotFound
	}

	// Try to mark as fetching (atomic transition Empty -> Fetching)
	if !sf.cache.MarkFetching(segIdx) {
		if sf.lostMarkFetching != nil {
			sf.lostMarkFetching(segIdx)
		}
		// Someone else is fetching or it's already cached
		state := sf.cache.GetState(segIdx)
		switch state {
		case StateOnDisk:
			return sf.padUnfit(ctx, segIdx)
		case StateFailed:
			if sf.recoverFailedForPlayback(ctx, segIdx) {
				return sf.padUnfit(ctx, segIdx)
			}
			if err := sf.cache.GetError(segIdx); err != nil {
				return err
			}
			// No cause: another read reset the slot to take it (the
			// reset clears the cause) or it is Failed with none. Either
			// way nothing is on disk for this read, so a nil here would
			// pass for fetched data: go again instead.
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := sf.ctx.Err(); err != nil {
				return err
			}
			sf.cache.ResetFailed(segIdx)
			return sf.doFetch(ctx, segIdx)
		case StateFetching:
			// Wait for the other fetcher. Its article-not-found is not
			// this read's answer when this read may pad: go again, so
			// the Failed branch above takes the overlay decision.
			if err := sf.cache.WaitForSegment(ctx, segIdx); err != nil {
				if deadForPlayback(ctx, err) {
					return sf.doFetch(ctx, segIdx)
				}
				return err
			}
			return sf.padUnfit(ctx, segIdx)
		case StateEvicting:
			// An evictor grabbed the slot between Fetch's check and here.
			// Wait for the punch to finish, then retry the fetch into the
			// released range.
			if err := sf.cache.WaitForEvictionRelease(ctx, segIdx); err != nil {
				return err
			}
			return sf.doFetch(ctx, segIdx)
		case StateEmpty:
			// Another read reset or released the slot after this one's
			// MarkFetching failed. Going on would download with the slot
			// still Empty, unowned, so a third read could fetch it too:
			// go again and take it.
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := sf.ctx.Err(); err != nil {
				return err
			}
			return sf.doFetch(ctx, segIdx)
		}
	}
	// This fetch refills the slot: whatever it held is gone.
	sf.setPadded(segIdx, false)

	if sf.servePatch(segIdx) {
		sf.stats.Downloads.Add(1)
		return nil
	}

	// Acquire connection slot
	waitStart := time.Now()
	var phases fetchPhases
	select {
	case sf.semaphore <- struct{}{}:
		defer func() { <-sf.semaphore }()
		phases.slotWait = time.Since(waitStart)
		sf.client.ObserveSegmentWait(phases.slotWait)
	case <-ctx.Done():
		sf.cache.ReleaseFetching(segIdx)
		return ctx.Err()
	case <-sf.ctx.Done():
		sf.cache.ReleaseFetching(segIdx)
		return sf.ctx.Err()
	}

	messageID := seg.MessageID
	timeout := sf.config.DownloadTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	downloadCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	downloadCtx = withPlaybackPriority(downloadCtx)
	if burstNoFill(ctx) {
		// Nobody waits on a burst: it may carry the one fetch that measures
		// a slow primary again (nntp.WithBodyRetest).
		downloadCtx = nntp.WithBodyRetest(downloadCtx)
	}
	bodyIdle := timeout / bodyIdleDivisor

	// Test hook (DECYPHARR_FORCE_MISSING_SEGMENTS): treat this article as
	// permanently missing without ever touching the network, so E2E tests can
	// exercise padding/PAR2 repair deterministically. Synthesizes exactly the
	// error a real all-providers 430 would produce, so it goes through the
	// identical handling below.
	var err error
	if isForcedMissing(messageID) {
		err = &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Message: "forced missing (DECYPHARR_FORCE_MISSING_SEGMENTS)"}
	} else {
		// ExecuteWithFailover already retries per provider and across providers —
		// a single call is sufficient.  An outer retry loop would multiply the
		// total attempts by retries×providers, leading to very long failure times.
		// A provider that timed out on this segment since its last
		// success is asked last, so this try starts elsewhere.
		// So is one that broke off the body earlier in this read; asking
		// it again waits a growing pause, and stops after
		// maxBrokenOffTries broken bodies.
		brokenOff := brokenOffTriesFrom(ctx)
		avoid := append(sf.timedOutHosts(segIdx), brokenOff.hosts()...)
		avoid = append(avoid, sf.foreignBodyHosts()...)
		// A provider that lacks many of this file's articles goes after the
		// other fast ones. The odd fetch that asks it in its normal place
		// again is never one a viewer is waiting on.
		downloadCtx = nntp.WithLateHosts(downloadCtx, sf.misses.lateHosts(!isPlaybackRead(ctx)))
		var missedOn []string // providers that answered not-found
		var servedBy string
		execStart := time.Now()
		err = sf.client.ExecuteWithFailoverAvoiding(downloadCtx, avoid, func(conn *nntp.Connection) (tryErr error) {
			connStart := time.Now()
			defer func() {
				took := time.Since(connStart)
				phases.onConn += took
				phases.noteTry(conn.Host(), took, tryErr)
				var nntpErr *nntp.Error
				switch {
				case tryErr == nil:
					servedBy = conn.Host()
				case errors.As(tryErr, &nntpErr) && nntpErr.Type == nntp.ErrorTypeArticleNotFound:
					missedOn = append(missedOn, conn.Host())
				}
			}()

			stopCancel := context.AfterFunc(downloadCtx, func() {
				_ = conn.Close()
			})
			defer stopCancel()

			host := conn.Host()
			pause, ok := brokenOff.before(host)
			if !ok {
				return &brokenOffCapError{host: host, last: brokenOff.lastErr(host)}
			}
			if pause > 0 {
				t := time.NewTimer(pause)
				select {
				case <-t.C:
				case <-downloadCtx.Done():
					t.Stop()
					return downloadCtx.Err()
				}
			}

			// Get the segment writer for the disk cache. Making room for it
			// (StreamWriter's drainOverBudget) is time spent storing.
			writer := sf.cache.StreamWriter(segIdx)
			phases.store += time.Since(connStart)
			if writer == nil {
				return ErrCacheClosed
			}

			// Stream the decoded body into the chosen tier.
			timed := &timedWriter{w: writer}
			n, meta, err := conn.StreamBodyMetaIdle(messageID, timed, bodyIdle)
			phases.store += timed.spent
			if err != nil {
				writer.Discard()
				if ctxErr := downloadCtx.Err(); ctxErr != nil {
					return ctxErr
				}
				if nntp.IsBodyBrokenOff(err) {
					brokenOff.note(host, err)
				}
				return err
			}
			if ctxErr := downloadCtx.Err(); ctxErr != nil {
				writer.Discard()
				return ctxErr
			}

			// Treat zero-byte articles as missing — the article exists on the
			// server but its body is empty/corrupted after yEnc decoding.
			if n == 0 {
				writer.Discard()
				return &nntp.Error{
					Type:    nntp.ErrorTypeArticleNotFound,
					Message: "article produced no data after decoding",
				}
			}

			// A different upload's article under the same Message-ID decodes
			// cleanly. Refuse it before it is committed, as a 430 from this
			// provider, so failover asks the next one; if none has the right
			// part it is confirmed missing like any other dead article.
			reason := articleMismatch(meta, seg, sf.partNumbersMatched.Load() >= partNumberTrust)
			if reason == "" {
				reason = identityMismatch(meta, sf.identity.identity(seg))
			}
			if reason != "" {
				writer.Discard()
				sf.noteForeignBody(host)
				sf.logger.Debug().
					Str("component", "fetcher").
					Str("provider", host).
					Int("segment", segIdx).
					Str("reason", reason).
					Msg("Provider returned a different upload's article; trying the next provider")
				return nntp.NewForeignArticleError(host, reason)
			}

			// Commit (updates cache state to StateOnDisk). A body no longer
			// than the segment's header skip stores nothing; that is missing
			// like the zero-byte case above, so failover and then the overlay
			// decide instead of the slot staying Fetching with no owner.
			commitStart := time.Now()
			committed := writer.Finalize()
			phases.store += time.Since(commitStart)
			if !committed {
				return &nntp.Error{
					Type:    nntp.ErrorTypeArticleNotFound,
					Message: "article stored no data after its header skip",
				}
			}
			if meta != nil && meta.Part > 0 && meta.Part == int64(seg.Number) && sf.partNumbersMatched.Load() < partNumberTrust {
				sf.partNumbersMatched.Add(1)
			}
			sf.identity.observe(meta, seg)
			sf.noteRightBody(host)

			return nil
		})
		phases.exec = time.Since(execStart)
		if err == nil {
			sf.noteArticleAnswers(missedOn, servedBy)
		}
		// A stored message ID that cannot be sent (white space or a
		// control character, from a record stored before NZB IDs were
		// cleaned) is missing, for this segment only.
		err = nntp.BadMessageIDAsNotFound(err)
	}
	sf.noteSlowFetch(ctx, segIdx, phases, err)

	if err != nil {
		sf.stats.DownloadErrors.Add(1)

		// A fetch that ran out of time says something about the article; a
		// caller that walked away (DFS's 90s no-progress watchdog, a closed
		// player) says nothing, so only the former is counted - hence the
		// caller/fetcher guards below. Once the same segment has burned
		// maxDownloadTimeoutStreak consecutive windows it is unfetchable in
		// practice, even though no provider ever said 430, so convert it into
		// the confirmed-missing error and let the identical handling below pad
		// it and queue a repair.
		//
		// Without this, the branch underneath calls ReleaseFetching, which
		// resets the slot to Empty WITHOUT MarkFailed: the segment is never
		// classified, never padded, never queued for repair, and the next read
		// starts over. That is what let one article wedge a whole file for
		// 55 minutes (Grant S04E10) while other offsets read in under 1.5s.
		err = sf.escalateTimeoutStreak(ctx, segIdx, err, timeout)

		// A provider this read stopped asking: the read gets the broken
		// body's own error, as it did when that provider was asked again.
		var capped *brokenOffCapError
		if errors.As(err, &capped) && capped.last != nil {
			err = capped.last
		}

		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			sf.cache.ReleaseFetching(segIdx)
			return err
		}

		// The article is confirmed gone across every provider (or the test
		// hook says so). Before giving up, check whether the overlay already
		// has real bytes for it (PAR2 already repaired this segment in a
		// prior pass) or whether the padding policy allows serving zeros for
		// it instead of failing the read. Both paths write the segment's
		// bytes straight into the cache via the exact same Put the rest of
		// the fetch path uses, so nothing downstream (reader, downloaders.go
		// circuit breaker, escalation) needs to know padding/patching ever
		// happened — the segment is just OnDisk.
		//
		// Skipped entirely when ctx is marked no-pad (an internal-token
		// ffprobe verification read, see ContextWithoutPadding): that read
		// must observe the real failure so a broken import/sweep candidate
		// can never look healthy by way of the padding that makes it
		// playable.
		if sf.config.Overlay != nil && articleUnservable(err) && !paddingDisabled(ctx) {
			// An entry under a sweep probe is treated exactly like a
			// verification read: no padding, so the real 430 propagates up,
			// ffprobe sees the corruption and the sweep re-grabs. Scoped to
			// this one entry - every other entry keeps full padding here.
			if sf.config.Overlay.IsSweepActive() {
				// Mechanism A: latch the entry's sweep deadSeen flag so this
				// run's probeFile can short-circuit to a broken verdict
				// without waiting on (or being fooled by) ffprobe. This branch
				// is the playback-read path - a viewer hitting the same dead
				// article while the sweep probes the entry. Not for a 430
				// some provider never answered (down, cooling down, over
				// quota): it may hold the article, so that is no verdict.
				if !nntp.IsPartialNotFound(err) {
					sf.config.Overlay.MarkSweepDead()
				}
				sf.logger.Debug().
					Str("component", "fetcher").
					Str("entry", sf.config.Overlay.NzbID()).
					Str("file", sf.config.OverlayFile).
					Int("segment", segIdx).
					Strs("unasked", nntp.UnaskedProviders(err)).
					Msg("segment not padded: entry under sweep probe")
			} else if nntp.IsPartialNotFound(err) {
				// Some provider gave no answer (down, busy, hung up,
				// cooling down): it may hold the article. A PAR2 patch is
				// the segment's real bytes and is served; otherwise nothing
				// is decided - no dead record, no repair, no pad in the
				// slot - and the slot is left Failed so the next read asks
				// the providers again. A client's own playback read pads in
				// its buffer only (padsThisReadOnly, readFromCache).
				if patch, ok := sf.config.Overlay.PatchBytes(sf.config.OverlayFile, segIdx); ok &&
					sf.putOverlayPatch(segIdx, patch, nntp.DescribeOutcomes(nntp.FailoverOutcomes(err))) {
					sf.clearDownloadTimeout(segIdx)
					sf.stats.Downloads.Add(1)
					return nil
				}
				sf.logger.Debug().
					Str("component", "fetcher").
					Str("entry", sf.config.Overlay.NzbID()).
					Str("file", sf.config.OverlayFile).
					Int("segment", segIdx).
					Strs("unasked", nntp.UnaskedProviders(err)).
					Msg("segment not recorded: a provider gave no answer")
			} else if sf.handleConfirmedMissing(ctx, segIdx, messageID, nntp.DescribeOutcomes(nntp.FailoverOutcomes(err))) {
				// The slot now holds patch/pad bytes and is OnDisk, so the
				// streak that may have brought us here is spent.
				sf.clearDownloadTimeout(segIdx)
				sf.stats.Downloads.Add(1)
				return nil
			}
		}

		// The above branch was skipped because this is a verification read
		// observing a genuine confirmed-dead segment - the case that was
		// previously invisible in logs (see the "verification read" comment
		// above). DEBUG, not INFO: the sweep's own ffprobe-failure log
		// already captures the downstream effect at INFO.
		// A 430 settled on while some provider was never asked is not
		// evidence the article is gone: Fetch hands the verification read a
		// plain failure for it instead (verificationReadError), which the
		// checker counts as a failed read, not a dead segment.
		if paddingDisabled(ctx) && nntp.IsArticleNotFoundError(err) && !nntp.IsPartialNotFound(err) {
			sf.logger.Debug().Str("component", "fetcher").Int("segment", segIdx).Msg("segment dead during verification read")
			// Mechanism B: trip the dead-segment signal the ffprobe checker
			// attached to this read's context (via the WebDAV handler), so it
			// can override an otherwise-healthy ffprobe verdict to broken.
			if sig := DeadSignalFromContext(ctx); sig != nil {
				sig.Trip()
			}
			// Mechanism A belt-and-suspenders: if this verification read is
			// itself the sweep probe, latch the entry's deadSeen flag too -
			// covers the case where ffprobe's own read hit the dead range.
			sf.config.Overlay.MarkSweepDead()
		}

		sf.cache.MarkFailed(segIdx, err)
		return err
	}

	// A real download landed: the segment is not the wedged kind, so forget any
	// timeout streak it built up. Only CONSECUTIVE timeouts escalate.
	sf.clearDownloadTimeout(segIdx)
	sf.stats.Downloads.Add(1)
	return nil
}

// providers is the per-provider outcome summary for the fetch that failed,
// recorded so a pad can be explained afterwards.
//
// handleConfirmedMissing consults the overlay for a segment whose article
// fetch has permanently failed across every provider. Returns true if it
// wrote replacement bytes into the cache (patch or pad), in which case the
// caller treats the fetch as a success; false means the overlay declined
// (FAIL verdict, or an I/O error saving overlay state), or ctx is a
// burst-download read that must not have zero-fill bytes fabricated for it
// (see ContextForBurstDownload) - either way, the original
// article-not-found error should propagate exactly as it did before this
// feature existed.
func (sf *SegmentFetcher) handleConfirmedMissing(ctx context.Context, segIdx int, messageID, providers string) bool {
	overlayHandle := sf.config.Overlay
	file := sf.config.OverlayFile

	if patch, ok := overlayHandle.PatchBytes(file, segIdx); ok {
		return sf.putOverlayPatch(segIdx, patch, providers)
	}

	// Playback padding is switched off: the patch above is served whatever
	// that setting says, but zero-fill (and the dead record and repair queue
	// that come with the decision) belongs to it.
	if sf.config.PaddingOff {
		return false
	}

	logicalLen := sf.cache.SegmentDataSize(segIdx)
	if logicalLen <= 0 {
		return false
	}

	decide := overlayHandle.Decide
	if isPlaybackRead(ctx) {
		// Someone is watching: past the caps, keep padding (within the
		// viewer ceilings) while the repair runs, instead of stopping them.
		decide = overlayHandle.DecideForViewer
	}
	decision, _ := decide(file, segIdx, messageID, logicalLen, sf.cache.TotalSize(), sf.cache.SegmentCount())
	if decision == overlay.DecisionPatch {
		// A repair wrote the patch after the check above; Decide left the
		// record patched. Serve it (an unreadable patch fails the read).
		patch, ok := overlayHandle.PatchBytes(file, segIdx)
		if !ok {
			return false
		}
		return sf.putOverlayPatch(segIdx, patch, providers)
	}
	if decision != overlay.DecisionPad {
		return false
	}

	// The segment is recorded dead and a repair gets queued regardless of
	// whether this particular read is allowed to fabricate replacement
	// bytes - a burst download still needs its own damage-detection to see
	// this (see Precache.recordReadiness), it just must not receive
	// zero-fill bytes that could be mistaken for genuine cached data.
	overlayHandle.EnqueueRepair()

	if burstNoFill(ctx) {
		return false
	}

	if overlayHandle.ShouldLogPad(file, segIdx) {
		// providers is what each provider actually answered for this
		// article (see nntp.FailoverOutcomes). Without it a pad only says
		// "missing everywhere", which on 2026-09-22 turned out to be wrong
		// for nine Deep in Orbit articles three providers still held, with
		// nothing in the log to show which had been asked.
		sf.logger.Info().
			Str("entry", overlayHandle.NzbID()).
			Str("file", file).
			Int("segment", segIdx).
			Str("providers", providers).
			Msg("segment padded")
	}

	sf.setPadded(segIdx, true)
	if err := sf.cache.Put(segIdx, make([]byte, logicalLen)); err != nil {
		sf.setPadded(segIdx, false)
		sf.logger.Warn().Err(err).Int("segment", segIdx).Msg("failed to write zero-fill padding into cache")
		return false
	}
	// A repair can land between the patch check above and this pad: its
	// RefetchSegments marks the slot patched, but its invalidate finds the
	// slot still Fetching and leaves it, so the pad would be served - and
	// persisted by the DFS re-forget - after a successful repair. The patched
	// bit is set before that invalidate, so seeing it here means the patch
	// exists: lay it over the pad.
	sf.servePatch(segIdx)
	return true
}

// putOverlayPatch writes an overlay patch into the cache slot in place of
// the article the providers could not serve.
func (sf *SegmentFetcher) putOverlayPatch(segIdx int, patch []byte, providers string) bool {
	if providers != "" {
		sf.logger.Debug().Str("component", "fetcher").Int("segment", segIdx).Str("providers", providers).
			Msg("serving an overlay patch for a segment the providers could not")
	}
	if err := sf.cache.Put(segIdx, patch); err != nil {
		sf.logger.Warn().Err(err).Int("segment", segIdx).Msg("failed to write overlay patch into cache")
		return false
	}
	sf.setPadded(segIdx, false)
	return true
}

// recoverFailedForPlayback lets a playback read past a segment another read
// left Failed with article-not-found. The reader is shared per file, and a
// confirmed 430 is permanent for its lifetime, so a pre-cache burst (which
// never pads), a read-ahead past the caps or a sweep verification read left
// the slot failing every later read - the viewer's included, which never
// reached the overlay (patch or viewer padding) and tripped the mount's
// circuit breaker. The article's absence is already established, so this
// goes straight to the overlay decision, without asking the providers again.
// Returns false (slot still Failed, or another reader took it) when it
// doesn't apply or the overlay declines.
func (sf *SegmentFetcher) recoverFailedForPlayback(ctx context.Context, segIdx int) bool {
	if !isPlaybackRead(ctx) || sf.config.Overlay == nil || sf.config.Overlay.IsSweepActive() {
		return false
	}
	cached := sf.cache.GetError(segIdx)
	// A partial answer is not an established absence: the provider that
	// gave none may hold it, so fetch asks again instead.
	if cached == nil || !articleUnservable(cached) || nntp.IsPartialNotFound(cached) {
		return false
	}
	seg := sf.cache.GetSegment(segIdx)
	if seg == nil {
		return false
	}
	sf.cache.ResetFailed(segIdx)
	if !sf.cache.MarkFetching(segIdx) {
		return false
	}
	if sf.servePatch(segIdx) || sf.handleConfirmedMissing(ctx, segIdx, seg.MessageID, "") {
		sf.stats.Downloads.Add(1)
		return true
	}
	sf.cache.MarkFailed(segIdx, cached)
	return false
}

// deadForPlayback reports whether err, which a playback read got while it
// waited for a slot another fetch held (a read-ahead or pre-cache burst
// past the pad caps, which does not pad), is an established absence the
// overlay decides for this read, as recoverFailedForPlayback does for a
// slot left Failed. Passing the other fetch's 430 on failed the viewer's
// first read over a newly dead article, and on the DFS mount opened the
// file's circuit breaker. A partial answer is no absence: fetch asks again.
func deadForPlayback(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && isPlaybackRead(ctx) &&
		articleUnservable(err) && !nntp.IsPartialNotFound(err)
}

// MarkPatched records that the overlay now holds a PAR2 patch for segIdx.
func (sf *SegmentFetcher) MarkPatched(segIdx int) {
	if segIdx < 0 || segIdx >= sf.cache.SegmentCount() {
		return
	}
	sf.patched[segIdx>>6].Or(uint64(1) << uint(segIdx&63))
}

func (sf *SegmentFetcher) isPatched(segIdx int) bool {
	if segIdx < 0 || segIdx >= sf.cache.SegmentCount() {
		return false
	}
	return sf.patched[segIdx>>6].Load()&(uint64(1)<<uint(segIdx&63)) != 0
}

func (sf *SegmentFetcher) setPadded(segIdx int, on bool) {
	w := segIdx >> 6
	if segIdx < 0 || w >= len(sf.padded) {
		return
	}
	bit := uint64(1) << uint(segIdx&63)
	if on {
		sf.padded[w].Or(bit)
	} else {
		sf.padded[w].And(^bit)
	}
}

func (sf *SegmentFetcher) isPadded(segIdx int) bool {
	w := segIdx >> 6
	if segIdx < 0 || w >= len(sf.padded) {
		return false
	}
	return sf.padded[w].Load()&(uint64(1)<<uint(segIdx&63)) != 0
}

// padUnfit returns the article-not-found a read that may not see padding
// (ContextWithoutPadding: ffprobe verification) must get for a slot another
// read on this shared reader zero-filled, tripping its dead-segment signal
// and the sweep's dead latch the way doFetch does for a live 430. nil when
// the read may use the slot.
func (sf *SegmentFetcher) padUnfit(ctx context.Context, segIdx int) error {
	if !paddingDisabled(ctx) || !sf.isPadded(segIdx) || sf.cache.GetState(segIdx) != StateOnDisk {
		return nil
	}
	sf.logger.Debug().Int("segment", segIdx).Msg("segment holds padding; refused to a verification read")
	if sig := DeadSignalFromContext(ctx); sig != nil {
		sig.Trip()
	}
	if sf.config.Overlay != nil {
		sf.config.Overlay.MarkSweepDead()
	}
	return &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Message: fmt.Sprintf("segment %d holds padding for a missing article", segIdx)}
}

// servePatch puts segIdx's PAR2 patch in the cache, for a segment marked
// patched, and reports whether it did. A patch is the segment's recovered
// bytes, so it needs no provider: before this, every read of a patched
// segment first asked each provider in turn for the dead article (ten on
// a production install) and only served the patch once all had said 430 - seconds at
// the playhead, including the first read after a repair landed. Anything
// that goes wrong here falls back to the normal fetch, which still ends in
// the patch via handleConfirmedMissing.
func (sf *SegmentFetcher) servePatch(segIdx int) bool {
	if !sf.isPatched(segIdx) {
		return false
	}
	patch, ok := sf.config.Overlay.PatchBytes(sf.config.OverlayFile, segIdx)
	if !ok {
		return false
	}
	if err := sf.cache.Put(segIdx, patch); err != nil {
		sf.logger.Warn().Err(err).Int("segment", segIdx).Msg("failed to write overlay patch into cache")
		return false
	}
	sf.setPadded(segIdx, false)
	sf.clearDownloadTimeout(segIdx)
	return true
}

func (sf *SegmentFetcher) markPrefetchQueued(segIdx int) bool {
	if segIdx < 0 || segIdx >= sf.cache.SegmentCount() {
		return false
	}
	word := &sf.prefetchQueued[segIdx>>6]
	mask := uint64(1) << uint(segIdx&63)
	for {
		old := word.Load()
		if old&mask != 0 {
			return false
		}
		if word.CompareAndSwap(old, old|mask) {
			return true
		}
	}
}

func (sf *SegmentFetcher) clearPrefetchQueued(segIdx int) {
	if segIdx < 0 || segIdx >= sf.cache.SegmentCount() {
		return
	}
	word := &sf.prefetchQueued[segIdx>>6]
	mask := uint64(1) << uint(segIdx&63)
	word.And(^mask)
}

// QueuePrefetch adds a segment to the background prefetch queue (non-blocking).
func (sf *SegmentFetcher) QueuePrefetch(segIdx int) {
	// Check if already cached
	state := sf.cache.GetState(segIdx)
	if state == StateOnDisk || state == StateFetching {
		return
	}
	// State remains Empty while a hint is waiting in prefetchCh. Track that
	// interval separately so frequent small ReadAt calls cannot enqueue the
	// same read-ahead window hundreds of times and crowd useful hints out.
	if !sf.markPrefetchQueued(segIdx) {
		return
	}

	select {
	case sf.prefetchCh <- segIdx:
		// Queued successfully
	default:
		sf.clearPrefetchQueued(segIdx)
		// Queue full, drop the hint
		sf.stats.PrefetchMisses.Add(1)
	}
}

// QueuePrefetchRange queues multiple segments for prefetch.
func (sf *SegmentFetcher) QueuePrefetchRange(startSeg, endSeg int) {
	for i := startSeg; i <= endSeg; i++ {
		sf.QueuePrefetch(i)
	}
}

// prefetchWorker processes segments from the prefetch queue.
func (sf *SegmentFetcher) prefetchWorker(id int) {
	defer sf.prefetchWg.Done()

	for {
		select {
		case <-sf.ctx.Done():
			return
		case segIdx, ok := <-sf.prefetchCh:
			if !ok {
				return
			}
			sf.prefetchOne(segIdx)
			sf.clearPrefetchQueued(segIdx)
		}
	}
}

// prefetchOne uses the deduplicated, failover-aware single-segment fetch path.
func (sf *SegmentFetcher) prefetchOne(segIdx int) {
	state := sf.cache.GetState(segIdx)
	if state == StateOnDisk {
		sf.stats.PrefetchHits.Add(1)
		return
	}

	fetchCtx, cancel := context.WithTimeout(sf.ctx, sf.config.DownloadTimeout)
	err := sf.Fetch(fetchCtx, segIdx)
	cancel()

	if err != nil && err != context.Canceled && err != context.DeadlineExceeded {
		sf.logger.Debug().Err(err).Int("segment", segIdx).Msg("prefetch failed")
	}
}

// EnsureSegments fetches all segments in the range, returning when all are
// available. Segments are fetched in order; in steady-state playback the
// background prefetch workers have already downloaded them, so this loop
// usually just confirms cache presence. fetchWithRetry keeps a single
// transient segment failure from tearing down the whole stream.
func (sf *SegmentFetcher) EnsureSegments(ctx context.Context, startSeg, endSeg int) error {
	return sf.ensureSegments(ctx, startSeg, endSeg, nil)
}

// ensureSegments is EnsureSegments; a segment this read zero-fills in its
// own buffer (padsThisReadOnly) goes into pads instead of failing the read.
func (sf *SegmentFetcher) ensureSegments(ctx context.Context, startSeg, endSeg int, pads *readPads) error {
	for i := startSeg; i <= endSeg; i++ {
		state := sf.cache.GetState(i)
		if state == StateOnDisk {
			// Cached - unless it is another read's pad this read may not use.
			if err := sf.padUnfit(ctx, i); err != nil {
				return err
			}
			continue
		}
		if err := sf.fetchWithRetry(ctx, i); err != nil {
			if sf.padsThisReadOnly(ctx, err) && pads.add(i) {
				continue
			}
			return err
		}
	}
	return nil
}

// EnsureSegmentsConcurrent fetches every missing segment in
// [startSeg, endSeg] using a worker pool capped at MaxConnections,
// returning once all are on disk or the first error is seen. It exists for
// verification reads (padding disabled): readAtPlain queues no prefetch on
// that path, so the serial EnsureSegments would pull one ~750KB article at
// a time with the other connection slots idle.
//
// The per-fetcher semaphore in doFetch still bounds real NNTP connections,
// so the worker count only limits how many fetchWithRetry calls are in
// flight. Workers never cancel each other: a sibling failure must not
// surface as a synthetic context.Canceled that masks a genuine dead-article
// verdict (cf. the padding/PAR2 ctx-cancel-misclassification fixes). Each
// worker honours the caller's ctx; the first non-nil error - a real fetch
// error or the caller's ctx error - is returned, and the rest of the
// window is still probed.
func (sf *SegmentFetcher) EnsureSegmentsConcurrent(ctx context.Context, startSeg, endSeg int) error {
	return sf.ensureSegmentsConcurrent(ctx, startSeg, endSeg, nil)
}

// ensureSegmentsConcurrent is EnsureSegmentsConcurrent with ensureSegments'
// pads.
func (sf *SegmentFetcher) ensureSegmentsConcurrent(ctx context.Context, startSeg, endSeg int, pads *readPads) error {
	var needed []int
	// padErr is a cached slot this read may not use (another read's pad):
	// a dead segment already known, returned ahead of any fetch error once
	// the rest of the window has been probed.
	var padErr error
	for i := startSeg; i <= endSeg; i++ {
		if sf.cache.GetState(i) != StateOnDisk {
			needed = append(needed, i)
		} else if err := sf.padUnfit(ctx, i); err != nil && padErr == nil {
			padErr = err
		}
	}
	if len(needed) == 0 {
		return padErr
	}

	workers := sf.config.MaxConnections
	if workers < 1 {
		workers = 8
	}
	if workers > len(needed) {
		workers = len(needed)
	}

	ch := make(chan int, len(needed))
	for _, idx := range needed {
		ch <- idx
	}
	close(ch)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	record := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range ch {
				if err := ctx.Err(); err != nil {
					record(err)
					return
				}
				err := sf.fetchWithRetry(ctx, idx)
				if sf.padsThisReadOnly(ctx, err) && pads.add(idx) {
					continue
				}
				record(err)
			}
		}()
	}
	wg.Wait()

	if padErr != nil {
		return padErr
	}
	return firstErr
}

// maxBrokenOffTries is how many times one read asks the same provider for a
// segment whose body that provider keeps breaking off (222, part of the
// body, then a hang-up). brokenOffPause is the pause before the second try
// and doubles for each one after it. Another provider is asked at once.
const (
	maxBrokenOffTries = 3
	brokenOffPause    = 200 * time.Millisecond
)

// brokenOffTries is, for one read of one segment, how many bodies each
// provider broke off. Shared by the fetches of that read (fetchWithRetry's
// attempts and the failover tries inside each one); safe for concurrent use.
type brokenOffTries struct {
	mu     sync.Mutex
	byHost map[string]int
	last   map[string]error
	capped bool
}

type brokenOffKey struct{}

// withBrokenOffTries gives ctx a fresh brokenOffTries for one read of one
// segment.
func withBrokenOffTries(ctx context.Context) (context.Context, *brokenOffTries) {
	t := &brokenOffTries{}
	return context.WithValue(ctx, brokenOffKey{}, t), t
}

// brokenOffTriesFrom returns the read's record, or a new one that lasts one
// fetch when the caller did not start one.
func brokenOffTriesFrom(ctx context.Context) *brokenOffTries {
	if t, ok := ctx.Value(brokenOffKey{}).(*brokenOffTries); ok && t != nil {
		return t
	}
	return &brokenOffTries{}
}

// before says how long to wait before asking host again, and false once
// host has broken off maxBrokenOffTries bodies in this read.
func (t *brokenOffTries) before(host string) (time.Duration, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := t.byHost[host]
	if n >= maxBrokenOffTries {
		t.capped = true
		return 0, false
	}
	if n == 0 {
		return 0, true
	}
	return brokenOffPause << (n - 1), true
}

func (t *brokenOffTries) note(host string, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.byHost == nil {
		t.byHost = make(map[string]int)
		t.last = make(map[string]error)
	}
	t.byHost[host]++
	t.last[host] = err
}

// hosts lists the providers that broke off a body in this read, for the
// next fetch to ask last.
func (t *brokenOffTries) hosts() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var hs []string
	for h := range t.byHost {
		hs = append(hs, h)
	}
	slices.Sort(hs)
	return hs
}

func (t *brokenOffTries) lastErr(host string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.last[host]
}

func (t *brokenOffTries) wasCapped() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.capped
}

// brokenOffCapError is the answer, without asking, for a provider that has
// broken off maxBrokenOffTries bodies of the segment in this read. It does
// not unwrap to the provider's connection error, so the failover call does
// not close the connection and dial again: it stops at once. doFetch
// hands the read the provider's last error in its place.
type brokenOffCapError struct {
	host string
	last error
}

func (e *brokenOffCapError) Error() string {
	return fmt.Sprintf("%s broke off the body %d times in this read; not asked again: %v", e.host, maxBrokenOffTries, e.last)
}

// fetchWithRetry fetches a single segment, retrying transient failures so a
// momentary provider hiccup or stall does not tear down the whole stream.
// Permanent failures (article-not-found) and cancellations return immediately.
func (sf *SegmentFetcher) fetchWithRetry(ctx context.Context, segIdx int) error {
	maxAttempts := sf.config.MaxRetries
	if maxAttempts < 1 {
		maxAttempts = 3
	}
	ctx, brokenOff := withBrokenOffTries(ctx)

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			// Clear the failed state so the segment can be re-fetched, then
			// back off briefly before retrying. ResetFailed is a CAS: if a
			// concurrent reader fetched the segment meanwhile it stays OnDisk.
			sf.cache.ResetFailed(segIdx)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-sf.ctx.Done():
				return sf.ctx.Err()
			case <-time.After(sf.retryBackoff(attempt)):
			}
		}

		err := sf.Fetch(ctx, segIdx)
		if err == nil {
			return nil
		}
		lastErr = err

		// Don't retry permanent errors or cancellations, nor a partial
		// answer this read pads in its buffer (a corrupt one is no 430):
		// the next read asks the providers again.
		// Nor a provider this read has stopped asking: it broke off the
		// body every time it was asked.
		if nntp.IsArticleNotFoundError(err) || sf.padsThisReadOnly(ctx, err) || ctx.Err() != nil || sf.ctx.Err() != nil ||
			brokenOff.wasCapped() {
			return err
		}
	}
	return lastErr
}

// retryBackoff returns the delay before the given (1-indexed) retry attempt.
func (sf *SegmentFetcher) retryBackoff(attempt int) time.Duration {
	base := sf.config.RetryDelay
	if base <= 0 {
		base = time.Second
	}
	d := base << (attempt - 1)
	if maxDelay := 5 * time.Second; d > maxDelay {
		d = maxDelay
	}
	return d
}

// Close stops all workers and waits for them to finish.
//
// prefetchCh is deliberately never closed: QueuePrefetch can race Close (a
// ReadAtContext already past the reader's closed check), and a send on a
// closed channel panics even inside a select. Workers exit via sf.ctx instead,
// and the channel is garbage-collected with the fetcher.
func (sf *SegmentFetcher) Close() {
	sf.cancel()
	sf.prefetchWg.Wait()
}

// Error types
var (
	ErrSegmentNotFound = &segmentError{msg: "segment not found"}
	ErrCacheClosed     = &segmentError{msg: "cache closed"}
)

type segmentError struct {
	msg string
}

func (e *segmentError) Error() string {
	return e.msg
}
