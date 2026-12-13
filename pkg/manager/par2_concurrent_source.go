package manager

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/sourcegraph/conc/pool"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/usenet/par2"
)

// sliceFetchResult is one concurrent worker's outcome for one global PAR2
// slice index.
type sliceFetchResult struct {
	idx  int64
	data []byte
	err  error
}

// deadCause records WHY a slice's backing bytes could not be read. Both
// causes are unrecoverable at this position and both are folded into the
// damaged set identically - the distinction is not about what to do, it is
// about what is true, because the two have opposite root causes and the same
// remedy would be wrong for one of them:
//
//   - causeConfirmedMissing: a hard 430 across every provider. The article is
//     genuinely gone from usenet. Provider-side damage.
//   - causeShortRead: the article EXISTS (it STATs fine) and simply decoded
//     to fewer bytes than our persisted segment geometry claimed. That is a
//     statement about our own arithmetic, not about the posting - an
//     over-estimated segment size manufactures this on wholly intact data.
//
// Reporting both as "confirmed missing across every provider" is not merely
// imprecise, it actively misleads: it makes a geometry bug indistinguishable
// from provider damage in the logs, and lets an inflated damaged set push k
// past the recovery budget into a terminal "unrepairable" verdict on a
// release that is fine.
type deadCause uint8

const (
	causeConfirmedMissing deadCause = iota
	causeShortRead
	// causeCorrupt: every provider's copy failed its yEnc size/CRC check
	// (ExecuteWithFailover returns the corrupt-article decode error only
	// once each backbone has served a damaged copy). As gone as a 430 for
	// this position. Seen on North Glen S20 NTb: CRC-bad on 9 providers,
	// 430 on the 10th. It used to abort the pass with an error nothing
	// classified, retried on backoff forever.
	causeCorrupt
	// causeUnconfirmed: a 430 or a corrupt copy from the providers that
	// answered while another gave no answer (nntp.PartialNotFoundError:
	// unreachable, cooling down, over quota or busy). Unreadable this pass,
	// so folded into the damaged set like the others, but not proof the
	// article is gone: the provider that gave no answer may hold it.
	causeUnconfirmed
)

// concurrentSliceSource wraps a per-slice fetch function with a bounded
// pool of concurrent fetchers - mirroring pkg/usenet/download.go's model
// (pool.New().WithContext(ctx).WithMaxGoroutines(N) plus a bounded result
// channel for backpressure) - so par2.Repair's sequential ReadSlice calls
// are served by fetches that already started, or already finished, well
// before they're needed, instead of one strictly-sequential fetch at a
// time. A stalled fetch costs at most its own per-segment timeout, not the
// whole job's deadline. While it stalls the other workers keep fetching
// until the read-ahead window below is full; then fetching pauses until the
// stalled slice arrives, since par2.Repair consumes strictly in order.
//
// Memory-bounded: at most 2x maxConcurrency slices exist beyond what the
// consumer has taken - fetching, queued on the channel or parked in pending
// combined - never the whole recovery set. The bound is by position: run()
// takes a slot from slots before it starts each slice, in order, and
// ReadSlice gives one back for every result it hands out, so a slice is
// only fetched while it sits fewer than 2x maxConcurrency places past the
// one par2.Repair is waiting for. The channel alone could not do this:
// ReadSlice drains it into pending while it waits, so one slow article let
// every other worker run ahead and park the rest of the release in memory.
// par2.Repair's own "never hold more than one slice at a time" streaming
// design is preserved at that layer; this only widens the window from
// exactly 1 to a small, fixed multiple of the connection limit, matching
// the concurrency the normal download path already uses.
type concurrentSliceSource struct {
	ctx      context.Context // the pool's context; ReadSlice consults ctx.Err() so a cancelled/timed-out job surfaces as a wrapped context error, not a bare "pool closed early"
	resultCh chan sliceFetchResult
	pending  map[int64]sliceFetchResult // out-of-order results not yet consumed - read/written only from ReadSlice's single caller goroutine
	// slots holds one token per slice started but not yet handed out by
	// ReadSlice; its capacity is the read-ahead window. run() fills it in
	// order, ReadSlice drains it. nil (no bound) in hand-built test structs.
	slots chan struct{}

	// notFoundMu guards notFound - written concurrently by every worker in
	// run(), read by NotFoundIndices after the pool has drained (or
	// mid-flight, best-effort). See NotFoundIndices.
	notFoundMu sync.Mutex
	notFound   map[int64]deadCause

	// done is closed when run() has returned: every worker has ended, so
	// nothing writes a counter or notFound any more. nil in hand-built test
	// structs. See Wait.
	done chan struct{}
}

// newConcurrentSliceSource launches maxConcurrency worker goroutines that
// fetch every index in order via fetchOne, in parallel, feeding results
// back through a bounded channel. order must list every global slice index
// par2.Repair.ReadSlice will be called with, in the exact sequence it will
// call them (ascending, skipping already-damaged indices) - see runRepair,
// which derives this from the same idx.NumSlices()/damaged set par2.Repair
// itself uses internally, so the two can never disagree. fetchOne gets the
// pool's context, a child of ctx: a fetch made with it is aborted when ctx is
// cancelled, so Wait after a cancel does not wait out a slow article.
func newConcurrentSliceSource(ctx context.Context, order []int64, maxConcurrency int, fetchOne func(ctx context.Context, globalIdx int64) ([]byte, error)) *concurrentSliceSource {
	if maxConcurrency < 1 {
		maxConcurrency = 1
	}
	window := maxConcurrency * 2
	s := &concurrentSliceSource{
		ctx:      ctx,
		resultCh: make(chan sliceFetchResult, window),
		pending:  make(map[int64]sliceFetchResult),
		slots:    make(chan struct{}, window),
		notFound: make(map[int64]deadCause),
		done:     make(chan struct{}),
	}
	go s.run(ctx, order, maxConcurrency, fetchOne)
	return s
}

// Wait blocks until run() and every worker it started have returned. Call it
// after cancelling the source's context: runRepair does so at the end of
// each round, so no worker of that round still fetches, adds to the pass's
// byte counters, or records a dead slice once the round's result is used.
// Returns at once on a hand-built struct with no done channel.
func (s *concurrentSliceSource) Wait() {
	if s.done != nil {
		<-s.done
	}
}

func (s *concurrentSliceSource) run(ctx context.Context, order []int64, maxConcurrency int, fetchOne func(context.Context, int64) ([]byte, error)) {
	if s.done != nil {
		defer close(s.done)
	}
	p := pool.New().WithContext(ctx).WithMaxGoroutines(maxConcurrency)
dispatch:
	for _, idx := range order {
		// A cancelled source (the round is over - see runRepair) must stop
		// fetching: without these checks every remaining slice of the
		// release would still be started, each failing on the cancelled
		// context.
		if ctx.Err() != nil {
			break
		}
		// Wait for a read-ahead slot. Taken here, in order, and not inside
		// the worker, so the slice ReadSlice is waiting for has always been
		// started: workers reaching an acquire out of order could fill the
		// window with later slices and starve it. A pass that stops reading
		// early leaves the window full; runRepair cancels the round's
		// context, which releases this wait and lets resultCh close.
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			break dispatch
		}
		p.Go(func(ctx context.Context) error {
			if ctx.Err() != nil {
				return nil
			}
			data, err := fetchOne(ctx, idx)
			if err != nil {
				// This slice's backing data is unreadable at this position:
				// a hard 430 confirmed across every provider
				// (ExecuteWithFailover already exhausted them all before
				// returning it), a copy every provider serves corrupt, or a
				// backing article that decoded too short to serve the bytes
				// the slice needs (ErrSegmentShort). None is a transient
				// hiccup - retrying the same fetch yields the same result - so
				// all are folded into the damaged set for recovery-slice
				// reconstruction. The CAUSE is retained because they mean
				// different things about where the fault lies; see deadCause.
				// The error is marked par2.ErrSliceUnavailable so par2.Repair
				// skips the slice and finishes the pass, and every index
				// collected here reaches runRepair's retry loop at once. It is
				// recorded here as well, regardless of whether ReadSlice gets
				// asked for this index: a pass that stops on some other error
				// still reports what it found.
				//
				// The 430 test comes first: readRange wraps a fetch failure as
				// "fetch segment N: <err>" and a short decode as
				// "segment N: ErrSegmentShort", so the two are disjoint in
				// practice, but a genuinely-missing article is the stronger
				// claim and should win any overlap.
				// A partial answer is tested before both: it unwraps to the
				// 430 or the decode error.
				switch {
				case nntp.IsPartialNotFound(err):
					s.notFoundMu.Lock()
					s.notFound[idx] = causeUnconfirmed
					s.notFoundMu.Unlock()
					err = fmt.Errorf("%w: %w", par2.ErrSliceUnavailable, err)
				case nntp.IsArticleNotFoundError(err):
					s.notFoundMu.Lock()
					s.notFound[idx] = causeConfirmedMissing
					s.notFoundMu.Unlock()
					err = fmt.Errorf("%w: %w", par2.ErrSliceUnavailable, err)
				case errors.Is(err, ErrSegmentShort):
					s.notFoundMu.Lock()
					s.notFound[idx] = causeShortRead
					s.notFoundMu.Unlock()
					err = fmt.Errorf("%w: %w", par2.ErrSliceUnavailable, err)
				case nntp.IsCorruptArticleError(err):
					s.notFoundMu.Lock()
					s.notFound[idx] = causeCorrupt
					s.notFoundMu.Unlock()
					err = fmt.Errorf("%w: %w", par2.ErrSliceUnavailable, err)
				}
			}
			select {
			case s.resultCh <- sliceFetchResult{idx: idx, data: data, err: err}:
			case <-ctx.Done():
			}
			return nil // never abort the pool early - ReadSlice is what surfaces the real error, to the exact caller expecting it
		})
	}
	_ = p.Wait()
	close(s.resultCh)
}

// NotFoundIndices returns every global slice index whose fetch has failed
// with a confirmed article-not-found (across every provider) so far. Safe
// to call at any time, including while workers are still running (the
// returned set just may not be complete yet) - runRepair's retry loop
// calls it only after cancelling the round and Wait, so the set is final.
func (s *concurrentSliceSource) NotFoundIndices() []int64 {
	s.notFoundMu.Lock()
	defer s.notFoundMu.Unlock()
	out := make([]int64, 0, len(s.notFound))
	for idx := range s.notFound {
		out = append(out, idx)
	}
	return out
}

// DeadCauseCounts breaks the NotFoundIndices set down by why each slice was
// unreadable: articles confirmed gone from every provider, versus articles
// that exist but decoded shorter than our persisted segment geometry claimed.
// Same locking and same best-effort snapshot semantics as NotFoundIndices.
//
// The split exists so a caller can say which it saw. A nonzero shortRead is a
// signal about THIS code's arithmetic, not about the posting: it means a
// segment size we persisted overstates what the article really decodes to (see
// exactSegGeometry), and the slices counted here may be wholly intact data
// being reconstructed from parity for no reason. unconfirmed counts slices
// not found (or corrupt) on the providers that answered while another gave
// no answer: not evidence against the posting.
func (s *concurrentSliceSource) DeadCauseCounts() (confirmedMissing, shortRead, corrupt, unconfirmed int) {
	s.notFoundMu.Lock()
	defer s.notFoundMu.Unlock()
	for _, cause := range s.notFound {
		switch cause {
		case causeShortRead:
			shortRead++
		case causeCorrupt:
			corrupt++
		case causeUnconfirmed:
			unconfirmed++
		default:
			confirmedMissing++
		}
	}
	return confirmedMissing, shortRead, corrupt, unconfirmed
}

// ReadSlice implements par2.SliceSource, satisfying the "read exactly once
// per intact slice, in ascending order" contract Repair depends on - the
// concurrency happens entirely underneath, in the worker pool started by
// newConcurrentSliceSource. Callers must request exactly the sequence
// passed as order; any other index blocks forever waiting for a result
// that will never arrive.
func (s *concurrentSliceSource) ReadSlice(globalIdx int64) ([]byte, error) {
	if r, ok := s.pending[globalIdx]; ok {
		delete(s.pending, globalIdx)
		s.releaseSlot()
		return r.data, r.err
	}
	for r := range s.resultCh {
		if r.idx == globalIdx {
			s.releaseSlot()
			return r.data, r.err
		}
		s.pending[r.idx] = r
	}
	// The channel drained without ever yielding globalIdx. The common cause
	// is context cancellation: run()'s workers take the <-ctx.Done() branch
	// on their result send, so an idle-timeout / job-deadline / preemption /
	// shutdown drops in-flight results on the floor, run() closes resultCh,
	// and we land here. Surface that as a wrapped context error so
	// runRepair's retry loop (and the backoff classifier downstream) can see
	// errors.Is(err, context.Canceled/DeadlineExceeded) and treat the repair
	// as transiently interrupted rather than terminally failed.
	if err := s.ctx.Err(); err != nil {
		return nil, fmt.Errorf("par2: fetch for slice %d interrupted: %w", globalIdx, err)
	}
	return nil, fmt.Errorf("par2: no fetch result for slice %d (worker pool closed early)", globalIdx)
}

// releaseSlot gives back the read-ahead slot of a result ReadSlice has just
// handed out, error results included: a pass that carries on past an
// unreadable slice must not lose its slot, or the window shrinks to nothing.
// Non-blocking, so a struct built without slots (nil) is unaffected.
func (s *concurrentSliceSource) releaseSlot() {
	select {
	case <-s.slots:
	default:
	}
}
