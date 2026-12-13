// Package reader provides a high-performance, error-resilient streaming reader
// for Usenet segments. It implements io.ReaderAt with automatic caching,
// prefetching, and transparent re-download on cache misses.
//
// Architecture:
//   - StreamingReader: Top-level reader with encryption support
//   - SegmentCache: Disk storage with pin/unpin for safe eviction
//   - SegmentFetcher: NNTP downloads with deduplication and retry
package reader

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// SegmentMeta holds metadata for a single Usenet segment.
// This is a simplified view of the segment data needed for downloading and caching.
type SegmentMeta struct {
	MessageID string // NNTP message ID (e.g., "<abc123@news.example.com>")
	Number    int    // Segment number within the file (1-indexed from NZB)
	Bytes     int64  // Expected decoded size of the segment

	// Byte offsets within the virtual file
	StartOffset int64 // Inclusive start offset
	EndOffset   int64 // Inclusive end offset

	// yEnc decoding hints
	SegmentDataStart int64 // Offset within decoded data where actual file data begins

	// Which posted file the article belongs to (storage.NZBSegment.PostedFile);
	// 0 = unknown.
	PostedFile int
}

// NewSegmentMeta creates a SegmentMeta from a storage.NZBSegment.
func NewSegmentMeta(seg storage.NZBSegment) SegmentMeta {
	return SegmentMeta{
		MessageID:        seg.MessageID,
		Number:           seg.Number,
		Bytes:            seg.Bytes,
		StartOffset:      seg.StartOffset,
		EndOffset:        seg.EndOffset,
		SegmentDataStart: seg.SegmentDataStart,
		PostedFile:       seg.PostedFile,
	}
}

// NewSegmentMetaSlice converts a slice of storage.NZBSegment to []SegmentMeta.
func NewSegmentMetaSlice(segments []storage.NZBSegment) []SegmentMeta {
	result := make([]SegmentMeta, len(segments))
	for i, seg := range segments {
		result[i] = NewSegmentMeta(seg)
	}
	return result
}

// SegmentState represents the cache state of a segment.
type SegmentState uint32

const (
	// StateEmpty indicates the segment has no cached data.
	StateEmpty SegmentState = iota

	// StateOnDisk indicates the segment data is on disk.
	StateOnDisk

	// StateFetching indicates the segment is currently being downloaded.
	StateFetching

	// StateFailed indicates the segment download failed permanently.
	StateFailed

	// StateEvicting indicates the evictor has reserved the segment and is
	// punching its disk range. It is a transient state held only across the
	// buffer Discard: the slot was OnDisk, will become Empty once the punch
	// completes. Crucially, MarkFetching only transitions Empty->Fetching, so
	// while a segment is Evicting no re-fetch can begin writing into the range
	// being punched. This closes the race where a reader re-downloaded a
	// segment in the gap between the evictor's state flip and its deferred
	// Discard, only for the Discard to punch the freshly-written bytes back
	// out — leaving the slot OnDisk but unreadable.
	StateEvicting
)

func (s SegmentState) String() string {
	switch s {
	case StateEmpty:
		return "Empty"
	case StateOnDisk:
		return "OnDisk"
	case StateFetching:
		return "Fetching"
	case StateFailed:
		return "Failed"
	case StateEvicting:
		return "Evicting"
	default:
		return "Unknown"
	}
}

// Config holds configuration for StreamingReader.
type Config struct {
	// MaxDisk is the maximum disk space to use for segment caching (default: 256MB).
	MaxDisk int64

	// DiskPath is the base directory for disk cache (default: system temp dir).
	DiskPath string

	// MaxConnections is the maximum concurrent NNTP downloads (default: 8).
	MaxConnections int

	// VerificationConnections widens the fetcher's connection semaphore to at
	// least this value so an ffprobe verification read's background prefetch
	// (FetchRangeWindowed) can run wider than the MaxConnections that bounds
	// playback prefetch. 0 leaves the semaphore at MaxConnections.
	VerificationConnections int

	// PrefetchAhead is the number of segments to prefetch ahead of reads (default: 8).
	PrefetchAhead int

	// DownloadTimeout is the timeout for a single segment download (default: 60s).
	DownloadTimeout time.Duration

	// MaxRetries is the maximum retry attempts for failed downloads (default: 3).
	MaxRetries int

	// RetryDelay is the delay between retry attempts (default: 1s).
	RetryDelay time.Duration

	// Overlay is the playback-padding/PAR2-patch store handle for the file
	// being read. Nil disables both patch-serving and padding for this
	// reader, leaving a confirmed-missing segment's error to propagate
	// exactly as it did before the overlay feature existed.
	Overlay *overlay.Handle

	// OverlayFile is the logical filename this reader serves, used as the
	// overlay manifest key. Only meaningful when Overlay is non-nil.
	OverlayFile string

	// PaddingOff is the playback_padding setting switched off. The overlay
	// still serves PAR2 patches (they are the file's real bytes), but a
	// confirmed-missing segment with no patch is never zero-filled, recorded
	// dead or queued for repair by this reader: its error propagates. The
	// zero value keeps padding on.
	PaddingOff bool

	// Logger receives every log call made inside this package (segment
	// padded, re-fetch-after-wedge, buffer discard failures, etc). Found
	// live: NewStreamingReader previously always used zerolog.Nop() here -
	// "use logger from config if available" was the comment, but no caller
	// ever had a way to actually provide one, so every log line in this
	// whole package (not just padding's) was silently discarded. Defaults to
	// a no-op logger (see DefaultConfig) so a caller that doesn't set it via
	// WithLogger behaves exactly as before.
	Logger zerolog.Logger
}

// DefaultConfig returns a ReaderConfig with sensible defaults.
func DefaultConfig() Config {
	return Config{
		MaxDisk:         256 * 1024 * 1024, // 256MB
		MaxConnections:  8,
		PrefetchAhead:   8,
		DownloadTimeout: 60 * time.Second,
		MaxRetries:      3,
		RetryDelay:      time.Second,
		Logger:          zerolog.Nop(),
	}
}

// PrefetchAheadSegments converts a byte-based read-ahead size (from
// config.Usenet.ReadAhead) into a segment count for the given segments.
// This is what makes the configured read-ahead actually take effect — the
// window was previously hardcoded to 8 segments (~6MB) regardless of config,
// which was far too shallow to absorb provider jitter during playback. A zero
// size explicitly disables read-ahead for parsing and other probe-style reads.
func PrefetchAheadSegments(readAheadBytes int64, segments []SegmentMeta) int {
	const (
		fallbackSegBytes = 750 * 1024 // typical usenet segment
		minAhead         = 16
		maxAhead         = 256 // matches the prefetch channel depth
	)
	if readAheadBytes <= 0 {
		return 0
	}
	segBytes := int64(fallbackSegBytes)
	if len(segments) > 0 && segments[0].Bytes > 0 {
		segBytes = segments[0].Bytes
	}
	ahead := max(int(readAheadBytes/segBytes), minAhead)
	if ahead > maxAhead {
		ahead = maxAhead
	}
	return ahead
}

// Option is a functional option for configuring StreamingReader.
type Option func(*Config)

// WithMaxDisk sets the maximum disk space for segment caching.
func WithMaxDisk(bytes int64) Option {
	return func(c *Config) {
		c.MaxDisk = bytes
	}
}

// WithDiskPath sets the base directory for disk cache.
func WithDiskPath(path string) Option {
	return func(c *Config) {
		c.DiskPath = path
	}
}

// WithMaxConnections sets the maximum concurrent NNTP downloads.
func WithMaxConnections(n int) Option {
	return func(c *Config) {
		c.MaxConnections = n
	}
}

// WithVerificationConnections widens the fetcher connection semaphore so an
// ffprobe verification read's background prefetch can run wider than playback.
func WithVerificationConnections(n int) Option {
	return func(c *Config) {
		c.VerificationConnections = n
	}
}

// WithPrefetchAhead sets the number of segments to prefetch ahead of reads.
func WithPrefetchAhead(n int) Option {
	return func(c *Config) {
		c.PrefetchAhead = n
	}
}

// WithDownloadTimeout sets the timeout for a single segment download.
func WithDownloadTimeout(d time.Duration) Option {
	return func(c *Config) {
		c.DownloadTimeout = d
	}
}

// WithOverlay wires the playback-padding/PAR2-patch store handle into the
// reader, keyed by the logical filename it serves. Omit this option (or pass
// a nil handle) to leave the reader's fetch-failure behavior unchanged.
func WithOverlay(handle *overlay.Handle, file string) Option {
	return func(c *Config) {
		c.Overlay = handle
		c.OverlayFile = file
	}
}

// WithPadding passes the playback_padding setting: false stops this reader
// zero-filling confirmed-missing segments, while overlay patches are still
// served (see Config.PaddingOff).
func WithPadding(enabled bool) Option {
	return func(c *Config) {
		c.PaddingOff = !enabled
	}
}

// WithLogger sets the logger every log call inside this package uses.
// Omitting this option leaves logging a no-op (see DefaultConfig).
func WithLogger(logger zerolog.Logger) Option {
	return func(c *Config) {
		c.Logger = logger
	}
}

// EncryptionConfig holds encryption parameters for decrypting segment data.
type EncryptionConfig struct {
	// Enabled indicates whether encryption is active.
	Enabled bool

	// Key is the AES-256 encryption key (32 bytes).
	Key []byte

	// IV is the initial vector for CBC mode (16 bytes).
	IV []byte
}

// ReaderStats holds statistics for monitoring reader performance.
type ReaderStats struct {
	// Read operations
	Reads      atomic.Int64
	BytesRead  atomic.Int64
	ReadErrors atomic.Int64

	// Cache performance
	CacheHits   atomic.Int64
	CacheMisses atomic.Int64
	Evictions   atomic.Int64

	// Downloads
	Downloads       atomic.Int64
	DownloadBytes   atomic.Int64
	DownloadRetries atomic.Int64
	DownloadErrors  atomic.Int64

	// Prefetch
	PrefetchHits   atomic.Int64
	PrefetchMisses atomic.Int64
}

// Snapshot returns a copy of the current stats.
func (s *ReaderStats) Snapshot() map[string]int64 {
	return map[string]int64{
		"reads":            s.Reads.Load(),
		"bytes_read":       s.BytesRead.Load(),
		"read_errors":      s.ReadErrors.Load(),
		"cache_hits":       s.CacheHits.Load(),
		"cache_misses":     s.CacheMisses.Load(),
		"evictions":        s.Evictions.Load(),
		"downloads":        s.Downloads.Load(),
		"download_bytes":   s.DownloadBytes.Load(),
		"download_retries": s.DownloadRetries.Load(),
		"download_errors":  s.DownloadErrors.Load(),
		"prefetch_hits":    s.PrefetchHits.Load(),
		"prefetch_misses":  s.PrefetchMisses.Load(),
	}
}

// noPadCtxKey marks a context as an internal verification read - ffprobe's
// import/sweep checks, served on the WebDAV handler's internal path (see
// webdav.Handler.handleInternalFile) - that must see the real NNTP
// failure instead of padded/patched bytes when a segment is confirmed
// missing. Without this, padding a dead segment during ffprobe's own read
// lets a genuinely broken grab pass validation, since the padded bytes are
// exactly what ffprobe then reads back as "healthy".
type noPadCtxKey struct{}

// ContextWithoutPadding marks ctx so SegmentFetcher.doFetch never pads or
// serves a PAR2 patch for a confirmed-dead segment on this read - the real
// NNTP article-not-found error propagates instead, so the reader fails
// honestly. Real client playback (ordinary path, ctx not marked) pads
// exactly as before.
func ContextWithoutPadding(ctx context.Context) context.Context {
	return context.WithValue(ctx, noPadCtxKey{}, true)
}

// paddingDisabled reports whether ctx was marked by ContextWithoutPadding.
func paddingDisabled(ctx context.Context) bool {
	v, _ := ctx.Value(noPadCtxKey{}).(bool)
	return v
}

type playbackCtxKey struct{}

// ContextForPlayback marks ctx as serving a client's stream (WebDAV or the DFS
// mount, via pkg/usenet.Stream), as opposed to the process's own background
// reads (durable cache persist, precache). Only a marked read that isn't a
// verification read counts as playback for read-ahead yielding - see
// playback_yield.go.
func ContextForPlayback(ctx context.Context) context.Context {
	return context.WithValue(ctx, playbackCtxKey{}, true)
}

type yieldingVerificationCtxKey struct{}

// ContextForYieldingVerification marks a verification read that is background
// work - the nightly repair sweep's ffprobe check, not an import waiting on
// its verdict - so its windowed prefetch narrows while playback of another
// file is stalling (see FetchRangeWindowed).
func ContextForYieldingVerification(ctx context.Context) context.Context {
	return context.WithValue(ctx, yieldingVerificationCtxKey{}, true)
}

func yieldingVerification(ctx context.Context) bool {
	v, _ := ctx.Value(yieldingVerificationCtxKey{}).(bool)
	return v
}

type bufferedPlaybackCtxKey struct{}

// ContextForBufferedPlayback marks a playback ctx whose reads fill a buffer
// that sits in front of the client - the DFS mount's downloaders, running up
// to read_ahead_size ahead of the player. Such a read still counts as the file
// being played, but its wait says nothing about the player waiting, so it
// never marks a stall; the buffer's own reader reports those with
// StreamingReader.NotePlaybackWait.
func ContextForBufferedPlayback(ctx context.Context) context.Context {
	return context.WithValue(ctx, bufferedPlaybackCtxKey{}, true)
}

func bufferedPlayback(ctx context.Context) bool {
	v, _ := ctx.Value(bufferedPlaybackCtxKey{}).(bool)
	return v
}

// BufferedPlayback is the exported form of bufferedPlayback, for
// pkg/usenet.Stream, which releases from the scratch cache what such a
// stream's writer has taken into durable storage.
func BufferedPlayback(ctx context.Context) bool {
	return bufferedPlayback(ctx)
}

// isPlaybackRead reports whether ctx serves a client stream and isn't a
// verification read.
func isPlaybackRead(ctx context.Context) bool {
	v, _ := ctx.Value(playbackCtxKey{}).(bool)
	return v && !paddingDisabled(ctx)
}

// PaddingDisabled is the exported form of paddingDisabled, for callers
// outside this package (pkg/usenet.Stream) that need to know a read was
// marked as verification-only before deciding whether a resulting failure
// says anything about real playback - see ContextWithoutPadding.
func PaddingDisabled(ctx context.Context) bool {
	return paddingDisabled(ctx)
}

// burstNoFillCtxKey marks a context as a precache next-episode burst
// download (see pkg/manager.Precache.precacheEpisodeFile, which drives
// pkg/usenet.Usenet.ReadAhead) - deliberately distinct from noPadCtxKey.
// ContextWithoutPadding also suppresses overlay damage recording, which is
// right for a one-off ffprobe/sweep verification read but wrong here: the
// burst's whole purpose is to detect damage and queue repair ahead of
// playback (see Precache.recordReadiness), so Decide/EnqueueRepair must
// still run on a confirmed-dead segment. What must NOT happen is
// SegmentFetcher.doFetch fabricating zero-fill bytes for it - the burst has
// no viewer waiting for an instant response, and any bytes it writes can
// end up durably persisted into the DFS cache (see
// pkg/manager.persistDurableRanges), so a dead article must surface as a
// real fetch failure instead of looking like genuine cached data.
type burstNoFillCtxKey struct{}

// ContextForBurstDownload marks ctx so a confirmed-dead segment is still
// recorded in the overlay and queued for repair exactly as a live read
// would, but SegmentFetcher.doFetch never zero-fills it into the cache -
// see burstNoFillCtxKey.
func ContextForBurstDownload(ctx context.Context) context.Context {
	return context.WithValue(ctx, burstNoFillCtxKey{}, true)
}

// burstNoFill reports whether ctx was marked by ContextForBurstDownload.
func burstNoFill(ctx context.Context) bool {
	v, _ := ctx.Value(burstNoFillCtxKey{}).(bool)
	return v
}

type copyOutCtxKey struct{}

// ContextForCopyOut marks a read that copies bytes out of the scratch cache
// into durable storage - the precache burst's read-back of the chunk it has
// just fetched (pkg/manager.persistSegments). It is not a client consuming
// the file, so it neither queues prefetch ahead of itself nor advances the
// consumed mark the sliding-window sweeper works from. Before this, every
// segment read back queued PrefetchAhead segments of the next chunk on the
// fetcher's own context: a second, ungated fetch stream running ahead of the
// burst, and the reason a burst's scratch footprint was a chunk plus a
// read-ahead window instead of a chunk.
func ContextForCopyOut(ctx context.Context) context.Context {
	return context.WithValue(ctx, copyOutCtxKey{}, true)
}

func copyOut(ctx context.Context) bool {
	v, _ := ctx.Value(copyOutCtxKey{}).(bool)
	return v
}

// DeadSegmentSignal is a one-way latch a verification read carries on its
// context. When SegmentFetcher.doFetch observes a confirmed-dead (NNTP 430)
// segment on a padding-disabled read it trips the signal, so the ffprobe
// checker that spawned the read (over the in-process WebDAV endpoint) can tell
// after the fact that the assembly is genuinely damaged - even when ffprobe's
// own sampling windows happened to miss the dead byte range and reported the
// file healthy. Goroutine-safe; safe to call every method on a nil receiver.
//
// It also carries a second flag, set by TripPartial: the read got a 430 or a
// corrupt copy while some provider gave no answer (down, busy, over its
// quota). That says nothing lasting about the file, only that this read
// could not be served now.
type DeadSegmentSignal struct {
	detected  atomic.Bool
	partial   atomic.Bool
	onTrip    func()
	onPartial func()
}

// NewDeadSegmentSignal returns a fresh, untripped signal.
func NewDeadSegmentSignal() *DeadSegmentSignal { return &DeadSegmentSignal{} }

// NewForwardingDeadSegmentSignal returns a signal that also calls onTrip,
// once, the first time it trips - for handing one signal to a read that
// several probes are waiting on.
func NewForwardingDeadSegmentSignal(onTrip func()) *DeadSegmentSignal {
	return &DeadSegmentSignal{onTrip: onTrip}
}

// Trip latches the signal. No-op on a nil receiver.
func (s *DeadSegmentSignal) Trip() {
	if s != nil && s.detected.CompareAndSwap(false, true) && s.onTrip != nil {
		s.onTrip()
	}
}

// Detected reports whether Trip was ever called. False on a nil receiver.
func (s *DeadSegmentSignal) Detected() bool {
	return s != nil && s.detected.Load()
}

// ForwardPartial makes every TripPartial on s also call fn, each time, not
// only the first: a hub signal shared by several probes passes each partial
// answer to the probes registered at that moment. Call it before s is
// shared. No-op on a nil receiver.
func (s *DeadSegmentSignal) ForwardPartial(fn func()) {
	if s != nil {
		s.onPartial = fn
	}
}

// TripPartial records that the read got a partial answer (see the type's
// comment). No-op on a nil receiver.
func (s *DeadSegmentSignal) TripPartial() {
	if s == nil {
		return
	}
	s.partial.Store(true)
	if s.onPartial != nil {
		s.onPartial()
	}
}

// PartialSeen reports whether TripPartial was ever called. False on a nil
// receiver.
func (s *DeadSegmentSignal) PartialSeen() bool {
	return s != nil && s.partial.Load()
}

// deadSignalCtxKey marks a context as carrying a *DeadSegmentSignal.
type deadSignalCtxKey struct{}

// ContextWithDeadSignal attaches sig to ctx so SegmentFetcher.doFetch can trip
// it when a confirmed-dead segment surfaces on this (verification) read.
// Returns ctx unchanged when sig is nil.
func ContextWithDeadSignal(ctx context.Context, sig *DeadSegmentSignal) context.Context {
	if sig == nil {
		return ctx
	}
	return context.WithValue(ctx, deadSignalCtxKey{}, sig)
}

// DeadSignalFromContext returns the signal attached by ContextWithDeadSignal,
// or nil if none is present.
func DeadSignalFromContext(ctx context.Context) *DeadSegmentSignal {
	sig, _ := ctx.Value(deadSignalCtxKey{}).(*DeadSegmentSignal)
	return sig
}

// PrefetchableReaderAt extends io.ReaderAt with prefetch capability.
// This allows callers to trigger segment downloads before starting reads.
type PrefetchableReaderAt interface {
	// ReadAt reads len(p) bytes from the reader starting at offset off.
	// Blocks until the data is available or an error occurs.
	ReadAt(p []byte, off int64) (n int, err error)

	// ReadAtContext reads with caller cancellation.
	ReadAtContext(ctx context.Context, p []byte, off int64) (n int, err error)

	// Prefetch triggers segment downloads for the given byte range without blocking.
	// This is a hint to the reader to start downloading segments that will be needed soon.
	Prefetch(ctx context.Context, off, length int64)
}

// withPlaybackPriority marks a client's playback read so it waits for an
// NNTP connection slot ahead of background work (sweep, PAR2, precache,
// read-ahead bursts). A priority the caller already set is kept.
func withPlaybackPriority(ctx context.Context) context.Context {
	if !isPlaybackRead(ctx) || burstNoFill(ctx) || nntp.PriorityFrom(ctx) != nntp.PriorityNormal {
		return ctx
	}
	return nntp.WithPriority(ctx, nntp.PriorityHigh)
}
