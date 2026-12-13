package manager

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/retry"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

const (
	streamBufferSize = 256 * 1024
)

// streamBufPool provides reusable buffers for streaming to reduce GC pressure.
// Each buffer is 256KB - prevents per-request allocations.
var streamBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, streamBufferSize)
		return &buf
	},
}

// ActiveStream represents a currently active streaming file
type ActiveStream struct {
	ID         string `json:"id"`
	EntryName  string `json:"entry_name"`
	InfoHash   string `json:"info_hash,omitempty"`
	FileName   string `json:"file_name"`
	FileSize   int64  `json:"file_size"`
	Source     string `json:"source"` // "torrent" or "nzb"
	StartedAt  int64  `json:"started_at"`
	LastActive int64  `json:"last_active"` // Last activity timestamp (for observability)
	Debrid     string `json:"debrid,omitempty"`
	Client     string `json:"client,omitempty"` // Client identifier (User-Agent for WebDAV, "DFS" for DFS)

	// opens counts the open streams that share this record (one per
	// TrackStream not yet untracked). A record is never changed once
	// stored: each register or unregister stores a copy.
	opens int
}

// === Active Streams Tracking ===

// registerStream registers an active stream for observability.
// Returns the stream ID so the caller can remove it when streaming completes.
func (m *Manager) registerStream(entryName, infoHash, fileName string, fileSize int64, source, debrid, client string) string {
	// Use deterministic ID to ensure a single entry per file. A re-grab
	// usually keeps the release name, so the InfoHash is part of it: the old
	// grab's stream and its replacement's must not share (and overwrite, and
	// on close remove) one record - see Repair.deleteEntryWhenIdle.
	streamID := entryName + ":" + fileName
	if infoHash != "" {
		streamID += "@" + infoHash
	}
	now := utils.NowUnix()

	// Several streams can be open on one file at once (the share layer
	// opens one per fetch, the mount one per playback handle), so the
	// record counts its opens and goes only when the last one closes.
	m.activeStreams.Compute(streamID, func(old *ActiveStream, loaded bool) (*ActiveStream, xsync.ComputeOp) {
		if loaded {
			next := *old
			next.opens++
			next.LastActive = now
			return &next, xsync.UpdateOp
		}
		return &ActiveStream{
			ID:         streamID,
			EntryName:  entryName,
			InfoHash:   infoHash,
			FileName:   fileName,
			FileSize:   fileSize,
			Source:     source,
			StartedAt:  now,
			LastActive: now,
			Debrid:     debrid,
			Client:     client,
			opens:      1,
		}, xsync.UpdateOp
	})
	return streamID
}

// unregisterStream closes one open of an active stream record, and removes
// the record when it was the last.
func (m *Manager) unregisterStream(streamID string) {
	if streamID == "" {
		return
	}
	m.activeStreams.Compute(streamID, func(old *ActiveStream, loaded bool) (*ActiveStream, xsync.ComputeOp) {
		if !loaded {
			return old, xsync.CancelOp
		}
		if old.opens <= 1 {
			return nil, xsync.DeleteOp
		}
		next := *old
		next.opens--
		return &next, xsync.UpdateOp
	})
}

// GetActiveStreams returns all currently active streams.
func (m *Manager) GetActiveStreams() []*ActiveStream {
	var streams []*ActiveStream
	m.activeStreams.Range(func(_ string, stream *ActiveStream) bool {
		streams = append(streams, stream)
		return true
	})
	return streams
}

// GetActiveStreamsCount returns the number of active streams.
func (m *Manager) GetActiveStreamsCount() int {
	return m.activeStreams.Size()
}

type StreamError struct {
	Err       error
	Retryable bool
	LinkError bool // true if we should try a new link
}

func (e StreamError) Error() string {
	return e.Err.Error()
}

// StreamMetadata describes the headers/status for a streaming response before data flows.
type StreamMetadata struct {
	Header        http.Header
	StatusCode    int
	ContentLength int64
}

// StreamReadyFunc allows callers to copy headers/status before streaming begins.
type StreamReadyFunc func(*StreamMetadata) error

// isConnectionError checks if the error is related to connection issues
func isConnectionError(err error) bool {
	if err == nil {
		return false
	}

	errStr := err.Error()
	// Check for common connection errors
	if strings.Contains(errStr, "EOF") ||
		strings.Contains(errStr, "connection reset by peer") ||
		strings.Contains(errStr, "broken pipe") ||
		strings.Contains(errStr, "connection refused") {
		return true
	}

	// Check for net.Error types
	var netErr net.Error
	return errors.As(err, &netErr)
}

// ContextForVerificationRead marks ctx as an internal verification read (see
// usenet.ContextForVerificationRead): the segment fetcher skips padding and
// PAR2-patch serving for a confirmed-dead segment on this read, surfacing the
// real NNTP error instead. Used by the WebDAV handler for internal-token
// reads (ffprobe import/sweep checks), so a broken grab can't pass validation
// by way of the padding that makes it playable for real clients.
func ContextForVerificationRead(ctx context.Context) context.Context {
	return usenet.ContextForVerificationRead(ctx)
}

// Stream streams a file from an entry to the provided writer within the specified byte range.
// client identifies the caller (e.g., User-Agent for WebDAV, "DFS" for DFS mount).
func (m *Manager) Stream(ctx context.Context, entry *storage.Entry, filename string, start, end int64, writer io.Writer, onReady StreamReadyFunc, client string) error {
	if writer == nil {
		return fmt.Errorf("writer is nil")
	}

	// get file info for size
	file, ok := entry.Files[filename]
	if !ok {
		return retry.Unrecoverable(fmt.Errorf("file %s not found", filename))
	}
	start, end, err := normalizeStreamRange(file.Size, start, end)

	if err != nil {
		return retry.Unrecoverable(fmt.Errorf("invalid stream range for file %s: %w", filename, err))
	}

	// Route based on protocol
	if entry.Protocol == config.ProtocolNZB {
		return m.streamUsenet(ctx, entry, filename, start, end, writer, onReady)
	}

	// Default to HTTP streaming for torrents
	return m.streamHTTP(ctx, entry, filename, start, end, writer, onReady)
}

// ContextForBufferedPlayback marks a Stream call that fills a buffer in front
// of the client (the DFS mount's downloaders), so its waits aren't taken for
// the player waiting - see usenet.ContextForBufferedPlayback.
func ContextForBufferedPlayback(ctx context.Context) context.Context {
	return usenet.ContextForBufferedPlayback(ctx)
}

// ObserveMountRead tells pre-cache a mount client read entry's filename at
// off - see Precache.Observe. streamUsenet reports every read that misses
// the DFS cache; the mount reports reads it served from the cache, which
// never reach Stream. Without them a fully cached episode never advanced a
// finite-depth walk unless Plex was configured (its progress poll covers
// that case, so with Plex configured this does nothing - and Observe's Plex
// gate can fetch sessions over HTTP, which must not happen on a mount read).
// A no-op for anything but a usenet entry.
func (m *Manager) ObserveMountRead(entry *storage.Entry, filename string, off, size int64) {
	if entry == nil || entry.Protocol != config.ProtocolNZB || m.precache == nil || config.Get().Plex.Enabled() {
		return
	}
	m.precache.Observe(entry, filename, off, size)
}

// NotePlaybackWait records that a client read of entry's filename waited d
// on the buffer in front of Stream - see usenet.Usenet.NotePlaybackWait. A
// no-op for anything but a usenet entry.
func (m *Manager) NotePlaybackWait(entry *storage.Entry, filename string, d time.Duration) {
	if entry == nil || entry.Protocol != config.ProtocolNZB || m.usenet == nil {
		return
	}
	m.usenet.NotePlaybackWait(entry.InfoHash, filename, d)
}

// NotePlaybackTouch records that a client read of entry's filename was served
// from the buffer in front of Stream without waiting - see
// usenet.Usenet.NotePlaybackTouch. A no-op for anything but a usenet entry.
func (m *Manager) NotePlaybackTouch(entry *storage.Entry, filename string) {
	if entry == nil || entry.Protocol != config.ProtocolNZB || m.usenet == nil {
		return
	}
	m.usenet.NotePlaybackTouch(entry.InfoHash, filename)
}

// TrackStream registers an active stream for observability and returns the stream ID.
// Call UntrackStream with the returned ID when streaming completes.
func (m *Manager) TrackStream(entry *storage.Entry, filename, client string) string {
	if entry == nil {
		return ""
	}
	file, ok := entry.Files[filename]
	if !ok {
		return ""
	}

	var source, debrid string
	if entry.Protocol == config.ProtocolNZB {
		source = "nzb"
	} else {
		source = "torrent"
		debrid = entry.ActiveProvider
	}

	return m.registerStream(entry.Name, entry.InfoHash, filename, file.Size, source, debrid, client)
}

// Streaming reports whether a client stream is open on any file of the
// entry with this InfoHash (the DFS mount registers one per playback
// session - see TrackStream). With filename set, only that file counts.
func (m *Manager) Streaming(infoHash, filename string) bool {
	if m == nil || m.activeStreams == nil || infoHash == "" {
		return false
	}
	found := false
	m.activeStreams.Range(func(_ string, s *ActiveStream) bool {
		if s.InfoHash == infoHash && (filename == "" || s.FileName == filename) {
			found = true
			return false
		}
		return true
	})
	return found
}

// UntrackStream removes a previously-registered active stream if the ID is non-empty.
func (m *Manager) UntrackStream(streamID string) {
	m.unregisterStream(streamID)
}

// streamHTTP handles streaming for torrent files via HTTP
func (m *Manager) streamHTTP(ctx context.Context, torrent *storage.Entry, filename string, start, end int64, writer io.Writer, onReady StreamReadyFunc) error {
	file, ok := torrent.Files[filename]
	if !ok {
		return fmt.Errorf("file not found in entry: %s", filename)
	}

	// Get the validated download link using the link service
	downloadLink, err := m.linkService.GetLink(ctx, torrent, filename)
	if err != nil {
		return fmt.Errorf("failed to get download link: %w", err)
	}
	return m.streamLink(ctx, downloadLink.DownloadLink, file, start, end, writer, onReady)
}

// streamLink streams bytes start-end of file (offsets inside the file, end
// inclusive) from its download link.
//
// A file with a byte range is a slice of its link: one file inside a stored
// RAR that the debrid provider did not unpack. Its bytes sit at
// ByteRange[0] onwards, so the link is asked for the range moved by that
// much. This is the one place the offset is applied, for every caller of
// Stream (WebDAV, /stream, the mount, the share and .strm pipe); callers
// pass offsets inside the file. Everything the client sees - the length, the
// status, Content-Range - stays in the file's own coordinates.
func (m *Manager) streamLink(ctx context.Context, url string, file *storage.File, start, end int64, writer io.Writer, onReady StreamReadyFunc) error {
	expectedLen := end - start + 1

	linkStart, linkEnd := start, end
	sliced := file.ByteRange != nil
	if sliced {
		linkStart += file.ByteRange[0]
		linkEnd += file.ByteRange[0]
	}

	// Get buffer from pool - reduces GC pressure significantly
	bufPtr := streamBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer streamBufPool.Put(bufPtr)

	resp, reqErr := m.doRequest(ctx, url, linkStart, linkEnd)
	if reqErr != nil {
		// Network/connection error - retriable
		return reqErr
	}

	// A link that answers a range request with the whole body is sending the
	// archive from its first byte, not the slice asked for.
	if sliced && linkStart > 0 && resp.StatusCode == http.StatusOK {
		resp.Body.Close()
		return retry.Unrecoverable(StreamError{
			Err:       fmt.Errorf("link ignored the byte range %d-%d of %s", linkStart, linkEnd, file.Name),
			Retryable: false,
			LinkError: false,
		})
	}

	// Got response - check status
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusPartialContent {
		var header http.Header
		if onReady != nil {
			header = resp.Header.Clone()
		}
		meta := &StreamMetadata{
			Header:        header,
			StatusCode:    resp.StatusCode,
			ContentLength: resp.ContentLength,
		}

		isPartial := expectedLen > 0 && (start > 0 || end < file.Size-1)
		if expectedLen > 0 {
			meta.ContentLength = expectedLen
			if header != nil {
				header["Content-Length"] = []string{strconv.FormatInt(expectedLen, 10)}
			}
		}
		switch {
		case sliced && isPartial:
			// The link's own Content-Range counts from the start of the
			// archive and gives the archive's size.
			meta.StatusCode = http.StatusPartialContent
			if header != nil {
				header["Content-Range"] = []string{buildContentRange(start, end, file.Size)}
			}
		case sliced:
			// The whole file: a 206 to the link, but a 200 to the client.
			meta.StatusCode = http.StatusOK
			if header != nil {
				header.Del("Content-Range")
			}
		case !isPartial && resp.StatusCode == http.StatusPartialContent:
			// The link was always asked for a range; the whole file is
			// still a 200 to the client.
			meta.StatusCode = http.StatusOK
			if header != nil {
				header.Del("Content-Range")
			}
		case isPartial && resp.StatusCode == http.StatusOK:
			meta.StatusCode = http.StatusPartialContent
			if header != nil {
				header["Content-Range"] = []string{buildContentRange(start, end, file.Size)}
			}
		}

		if onReady != nil {
			if readyErr := onReady(meta); readyErr != nil {
				resp.Body.Close()
				return retry.Unrecoverable(readyErr)
			}
		}

		// Stream response body into provided writer
		reader := io.Reader(resp.Body)
		if expectedLen > 0 {
			reader = io.LimitReader(resp.Body, expectedLen)
		}
		n, copyErr := io.CopyBuffer(writer, reader, buf)
		resp.Body.Close()

		if expectedLen > 0 && n < expectedLen && copyErr == nil {
			copyErr = io.ErrUnexpectedEOF
		}

		if copyErr != nil && copyErr != io.EOF {
			// Check if this is a retriable error (timeout, network issue)
			// vs a permanent error (context cancelled by user)
			if ctx.Err() != nil {
				// User/system cancelled - don't retry
				return retry.Unrecoverable(ctx.Err())
			}
			if isConnectionError(copyErr) || strings.Contains(copyErr.Error(), "timeout") {
				// Network/timeout error - retriable
				return copyErr
			}
			// Unknown error - don't retry to avoid infinite loops
			return retry.Unrecoverable(copyErr)
		}
		return nil
	}

	resp.Body.Close()
	return retry.Unrecoverable(StreamError{
		Err:       fmt.Errorf("unexpected HTTP status: %d", resp.StatusCode),
		Retryable: false,
		LinkError: false,
	})
}

// StreamFailureCause returns a recorded permanent stream failure for an NZB
// file (e.g. article-not-found from a prior read/prefetch), or nil. Used to
// surface the real cause when a stream produces no data because the file's
// bodies are missing, so the circuit breaker and playback-repair escalation
// classify it correctly instead of seeing a generic error.
func (m *Manager) StreamFailureCause(entry *storage.Entry, filename string) error {
	if m.usenet == nil || entry == nil || !entry.IsNZB() {
		return nil
	}
	return m.usenet.FailedFileCause(entry.InfoHash, filename)
}

// streamUsenet handles streaming for NZB files via usenet
func (m *Manager) streamUsenet(ctx context.Context, entry *storage.Entry, filename string, start, end int64, writer io.Writer, onReady StreamReadyFunc) error {
	if m.usenet == nil {
		return retry.Unrecoverable(fmt.Errorf("usenet client not configured"))
	}

	file, ok := entry.Files[filename]
	if !ok {
		return retry.Unrecoverable(fmt.Errorf("file not found in entry: %s", filename))
	}

	contentLength := end - start + 1

	// Only build headers if onReady callback is provided (avoids allocations for DFS streaming)
	if onReady != nil {
		statusCode := http.StatusOK
		header := make(http.Header, 4) // Pre-size to avoid rehashing
		header["Accept-Ranges"] = []string{"bytes"}
		header["Content-Length"] = []string{strconv.FormatInt(contentLength, 10)}
		if start > 0 || end < file.Size-1 {
			statusCode = http.StatusPartialContent
			header["Content-Range"] = []string{buildContentRange(start, end, file.Size)}
		}
		header["Content-Type"] = []string{utils.GetContentType(filename)}

		if err := onReady(&StreamMetadata{
			Header:        header,
			StatusCode:    statusCode,
			ContentLength: contentLength,
		}); err != nil {
			return err
		}
	}

	// Read-ahead precache: track this file's read position and, once it
	// crosses the configured threshold, kick off a background aggressive
	// cache-ahead pass (see precache.go). No-op if disabled/already
	// triggered for this file. Skip entirely for internal verification
	// reads (ffprobe import/sweep checks) - those shouldn't be able to
	// trigger a read-ahead burst or next-episode search on their own.
	if !usenet.IsVerificationRead(ctx) {
		m.precache.Observe(entry, filename, start, file.Size)
	}

	// Stream NZB content directly into writer
	return m.usenet.Stream(ctx, entry.InfoHash, filename, start, end, writer)
}

func normalizeStreamRange(size, start, end int64) (int64, int64, error) {
	if size <= 0 {
		return 0, 0, fmt.Errorf("invalid file size %d", size)
	}

	if start < 0 {
		start = 0
	}
	if end == -1 || end >= size {
		end = size - 1
	}
	if start >= size {
		return 0, 0, fmt.Errorf("requested start %d beyond file size %d", start, size)
	}
	if end < start {
		return 0, 0, fmt.Errorf("invalid byte range %d-%d", start, end)
	}
	return start, end, nil
}

func (m *Manager) doRequest(ctx context.Context, url string, start, end int64) (*http.Response, error) {
	var resp *http.Response

	err := retry.Do(
		func() error {
			req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if reqErr != nil {
				return retry.Unrecoverable(StreamError{Err: reqErr, Retryable: false})
			}

			// Set range header
			if start > 0 || end > 0 {
				req.Header.Set("Range", buildHTTPRange(start, end))
			}

			// Set optimized headers for streaming
			req.Header.Set("Connection", "keep-alive")
			req.Header.Set("Accept-Encoding", "identity") // Disable compression for streaming
			req.Header.Set("Cache-Control", "no-cache")

			var doErr error
			resp, doErr = m.streamClient.Do(req)
			if doErr != nil {
				// Check if it's a connection error that we should retry
				if isConnectionError(doErr) {
					return doErr
				}
				return retry.Unrecoverable(StreamError{Err: doErr, Retryable: true})
			}
			return nil
		},
		retry.Context(ctx),
		retry.Attempts(uint(m.config.Retries)+1),
		retry.Delay(config.DefaultRetryDelay),
		retry.MaxDelay(config.DefaultRetryDelayMax),
		retry.DelayType(retry.FixedDelay),
		retry.LastErrorOnly(true),
	)

	if err != nil {
		return nil, StreamError{Err: fmt.Errorf("connection retry exhausted: %w", err), Retryable: true}
	}
	return resp, nil
}

func buildContentRange(start, end, total int64) string {
	var b strings.Builder
	b.Grow(64)
	b.WriteString("bytes ")
	b.WriteString(strconv.FormatInt(start, 10))
	b.WriteByte('-')
	if end >= start {
		b.WriteString(strconv.FormatInt(end, 10))
	} else {
		b.WriteByte('*')
	}
	b.WriteByte('/')
	b.WriteString(strconv.FormatInt(total, 10))
	return b.String()
}

func buildHTTPRange(start, end int64) string {
	var b strings.Builder
	b.Grow(32)
	b.WriteString("bytes=")
	b.WriteString(strconv.FormatInt(start, 10))
	b.WriteByte('-')
	if end >= start {
		b.WriteString(strconv.FormatInt(end, 10))
	}
	return b.String()
}
