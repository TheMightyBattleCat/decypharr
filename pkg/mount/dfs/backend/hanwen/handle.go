//go:build linux || (darwin && amd64)

package hanwen

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/vfs"
)

var (
	_ = (fs.FileReader)((*Handle)(nil))
	_ = (fs.FileReleaser)((*Handle)(nil))
	_ = (fs.FileFlusher)((*Handle)(nil))
	_ = (fs.FileFsyncer)((*Handle)(nil))
)

// Handle implements file operations using the new DFS implementation
type Handle struct {
	file       *File
	info       *manager.FileInfo
	content    []byte
	streamFile *vfs.StreamingFile
	closed     atomic.Bool
	logger     *logger.RateLimitedEvent
	lastAccess atomic.Int64
}

// Read implements DFS streaming
func (fh *Handle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	fh.lastAccess.Store(time.Now().Unix())

	if fh.closed.Load() {
		return nil, syscall.EBADF
	}

	// Static content (e.g. version.txt): serve from the in-memory buffer.
	// Check this first — streamFile is nil for static files, so dereferencing
	// it below would panic.
	if len(fh.content) > 0 {
		data := fh.readFromStaticContent(off, int64(len(dest)))
		return fuse.ReadResultData(data), 0
	}

	if fh.streamFile == nil {
		return nil, syscall.EIO
	}

	if off >= fh.streamFile.Size() {
		return fuse.ReadResultData([]byte{}), 0
	}

	// Apply per-read timeout so a stalled download can't block this goroutine
	// (and therefore go-fuse's goroutine pool) indefinitely.
	readCtx, cancel := context.WithTimeout(ctx, ReadTimeout)
	defer cancel()

	n, err := fh.streamFile.ReadAtContext(readCtx, dest, off)
	if errno := readErrno(n, len(dest), off, fh.streamFile.Size(), err); errno != 0 {
		return nil, errno
	}
	return fuse.ReadResultData(dest[:n]), 0
}

// readErrno decides the reply to a READ of want bytes at off in a file of
// size bytes that got n of them and err. 0 (reply with the bytes) only for a
// full read or one that ends at the end of the file: Linux takes a shorter
// successful reply for end of file and lowers the file's size to it.
func readErrno(n, want int, off, size int64, err error) syscall.Errno {
	switch {
	case err == nil || errors.Is(err, io.EOF):
		if n == want || off+int64(n) >= size {
			return 0
		}
		return syscall.EIO
	case errors.Is(err, syscall.EBADF):
		return syscall.EBADF
	case errors.Is(err, context.DeadlineExceeded):
		return syscall.ETIMEDOUT
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	default:
		return syscall.EIO
	}
}

// readFromStaticContent handles static content
func (fh *Handle) readFromStaticContent(offset, size int64) []byte {
	content := fh.content
	end := offset + size
	if end > int64(len(content)) {
		end = int64(len(content))
	}
	if offset >= int64(len(content)) {
		return []byte{}
	}
	return content[offset:end]
}

// Release closes the file handle
func (fh *Handle) Release(ctx context.Context) syscall.Errno {
	if !fh.closed.CompareAndSwap(false, true) {
		return 0
	}

	if fh.streamFile != nil {
		fh.streamFile.Close()
		if fh.file != nil && fh.file.vfs != nil {
			fh.file.vfs.ReleaseFile(fh.info, fh.streamFile)
		}
	}

	return 0
}

func (fh *Handle) Flush(ctx context.Context) syscall.Errno {
	return 0
}

func (fh *Handle) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	return 0
}
