//go:build linux || (darwin && amd64)

package hanwen

import (
	"context"
	"fmt"
	"io"
	"syscall"
	"testing"
)

// A READ is answered with bytes only when it got all it asked for, or all
// there is before the end of the file; the kernel takes any other short
// success for end of file.
func TestReadErrnoNeverShortBelowFileSize(t *testing.T) {
	const size, want = 1000, 100
	wrapped := func(err error) error { return fmt.Errorf("download failed: %w", err) }
	for _, tc := range []struct {
		name  string
		n     int
		off   int64
		err   error
		errno syscall.Errno
	}{
		{"full read", want, 0, nil, 0},
		{"full read ending at the end of the file", want, size - want, io.EOF, 0},
		{"last bytes of the file", 40, size - 40, io.EOF, 0},
		{"short with no error below the size", 40, 0, nil, syscall.EIO},
		{"short with EOF below the size", 40, 0, io.EOF, syscall.EIO},
		{"nothing with a wrapped EOF", 0, 0, wrapped(io.EOF), syscall.EIO},
		{"article cut off", 0, 0, wrapped(io.ErrUnexpectedEOF), syscall.EIO},
		{"article cut off after some bytes", 40, 0, io.ErrUnexpectedEOF, syscall.EIO},
		{"interrupted", 0, 0, wrapped(context.Canceled), syscall.EINTR},
		{"interrupted after some bytes", 40, 0, context.Canceled, syscall.EINTR},
		{"timed out", 0, 0, wrapped(context.DeadlineExceeded), syscall.ETIMEDOUT},
		{"closed", 0, 0, syscall.EBADF, syscall.EBADF},
	} {
		if got := readErrno(tc.n, want, tc.off, size, tc.err); got != tc.errno {
			t.Errorf("%s: errno %d (%v), want %d (%v)", tc.name, int(got), got, int(tc.errno), tc.errno)
		}
	}
}
