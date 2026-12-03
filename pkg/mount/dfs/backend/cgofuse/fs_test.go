package cgofuse

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/winfsp/cgofuse/fuse"
)

// A read returns its byte count only when it got everything up to the end of
// the file (want is already clipped to it); anything shorter is an error.
func TestReadResultNeverShortSuccess(t *testing.T) {
	const want = 100
	wrapped := func(err error) error { return fmt.Errorf("download failed: %w", err) }
	for _, tc := range []struct {
		name   string
		n      int
		err    error
		result int
	}{
		{"full read", want, nil, want},
		{"full read with EOF", want, io.EOF, want},
		{"short with no error", 40, nil, -fuse.EIO},
		{"short with EOF", 40, io.EOF, -fuse.EIO},
		{"article cut off after some bytes", 40, io.ErrUnexpectedEOF, -fuse.EIO},
		{"article cut off", 0, wrapped(io.ErrUnexpectedEOF), -fuse.EIO},
		{"interrupted after some bytes", 40, context.Canceled, -fuse.EINTR},
		{"timed out", 0, wrapped(context.DeadlineExceeded), -fuse.ETIMEDOUT},
	} {
		if got := readResult(tc.n, want, tc.err); got != tc.result {
			t.Errorf("%s: %d, want %d", tc.name, got, tc.result)
		}
	}
}
