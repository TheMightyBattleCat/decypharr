package vfs

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/sirrobot01/decypharr/internal/buffer"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/vfs/ranges"
)

// swapDownloadForRead replaces ReadAtContext's download step for one test.
func swapDownloadForRead(t *testing.T, fake func(*Downloaders, context.Context, ranges.Range, bool) error) {
	t.Helper()
	old := downloadForRead
	downloadForRead = fake
	t.Cleanup(func() { downloadForRead = old })
}

// A read whose range is evicted between its download and the copy (another
// read's download needed the room under the disk budget) downloads it once
// more and returns the file's bytes, not an error.
func TestReadAtContextRangeEvictedAfterDownloadIsFetchedAgain(t *testing.T) {
	c := newWritableTestCache(t)
	const size = 256 << 10
	item := newWritableTestItem(t, c, "Some.Release", "episode.mkv", size)
	t.Cleanup(func() { _ = item.buf.Close() })
	item.downloaders = &Downloaders{item: item}

	want := make([]byte, size)
	for i := range want {
		want[i] = byte(i%251) + 1
	}
	const off, length = 40000, 70000

	calls := 0
	swapDownloadForRead(t, func(dls *Downloaders, _ context.Context, r ranges.Range, _ bool) error {
		calls++
		if _, _, err := dls.item.WriteAtNoOverwrite(want[r.Pos:r.Pos+r.Size], r.Pos); err != nil {
			return err
		}
		if calls == 1 {
			// The pool's backstop punches the range before the reader
			// copies it, and drops it from the tracked ranges.
			_ = dls.item.buf.Discard(r.Pos, r.Size)
			dls.item.onBufferEvict(r.Pos, r.Size)
		}
		return nil
	})

	got := make([]byte, length)
	n, err := item.ReadAtContext(context.Background(), got, off)
	if err != nil {
		t.Fatalf("read after the range was evicted: n=%d err=%v, want the bytes", n, err)
	}
	if n != length || !bytes.Equal(got, want[off:off+length]) {
		t.Fatalf("read returned %d bytes, equal to the file's: %v", n, bytes.Equal(got[:n], want[off:off+n]))
	}
	if calls != 2 {
		t.Fatalf("download calls = %d, want 2 (one retry after the eviction)", calls)
	}
}

// A range the tracker claims but the buffer lacks (a real desync) is
// downloaded once more, then fails: one retry, not a loop.
func TestReadAtContextMissingAfterRetryFails(t *testing.T) {
	c := newWritableTestCache(t)
	const size = 256 << 10
	item := newWritableTestItem(t, c, "Some.Release", "episode.mkv", size)
	t.Cleanup(func() { _ = item.buf.Close() })
	item.downloaders = &Downloaders{item: item}
	item.metaMu.Lock()
	item.info.Rs.Insert(ranges.Range{Pos: 0, Size: size})
	item.metaMu.Unlock()

	calls := 0
	swapDownloadForRead(t, func(*Downloaders, context.Context, ranges.Range, bool) error {
		calls++
		return nil
	})

	got := make([]byte, 4096)
	_, err := item.ReadAtContext(context.Background(), got, 1000)
	if !errors.Is(err, buffer.ErrNotPresent) {
		t.Fatalf("read of a range the buffer lacks: err = %v, want ErrNotPresent", err)
	}
	if calls != 2 {
		t.Fatalf("download calls = %d, want 2", calls)
	}
}
