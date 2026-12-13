package vfs

import (
	"context"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/mount/dfs/vfs/ranges"
)

// swapNotePlaybackTouch counts the "being played" marks ReadAtContext sends.
func swapNotePlaybackTouch(t *testing.T) *int {
	t.Helper()
	old := notePlaybackTouch
	n := 0
	notePlaybackTouch = func(*Downloaders, *CacheItem) { n++ }
	t.Cleanup(func() { notePlaybackTouch = old })
	return &n
}

// A client read the cache serves marks the file as being played, at most once
// per playbackTouchEvery. A read that has to download does not touch: it is
// marked through NotePlaybackWait instead.
func TestReadAtContextCacheHitTouchesPlayback(t *testing.T) {
	c := newWritableTestCache(t)
	const size = 256 << 10
	item := newWritableTestItem(t, c, "Some.Release", "movie.mkv", size)
	t.Cleanup(func() { _ = item.buf.Close() })
	item.downloaders = &Downloaders{item: item}

	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i%251) + 1
	}

	swapDownloadForRead(t, func(dls *Downloaders, _ context.Context, r ranges.Range, _ bool) error {

		_, _, err := dls.item.WriteAtNoOverwrite(data[r.Pos:r.Pos+r.Size], r.Pos)
		return err
	})
	touches := swapNotePlaybackTouch(t)

	buf := make([]byte, 4096)
	if _, err := item.ReadAtContext(context.Background(), buf, 0); err != nil {
		t.Fatalf("first read: %v", err)
	}
	if *touches != 0 {
		t.Fatalf("a read that downloaded sent %d touches, want 0", *touches)
	}
	for range 50 {
		if _, err := item.ReadAtContext(context.Background(), buf, 0); err != nil {
			t.Fatalf("cached read: %v", err)
		}
	}
	if *touches != 1 {
		t.Fatalf("50 cached reads in a burst sent %d touches, want 1", *touches)
	}

	// Once the interval has passed, the next cached read touches again.
	item.playbackTouchAt.Store(time.Now().Add(-playbackTouchEvery).UnixNano())
	if _, err := item.ReadAtContext(context.Background(), buf, 0); err != nil {
		t.Fatalf("cached read: %v", err)
	}
	if *touches != 2 {
		t.Fatalf("cached read after the interval: %d touches, want 2", *touches)
	}

	// A read the client already abandoned says nothing.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	item.playbackTouchAt.Store(0)
	_, _ = item.ReadAtContext(ctx, buf, 0)
	if *touches != 2 {
		t.Fatalf("an abandoned read touched: %d touches, want 2", *touches)
	}
}
