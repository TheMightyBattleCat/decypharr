package manager

import (
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// Two share sessions on one file share one active-stream record; closing
// the first must leave the file streaming until the second closes.
func TestShareStreamsOnOneFileKeepTheRecordUntilTheLastCloses(t *testing.T) {
	data := testPattern(64 << 10)
	m, _ := newShareStreamManager(t, data)
	size := int64(len(data))

	first, err := m.OpenStreamForFile(t.Context(), shareFileInfo(size), 0, "SMB")
	if err != nil {
		t.Fatalf("first OpenStreamForFile: %v", err)
	}
	second, err := m.OpenStreamForFile(t.Context(), shareFileInfo(size), 0, "SMB")
	if err != nil {
		t.Fatalf("second OpenStreamForFile: %v", err)
	}
	if n := m.GetActiveStreamsCount(); n != 1 {
		t.Fatalf("%d active streams with two sessions on one file, want 1 row for the file", n)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if !m.Streaming(shareHash, shareFileName) {
		t.Fatal("Streaming is false after the first of two sessions closed; the second is still open")
	}
	if n := m.GetActiveStreamsCount(); n != 1 {
		t.Fatalf("%d active streams while the second session is open, want 1", n)
	}
	// A second Close of the same session must not close the other's open.
	if err := first.Close(); err != nil {
		t.Fatalf("first Close again: %v", err)
	}
	if !m.Streaming(shareHash, shareFileName) {
		t.Fatal("a repeated Close of the first session ended the second's stream")
	}

	if err := second.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if m.Streaming(shareHash, shareFileName) || m.GetActiveStreamsCount() != 0 {
		t.Fatalf("still streaming after both sessions closed (count %d)", m.GetActiveStreamsCount())
	}
}

// Mount-style TrackStream/UntrackStream pairs on one file: the record (one
// row, first open's start time and client) stays until every open is
// untracked; another file's record is never touched.
func TestTrackStreamCountsOpensPerFile(t *testing.T) {
	m := &Manager{activeStreams: xsync.NewMap[string, *ActiveStream]()}
	entry := &storage.Entry{InfoHash: "h1", Name: "Film", Files: map[string]*storage.File{
		"f.mkv": {Name: "f.mkv", InfoHash: "h1", Size: 10},
		"g.mkv": {Name: "g.mkv", InfoHash: "h1", Size: 20},
	}}

	a := m.TrackStream(entry, "f.mkv", "DFS")
	b := m.TrackStream(entry, "f.mkv", "Plex")
	other := m.TrackStream(entry, "g.mkv", "DFS")
	if a == "" || a != b {
		t.Fatalf("ids %q and %q, want one non-empty id per file", a, b)
	}
	streams := m.GetActiveStreams()
	if len(streams) != 2 {
		t.Fatalf("%d records, want one per file (2)", len(streams))
	}
	for _, s := range streams {
		if s.ID == a && s.Client != "DFS" {
			t.Fatalf("record client = %q, want the first open's (DFS)", s.Client)
		}
	}

	m.UntrackStream(a)
	if !m.Streaming("h1", "f.mkv") {
		t.Fatal("f.mkv not streaming after one of its two opens was untracked")
	}
	m.UntrackStream(other)
	if m.Streaming("h1", "g.mkv") {
		t.Fatal("g.mkv still streaming after its only open was untracked")
	}
	if !m.Streaming("h1", "f.mkv") {
		t.Fatal("untracking g.mkv ended f.mkv's remaining open")
	}
	m.UntrackStream(b)
	if m.Streaming("h1", "") || m.GetActiveStreamsCount() != 0 {
		t.Fatalf("records left after every open was untracked: %d", m.GetActiveStreamsCount())
	}
	// An untrack with nothing left is a no-op, and a fresh open starts at one.
	m.UntrackStream(b)
	c := m.TrackStream(entry, "f.mkv", "DFS")
	m.UntrackStream(c)
	if m.GetActiveStreamsCount() != 0 {
		t.Fatal("a stray untrack left a count behind: one open, one untrack, record still there")
	}
}
