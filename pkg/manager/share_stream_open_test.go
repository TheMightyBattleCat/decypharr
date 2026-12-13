package manager

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The share layer (NFS/SMB, pkg/share) and the .strm export read a file
// through OpenStreamForFile / OpenStreamUntracked: Manager.Stream behind a
// pipe. The pipe itself is tested in share_stream_test.go; these tests drive
// the Manager side end to end against a stub debrid client whose download
// link is an httptest server.

const (
	shareEntryName = "Film.2024"
	shareFileName  = "Film.2024.mkv"
	shareHash      = "share-stream-hash"
)

// shareLink is the debrid download link: it serves data and records every
// request's method and Range header.
type shareLink struct {
	*httptest.Server
	mu   sync.Mutex
	reqs []string // "GET bytes=…" / "HEAD "
}

func (l *shareLink) requests() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.reqs...)
}

func (l *shareLink) gets() []string {
	var out []string
	for _, r := range l.requests() {
		if strings.HasPrefix(r, http.MethodGet+" ") {
			out = append(out, strings.TrimPrefix(r, http.MethodGet+" "))
		}
	}
	return out
}

// shareLinkClient hands out the share link for every file.
type shareLinkClient struct {
	common.Client
	url string
}

func (c shareLinkClient) SupportsCheck() bool { return false }

func (c shareLinkClient) GetDownloadLink(_ context.Context, _ string, file *types.File) (types.DownloadLink, error) {
	return types.DownloadLink{Filename: file.Name, Link: file.Link, Debrid: "stub", DownloadLink: c.url + "/" + file.Name}, nil
}

// newShareStreamManager stores one torrent entry with one file of data
// (plus an empty file) served through the stub link.
func newShareStreamManager(t *testing.T, data []byte) (*Manager, *shareLink) {
	t.Helper()
	l := &shareLink{}
	l.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.reqs = append(l.reqs, r.Method+" "+r.Header.Get("Range"))
		l.mu.Unlock()
		http.ServeContent(w, r, shareFileName, time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(l.Close)

	m := newTestManager(t)
	m.ctx = t.Context()
	m.activeStreams = xsync.NewMap[string, *ActiveStream]()
	m.streamClient = l.Client()
	clients := xsync.NewMap[string, common.Client]()
	clients.Store("stub", shareLinkClient{url: l.URL})
	m.linkService = link.New(clients, nil, nil, nil, l.Client(), 0, zerolog.Nop())

	entry := &storage.Entry{
		InfoHash: shareHash, Name: shareEntryName, Protocol: config.ProtocolTorrent,
		ActiveProvider: "stub", IsComplete: true,
		Files: map[string]*storage.File{
			shareFileName: {Name: shareFileName, InfoHash: shareHash, Size: int64(len(data))},
			"empty.nfo":   {Name: "empty.nfo", InfoHash: shareHash, Size: 0},
		},
		Providers: map[string]*storage.ProviderEntry{
			"stub": {Provider: "stub", ID: "1", Files: map[string]*storage.ProviderFile{
				shareFileName: {Id: "f1", Link: "https://host.example/f1"},
				"empty.nfo":   {Id: "f2", Link: "https://host.example/f2"},
			}},
		},
	}
	addTestEntry(t, m, entry)
	return m, l
}

func shareFileInfo(size int64) *FileInfo {
	return NewFileInfoForTest(shareEntryName, shareFileName, size)
}

// A share client's stream is listed as an active stream under its client
// name from the open until Close, connects only on the first read, streams
// from the offset it was opened at, reopens at a backward seek's offset, and
// Close removes only its own record.
func TestOpenStreamForFileStreamsFromOffsetAndTracksTheClient(t *testing.T) {
	data := testPattern(200 << 10)
	m, l := newShareStreamManager(t, data)
	size := int64(len(data))

	// A stream on another file, already open: Close must leave it.
	other := &storage.Entry{InfoHash: "other-hash", Name: "Other.Film", Files: map[string]*storage.File{
		"o.mkv": {Name: "o.mkv", InfoHash: "other-hash", Size: 10},
	}}
	otherID := m.TrackStream(other, "o.mkv", "Plex")

	s, err := m.OpenStreamForFile(t.Context(), shareFileInfo(size), 1000, "SMB")
	if err != nil {
		t.Fatalf("OpenStreamForFile: %v", err)
	}
	if s.Size() != size {
		t.Fatalf("Size = %d, want %d", s.Size(), size)
	}
	streams := m.GetActiveStreams()
	if len(streams) != 2 {
		t.Fatalf("%d active streams after the open, want 2 (the other file's and this one)", len(streams))
	}
	var mine *ActiveStream
	for _, as := range streams {
		if as.ID != otherID {
			mine = as
		}
	}
	if mine == nil || mine.Client != "SMB" || mine.FileName != shareFileName || mine.InfoHash != shareHash ||
		mine.EntryName != shareEntryName || mine.Source != "torrent" || mine.Debrid != "stub" || mine.FileSize != size {
		t.Fatalf("active stream = %+v, want client SMB on %s/%s (torrent, stub, %d bytes)", mine, shareEntryName, shareFileName, size)
	}
	// Long enough for an eager open's goroutine to reach the link.
	time.Sleep(100 * time.Millisecond)
	if reqs := l.requests(); len(reqs) != 0 {
		t.Fatalf("the open reached the link before any read: %v", reqs)
	}

	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, data[1000:]) {
		t.Fatalf("read %d bytes that differ from the file from offset 1000 (%d bytes)", len(got), len(data)-1000)
	}
	if gets := l.gets(); len(gets) != 1 || !strings.HasPrefix(gets[0], "bytes=1000-") {
		t.Fatalf("link GETs = %q, want one from offset 1000", gets)
	}

	if _, err := s.Seek(10, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	buf := make([]byte, 100)
	if _, err := io.ReadFull(s, buf); err != nil {
		t.Fatalf("read after the seek: %v", err)
	}
	if !bytes.Equal(buf, data[10:110]) {
		t.Fatal("bytes after a backward seek differ from the file at offset 10")
	}
	if gets := l.gets(); len(gets) != 2 || !strings.HasPrefix(gets[1], "bytes=10-") {
		t.Fatalf("link GETs = %q, want a second from offset 10", gets)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	streams = m.GetActiveStreams()
	if len(streams) != 1 || streams[0].ID != otherID {
		t.Fatalf("active streams after Close = %+v, want only the other file's", streams)
	}
	if _, err := s.Read(buf); err == nil {
		t.Fatal("Read after Close succeeded")
	}
}

// The .strm export's internal read streams the file but is never listed as
// a client stream.
func TestOpenStreamUntrackedIsNotListed(t *testing.T) {
	data := testPattern(64 << 10)
	m, l := newShareStreamManager(t, data)
	entry, err := m.GetEntryByName(shareEntryName, shareFileName)
	if err != nil {
		t.Fatal(err)
	}
	s, err := m.OpenStreamUntracked(t.Context(), entry, shareFileName, 0)
	if err != nil {
		t.Fatalf("OpenStreamUntracked: %v", err)
	}
	if n := m.GetActiveStreamsCount(); n != 0 {
		t.Fatalf("%d active streams after an internal open, want 0", n)
	}
	got, err := io.ReadAll(s)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("ReadAll: %d bytes, err %v; want the whole %d-byte file", len(got), err, len(data))
	}
	if n := m.GetActiveStreamsCount(); n != 0 {
		t.Fatalf("%d active streams during an internal read, want 0", n)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if gets := l.gets(); len(gets) != 1 {
		t.Fatalf("link GETs = %q, want 1", gets)
	}
}

// A stream that cannot be served is refused at the open: nothing is listed
// as an active stream and the link is never asked. An open at the very end
// of the file is allowed and reads EOF without asking the link.
func TestOpenStreamRefusalsTrackNothing(t *testing.T) {
	data := testPattern(4096)
	m, l := newShareStreamManager(t, data)
	size := int64(len(data))
	entry, err := m.GetEntryByName(shareEntryName, shareFileName)
	if err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		name string
		open func() (StreamReader, error)
	}{
		{"unknown release", func() (StreamReader, error) {
			return m.OpenStreamForFile(t.Context(), NewFileInfoForTest("No.Such.Release", shareFileName, size), 0, "SMB")
		}},
		{"unknown file", func() (StreamReader, error) {
			return m.OpenStream(t.Context(), entry, "missing.mkv", 0, "SMB")
		}},
		{"empty file", func() (StreamReader, error) {
			return m.OpenStream(t.Context(), entry, "empty.nfo", 0, "SMB")
		}},
		{"offset past the end", func() (StreamReader, error) {
			return m.OpenStreamForFile(t.Context(), shareFileInfo(size), size+1, "SMB")
		}},
		{"negative offset", func() (StreamReader, error) {
			return m.OpenStream(t.Context(), entry, shareFileName, -1, "SMB")
		}},
		{"untracked, unknown file", func() (StreamReader, error) {
			return m.OpenStreamUntracked(t.Context(), entry, "missing.mkv", 0)
		}},
	} {
		s, err := c.open()
		if err == nil {
			_ = s.Close()
			t.Errorf("%s: opened, want an error", c.name)
		}
		if n := m.GetActiveStreamsCount(); n != 0 {
			t.Fatalf("%s: %d active streams after a refused open, want 0", c.name, n)
		}
	}

	s, err := m.OpenStreamForFile(t.Context(), shareFileInfo(size), size, "SMB")
	if err != nil {
		t.Fatalf("open at the end of the file: %v", err)
	}
	if err := s.Prime(); err != nil {
		t.Fatalf("Prime at the end of the file: %v", err)
	}
	if n, err := s.Read(make([]byte, 10)); n != 0 || err != io.EOF {
		t.Fatalf("Read at the end = %d, %v; want 0, EOF", n, err)
	}
	_ = s.Close()
	if n := m.GetActiveStreamsCount(); n != 0 {
		t.Fatalf("%d active streams after Close, want 0", n)
	}
	if reqs := l.requests(); len(reqs) != 0 {
		t.Fatalf("link asked %v, want no request", reqs)
	}
}
