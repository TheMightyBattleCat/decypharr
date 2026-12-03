package usenet

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A reader that could not be built (here: its buffer folder cannot be
// created, as on a full disk) is built again on the next read. Each read
// fails while the fault lasts, and the first one after it serves the file.
func TestStreamRebuildsReaderAfterFailedBuild(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	port := serveYencArticle(t, 500, 1)
	cfg := config.Get()
	cfg.Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: port, MaxConnections: 2, Priority: 1}},
		MaxConnections: 4,
	}
	// A plain file where the buffer folder should go makes every build fail.
	bufferPath := filepath.Join(t.TempDir(), "streams")
	if err := os.WriteFile(bufferPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Usenet.DiskBufferPath = bufferPath

	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	u := &Usenet{
		nntp:           client,
		logger:         zerolog.Nop(),
		maxConnections: 2,
		fs:             xsync.NewMap[string, *fsEntry](),
		failedFiles:    xsync.NewMap[string, failedFileRecord](),
	}

	file := &storage.NZBFile{
		NzbID: "nzb-rebuild",
		Name:  "movie.mkv",
		Size:  500,
		Segments: []storage.NZBSegment{
			{Number: 1, MessageID: "<rebuild-1@test>", Bytes: 500, StartOffset: 0, EndOffset: 499},
		},
	}
	entry, err := u.createEntry(file)
	if err != nil {
		t.Fatalf("createEntry: %v", err)
	}
	u.fs.Store(fsKey(file.NzbID, file.Name), entry)
	t.Cleanup(entry.cleanup)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	read := func() ([]byte, error) {
		var out bytes.Buffer
		err := u.Stream(ctx, file.NzbID, file.Name, 0, 499, &out)
		return out.Bytes(), err
	}

	for i := range 3 {
		if _, err := read(); err == nil {
			t.Fatalf("read %d with an unusable buffer folder succeeded", i)
		}
	}
	if n := entry.refCount.Load(); n != 0 {
		t.Fatalf("refCount = %d after failed reads, want 0", n)
	}

	if err := os.Remove(bufferPath); err != nil {
		t.Fatal(err)
	}
	got, err := read()
	if err != nil {
		t.Fatalf("read after the fault cleared: %v", err)
	}
	if want := bytes.Repeat([]byte{'a' - 42}, 500); !bytes.Equal(got, want) {
		t.Fatalf("read %d bytes after the fault cleared, want the 500 posted", len(got))
	}
}

// Readers asking for a file at the same time share the one reader built.
func TestConcurrentReadersShareOneBuild(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().Usenet.DiskBufferPath = t.TempDir()

	u := &Usenet{nntp: &nntp.Client{}, logger: zerolog.Nop(), maxConnections: 2}
	entry, err := u.createEntry(&storage.NZBFile{
		Name: "movie.mkv",
		Size: 500,
		Segments: []storage.NZBSegment{
			{Number: 1, MessageID: "<share-1@test>", Bytes: 500, StartOffset: 0, EndOffset: 499},
		},
	})
	if err != nil {
		t.Fatalf("createEntry: %v", err)
	}
	t.Cleanup(entry.cleanup)

	const callers = 8
	got := make(chan any, callers)
	for range callers {
		go func() {
			r, _, err := entry.getOrCreateReader()
			if err != nil {
				got <- err
				return
			}
			got <- r
		}()
	}
	first := <-got
	if err, failed := first.(error); failed {
		t.Fatalf("getOrCreateReader: %v", err)
	}
	for range callers - 1 {
		if r := <-got; r != first {
			t.Fatalf("a second reader (or an error) was returned: %v", r)
		}
	}
}
