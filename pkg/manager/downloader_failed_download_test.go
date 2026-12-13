package manager

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A download action that fails part-way must not leave the files it had
// finished: the Arr sees Failed and may never ask for their removal. A good
// download lands byte for byte, and one cut short by a shutdown is kept.
func TestUsenetDownloadFailureRemovesTheReleaseFolder(t *testing.T) {
	for _, tc := range []struct {
		name                string
		gone, stop, wantDir bool
	}{
		{name: "complete", wantDir: true},
		{name: "article_gone", gone: true},
		{name: "shutdown", stop: true, wantDir: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			servers, fx := newP2eEnv(t, 1)
			h := newP2eHarness(t, servers[0], fx, "download-"+tc.name)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			m := h.p.manager
			m.ctx, m.logger, m.queue = ctx, zerolog.Nop(), newQueue(m.storage, "")
			m.config = config.Get()
			m.Notifications = notifications.New(&m.config.Notifications, zerolog.Nop())
			d := &Downloader{manager: m, logger: zerolog.Nop()}

			first, second := fx.posted[0], fx.posted[2]
			entry := &storage.Entry{
				InfoHash: h.nzbID, Name: p2eRelease, Protocol: config.ProtocolNZB, Category: "p2e",
				Action: config.DownloadActionDownload, SavePath: filepath.Join(t.TempDir(), "p2e"),
				Files: map[string]*storage.File{},
			}
			for _, f := range []*p2eFile{first, second} {
				entry.Files[f.name] = &storage.File{Name: f.name, InfoHash: h.nzbID, Size: int64(len(f.data))}
			}
			dir, err := entryDownloadPath(entry)
			if err != nil {
				t.Fatal(err)
			}

			// One article of the second file is gone; the first completes.
			if tc.gone {
				servers[0].set(second.ids[len(second.ids)/2], p2eNotFound)
			}
			if tc.stop {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				cancel()
			}

			err = d.processUsenetDownload(entry)
			if failed := tc.gone || tc.stop; (err != nil) != failed {
				t.Fatalf("download error = %v, want failure %v", err, failed)
			}
			if _, statErr := os.Stat(dir); (statErr == nil) != tc.wantDir {
				left, _ := os.ReadDir(dir)
				t.Fatalf("release folder present = %v, want %v (holds %v)", statErr == nil, tc.wantDir, left)
			}
			if tc.name != "complete" {
				return
			}
			for _, f := range []*p2eFile{first, second} {
				got, err := os.ReadFile(filepath.Join(dir, f.name))
				if err != nil || !bytes.Equal(got, f.data) {
					t.Errorf("downloaded %s: err %v, %d bytes, want the %d posted", f.name, err, len(got), len(f.data))
				}
			}
		})
	}
}
