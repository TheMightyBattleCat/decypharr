package manager

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A transfer that fails leaves neither the cut file under its name nor the
// working file; a finished one has only the final name.
func TestLocalDownloaderLeavesNoPartialFile(t *testing.T) {
	payload := bytes.Repeat([]byte("cut-transfer"), 8192)
	for _, cut := range []bool{false, true} {
		t.Run("cut="+strconv.FormatBool(cut), func(t *testing.T) {
			var gets atomic.Int32
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp := &http.Response{
					StatusCode: http.StatusOK, ContentLength: int64(len(payload)),
					Header: http.Header{"Accept-Ranges": {"bytes"}}, Body: http.NoBody, Request: r,
				}
				if r.Method == http.MethodHead {
					return resp, nil
				}
				switch {
				case !cut:
					resp.Body = io.NopCloser(bytes.NewReader(payload))
				case gets.Add(1) == 1:
					resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(payload[:len(payload)/2]), unexpectedEOFReader{}))
				default: // the resume is refused for good
					resp.StatusCode, resp.ContentLength = http.StatusNotFound, 0
				}
				return resp, nil
			})}
			d := &Downloader{manager: &Manager{ctx: t.Context(), streamClient: client}, logger: zerolog.Nop()}
			dir := t.TempDir()
			dest := filepath.Join(dir, "release.mkv")

			err := d.localDownloader("https://cdn.example/release.mkv", dest, nil, nil)
			left, _ := os.ReadDir(dir)
			if cut {
				if err == nil || len(left) != 0 {
					t.Fatalf("error = %v, files left = %v; want a failure and none", err, left)
				}
				return
			}
			got, readErr := os.ReadFile(dest)
			if err != nil || readErr != nil || !bytes.Equal(got, payload) || len(left) != 1 {
				t.Fatalf("error = %v, read = %v, %d bytes, files = %v", err, readErr, len(got), left)
			}
		})
	}
}

// linkStubClient hands out a link per file and refuses the file named bad.
type linkStubClient struct {
	common.Client
	bad string
}

func (c linkStubClient) SupportsCheck() bool { return false }

func (c linkStubClient) GetDownloadLink(_ context.Context, _ string, file *types.File) (types.DownloadLink, error) {
	if file.Name == c.bad {
		return types.DownloadLink{}, errors.New("503 Service Unavailable")
	}
	return types.DownloadLink{
		Filename: file.Name, Link: file.Link, Debrid: "stub",
		DownloadLink: "https://cdn.example/" + file.Name,
	}, nil
}

// One file without a link fails the whole release: it is not completed with
// the others, nothing is fetched, and no release folder is left.
func TestTorrentDownloadNeverCompletesWithAFileMissing(t *testing.T) {
	config.Reset()
	t.Cleanup(config.Reset)
	config.SetConfigPath(t.TempDir())

	payload := []byte("episode bytes")
	for _, tc := range []struct {
		name, bad, kept string
		gets            int32
	}{
		{name: "all links", gets: 2},
		{name: "one kept from before a restart", kept: "e01.mkv", gets: 1},
		{name: "one refused", bad: "e02.mkv"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets atomic.Int32
			httpClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp := &http.Response{
					StatusCode: http.StatusOK, ContentLength: int64(len(payload)),
					Header: http.Header{}, Body: http.NoBody, Request: r,
				}
				if r.Method == http.MethodGet {
					gets.Add(1)
					resp.Body = io.NopCloser(bytes.NewReader(payload))
				}
				return resp, nil
			})}
			store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			clients := xsync.NewMap[string, common.Client]()
			clients.Store("stub", linkStubClient{bad: tc.bad})
			m := &Manager{
				storage: store, ctx: t.Context(), queue: newQueue(store, ""), logger: zerolog.Nop(),
				streamClient: httpClient, config: config.Get(), arr: arr.NewStorage(),
				linkService: link.New(clients, nil, nil, nil, httpClient, 0, zerolog.Nop()),
			}
			m.Notifications = notifications.New(&m.config.Notifications, zerolog.Nop())
			d := &Downloader{manager: m, logger: zerolog.Nop()}

			entry := &storage.Entry{
				InfoHash: "h", Name: "Rel", Protocol: config.ProtocolTorrent, Category: "sonarr",
				Action: config.DownloadActionDownload, SavePath: filepath.Join(t.TempDir(), "sonarr"),
				ActiveProvider: "stub",
				Files:          map[string]*storage.File{},
				Providers: map[string]*storage.ProviderEntry{
					"stub": {Provider: "stub", ID: "1", Files: map[string]*storage.ProviderFile{}},
				},
			}
			names := []string{"e01.mkv", "e02.mkv"}
			for _, n := range names {
				entry.Files[n] = &storage.File{Name: n, InfoHash: "h", Size: int64(len(payload))}
				entry.Providers["stub"].Files[n] = &storage.ProviderFile{Id: n, Link: "https://host.example/" + n}
			}
			dir, err := entryDownloadPath(entry)
			if err != nil {
				t.Fatal(err)
			}

			if tc.kept != "" {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, tc.kept), payload, 0o644); err != nil {
					t.Fatal(err)
				}
			}

			err = d.processTorrentDownload(entry)
			if gets.Load() != tc.gets {
				t.Errorf("files fetched = %d, want %d", gets.Load(), tc.gets)
			}
			if tc.bad == "" {
				if err != nil {
					t.Fatalf("download: %v", err)
				}
				for _, n := range names {
					if got, err := os.ReadFile(filepath.Join(dir, n)); err != nil || !bytes.Equal(got, payload) {
						t.Errorf("%s: err %v, bytes %q", n, err, got)
					}
				}
				return
			}
			if err == nil || entry.IsComplete {
				t.Errorf("error = %v, complete = %v; want a failed, incomplete release", err, entry.IsComplete)
			}
			if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
				t.Errorf("release folder left behind (%v)", statErr)
			}
		})
	}
}
