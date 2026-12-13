package qbit

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	json "github.com/bytedance/sonic"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A .torrent link the indexer is slow or unable to serve may work later; one
// that serves something else never will.
func TestTorrentsAddTellsFetchFailureFromBadLink(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	cfg.UseAuth = false
	cfg.DownloadFolder = t.TempDir()
	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	router := New(mgr).Routes()

	info, err := bencode.Marshal(metainfo.Info{Name: "file.bin", Length: 1, PieceLength: 16384, Pieces: make([]byte, 20)})
	if err != nil {
		t.Fatal(err)
	}
	var torrent bytes.Buffer
	if err := (&metainfo.MetaInfo{InfoBytes: info}).Write(&torrent); err != nil {
		t.Fatal(err)
	}
	// Already queued, so the add stops there: there is no debrid to submit to.
	magnet, err := utils.GetMagnetFromBytes(torrent.Bytes(), false)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Queue().Add(&storage.Entry{InfoHash: magnet.InfoHash, Name: magnet.Name, Category: "sonarr", Protocol: config.ProtocolTorrent}); err != nil {
		t.Fatal(err)
	}

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/silent":
			<-release
		case "/dropped":
			panic(http.ErrAbortHandler)
		case "/busy":
			http.Error(w, "slow down", http.StatusTooManyRequests)
		case "/down":
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case "/down-with-torrent":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write(torrent.Bytes())
		case "/gone":
			http.NotFound(w, r)
		case "/good":
			_, _ = w.Write(torrent.Bytes())
		default:
			_, _ = w.Write([]byte("<html>not a torrent</html>"))
		}
	}))
	defer srv.Close()
	defer close(release)

	for name, tt := range map[string]struct {
		path      string
		status    int
		code      string
		retryable bool
		permanent bool
		message   string
	}{
		"timeout":            {path: "/silent", status: http.StatusBadGateway, code: "torrent_fetch_failed", retryable: true},
		"connection dropped": {path: "/dropped", status: http.StatusBadGateway, code: "torrent_fetch_failed", retryable: true},
		"html body":          {path: "/page", status: http.StatusBadRequest, code: "invalid_magnet", permanent: true},
		"valid torrent":      {path: "/good", status: http.StatusOK},
		"rate limited":       {path: "/busy", status: http.StatusBadGateway, code: "torrent_fetch_failed", retryable: true, message: "429"},
		"server error":       {path: "/down", status: http.StatusBadGateway, code: "torrent_fetch_failed", retryable: true, message: "503"},
		"error with torrent": {path: "/down-with-torrent", status: http.StatusBadGateway, code: "torrent_fetch_failed", retryable: true, message: "503"},
		"not found":          {path: "/gone", status: http.StatusBadRequest, code: "invalid_magnet", permanent: true, message: "404"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			form := url.Values{"urls": {srv.URL + tt.path}, "category": {"sonarr"}}
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/torrents/add", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
			if tt.code == "" {
				return
			}
			if !strings.Contains(rec.Body.String(), tt.message) {
				t.Fatalf("response does not name %q: %s", tt.message, rec.Body.String())
			}
			var response torrentAddErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response.Code != tt.code || response.Retryable != tt.retryable || response.Permanent != tt.permanent {
				t.Fatalf("response = %#v, want code=%q retryable=%t permanent=%t", response, tt.code, tt.retryable, tt.permanent)
			}
		})
	}
}
