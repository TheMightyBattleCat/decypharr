package premiumize

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// A finished transfer whose folder could not be read is still on the
// account: the list returns the others with types.ErrTorrentListIncomplete
// so the refresh does not remove the unread one from the library.
func TestGetTorrentsUnreadTransferMarksTheListIncomplete(t *testing.T) {
	config.SetConfigPath(t.TempDir())

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/transfer/list", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{
			"status":"success",
			"transfers":[
				{"id":"transfer-a","name":"Release A","status":"finished","progress":1,"folder_id":"folder-a","file_id":null},
				{"id":"transfer-b","name":"Release B","status":"finished","progress":1,"folder_id":"folder-b","file_id":null}
			]
		}`)
	})
	mux.HandleFunc("GET /api/folder/list", func(w http.ResponseWriter, r *http.Request) {
		folderID := r.URL.Query().Get("id")
		if folderID == "folder-b" {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{
			"status":"success",
			"folder_id":%q,
			"content":[{"id":%q,"name":%q,"type":"file","size":1024,"link":%q}]
		}`, folderID, "file-"+folderID, folderID+".mkv", "https://example.com/"+folderID)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	pm := &Premiumize{
		Host:                server.URL,
		client:              request.New(request.WithMaxRetries(0)),
		config:              config.Debrid{Name: "premiumize-primary"},
		logger:              zerolog.Nop(),
		validateFileAllowed: func(string, int64) error { return nil },
	}

	got, err := pm.GetTorrents()
	if !errors.Is(err, types.ErrTorrentListIncomplete) {
		t.Fatalf("err = %v, want types.ErrTorrentListIncomplete", err)
	}
	if len(got) != 1 || got[0].Name != "Release A" {
		t.Fatalf("got %d torrents (%v), want the one that was read", len(got), got)
	}
}
