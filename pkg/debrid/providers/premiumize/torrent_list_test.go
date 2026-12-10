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

// A finished transfer Premiumize has not linked any file for yet is listed
// as downloading, so the refresh does not read it as gone. A running
// transfer stays off the list.
func TestGetTorrentsListsAFinishedTransferWithNoLinksAsDownloading(t *testing.T) {
	config.SetConfigPath(t.TempDir())

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/transfer/list", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{
			"status":"success",
			"transfers":[
				{"id":"transfer-a","name":"Release A","status":"finished","progress":1,"folder_id":"folder-a","file_id":null},
				{"id":"transfer-b","name":"Release B","status":"seeding","progress":1,"folder_id":null,"file_id":"file-b"},
				{"id":"transfer-c","name":"Release C","status":"running","progress":0.5,"folder_id":null,"file_id":null}
			]
		}`)
	})
	mux.HandleFunc("GET /api/folder/list", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"status":"success","folder_id":"folder-a","content":[]}`)
	})
	mux.HandleFunc("GET /api/item/details", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"id":"file-b","name":"b.mkv","size":1024,"link":""}`)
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
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d torrents (%v), want the two finished ones", len(got), got)
	}
	for i, want := range []struct{ id, name string }{{"transfer-a", "Release A"}, {"transfer-b", "Release B"}} {
		tr := got[i]
		if tr.Id != want.id || tr.Name != want.name || tr.InfoHash == "" {
			t.Errorf("torrent %d = %q %q (hash %q), want %q %q", i, tr.Id, tr.Name, tr.InfoHash, want.id, want.name)
		}
		if tr.Status != types.TorrentStatusDownloading || len(tr.Files) != 0 {
			t.Errorf("%s: status %q with %d files, want downloading with none", tr.Name, tr.Status, len(tr.Files))
		}
	}
}
