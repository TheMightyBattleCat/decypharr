package arr

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// refusingArr answers every request with status, except the paths in ok,
// which answer 200 with their body. It counts requests per method+path.
type refusingArr struct {
	mu     sync.Mutex
	hits   map[string]int
	status int
	ok     map[string]string
}

func newRefusingArr(t *testing.T, status int, ok map[string]string) (*refusingArr, *httptest.Server) {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	f := &refusingArr{hits: map[string]int{}, status: status, ok: ok}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.hits[r.Method+" "+r.URL.Path]++
		f.mu.Unlock()
		if body, ok := f.ok[r.Method+" "+r.URL.Path]; ok {
			_, _ = w.Write([]byte(body))
			return
		}
		w.WriteHeader(f.status)
		_, _ = w.Write([]byte(`{"message":"refused by the fake Arr"}`))
	}))
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *refusingArr) count(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits[key]
}

func (f *refusingArr) countPrefix(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for k, v := range f.hits {
		if strings.HasPrefix(k, prefix) {
			n += v
		}
	}
	return n
}

// A refused manual-import scan is an error naming the status, not "no files
// found".
func TestImportReportsARefusedScan(t *testing.T) {
	_, srv := newRefusingArr(t, http.StatusUnauthorized, nil)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")
	_, err := a.Import("abc")
	if err == nil {
		t.Fatal("Import: no error on a 401 scan")
	}
	if !strings.Contains(err.Error(), "401") || strings.Contains(err.Error(), "no files found") {
		t.Fatalf("Import error = %q; want the 401 named, not \"no files found\"", err)
	}
}

// A refused ManualImport command is an error naming the status.
func TestImportReportsARefusedCommand(t *testing.T) {
	f, srv := newRefusingArr(t, http.StatusBadRequest, map[string]string{
		"GET /api/v3/manualimport": `[{"path":"/dl/Film.mkv","folderName":"Film","movie":{"id":9},"quality":{"quality":{"id":7}}}]`,
	})
	a := New("radarr", srv.URL, "k", false, nil, "", "manual")
	body, err := a.Import("abc")
	if body != nil {
		_ = body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("Import error = %v; want the command's 400 named", err)
	}
	if f.count("POST /api/v3/command") != 1 {
		t.Fatalf("command posted %d times, want 1", f.count("POST /api/v3/command"))
	}
}

// A refused episode list is an error, not "no next episode".
func TestNextEpisodeReportsARefusedList(t *testing.T) {
	_, srv := newRefusingArr(t, http.StatusNotFound, nil)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")
	_, found, err := a.NextEpisode(context.Background(), 3, 1, 1)
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("NextEpisode = found %v, err %v; want an error naming 404", found, err)
	}
	if found {
		t.Fatal("NextEpisode reported found on a refused list")
	}
}

// A refused episode-file list is an error, not an episode that has a file
// with no path.
func TestNextEpisodeReportsARefusedFileList(t *testing.T) {
	episodes := map[string]string{
		"GET /api/v3/episode": `[{"id":7,"seasonNumber":1,"episodeNumber":2,"episodeFileId":5}]`,
	}
	for _, status := range []int{http.StatusNotFound, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			_, srv := newRefusingArr(t, status, episodes)
			a := New("sonarr", srv.URL, "k", false, nil, "", "manual")
			next, found, err := a.NextEpisode(context.Background(), 3, 1, 1)
			if err == nil {
				t.Fatalf("NextEpisode = %+v, found %v, no error; want the file list's failure", next, found)
			}
			if found || next.HasFile || next.Path != "" {
				t.Fatalf("NextEpisode = %+v, found %v; want nothing reported on a failure", next, found)
			}
		})
	}
}

// An answered episode-file list fills in the file's path and size.
func TestNextEpisodeFillsInTheFile(t *testing.T) {
	_, srv := newRefusingArr(t, http.StatusNotFound, map[string]string{
		"GET /api/v3/episode":     `[{"id":7,"seasonNumber":1,"episodeNumber":2,"episodeFileId":5}]`,
		"GET /api/v3/episodefile": `[{"id":4,"path":"/lib/e01.mkv","size":1},{"id":5,"path":"/lib/e02.mkv","size":42}]`,
	})
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")
	next, found, err := a.NextEpisode(context.Background(), 3, 1, 1)
	if err != nil || !found {
		t.Fatalf("NextEpisode = found %v, err %v; want the episode", found, err)
	}
	if !next.HasFile || next.FileId != 5 || next.Path != "/lib/e02.mkv" || next.Size != 42 {
		t.Fatalf("NextEpisode = %+v; want file 5's path and size", next)
	}
}

// A refused bulk delete falls back to one DELETE per file id.
func TestDeleteFilesFallsBackPerIDOnARefusedBulkDelete(t *testing.T) {
	for _, tc := range []struct{ kind, bulk, single string }{
		{"sonarr", "DELETE /api/v3/episodefile/bulk", "DELETE /api/v3/episodefile/"},
		{"radarr", "DELETE /api/v3/moviefile/bulk", "DELETE /api/v3/moviefile/"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			f, srv := newRefusingArr(t, http.StatusConflict, map[string]string{
				strings.TrimSuffix(tc.single, "/") + "/11": `{}`,
				strings.TrimSuffix(tc.single, "/") + "/12": `{}`,
			})
			a := New(tc.kind, srv.URL, "k", false, nil, "", "manual")
			files := []ContentFile{{FileId: 11}, {FileId: 12}, {FileId: 11}}
			if err := a.DeleteFiles(context.Background(), files); err != nil {
				t.Fatalf("DeleteFiles: %v", err)
			}
			if f.count(tc.bulk) != 1 {
				t.Fatalf("bulk delete sent %d times, want 1", f.count(tc.bulk))
			}
			if got := f.countPrefix(tc.single) - f.count(tc.bulk); got != 2 {
				t.Fatalf("per-id deletes = %d, want 2 (ids 11 and 12)", got)
			}
		})
	}
}

// A refused queue removal is an error naming the status, not a success.
func TestRemoveQueueItemsReportsARefusal(t *testing.T) {
	_, srv := newRefusingArr(t, http.StatusBadRequest, nil)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")
	err := a.removeQueueItems(map[int]bool{5: true}, true, true)
	if err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("removeQueueItems = %v; want an error naming 400", err)
	}
}
