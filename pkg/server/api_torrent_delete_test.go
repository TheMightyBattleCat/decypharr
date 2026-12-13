package server

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/backup/backuptest"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// queueDeleteFixture is a manager with three queue rows, each with its
// download folder on disk and a stored entry of the same hash.
type queueDeleteFixture struct {
	mgr    *manager.Manager
	backup *backuptest.Service
	server *Server
	root   string
}

var queueDeleteRows = []struct{ hash, category, name string }{
	{"aaaa000000000000000000000000000000000001", "sonarr", "Show.A.S01E01"},
	{"bbbb000000000000000000000000000000000002", "sonarr", "Show.B.S01E01"},
	{"cccc000000000000000000000000000000000003", "radarr", "Movie.C.2020"},
}

func newQueueDeleteFixture(t *testing.T, refused bool) *queueDeleteFixture {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	root := t.TempDir()
	config.Get().DownloadFolder = root
	mgr := newTestManager(t)
	fake := backuptest.NewService()
	if refused {
		fake.PreActionFn = func(context.Context, string) (string, error) {
			return "", fmt.Errorf("%w: disk full", backup.ErrPreActionRefused)
		}
	}
	mgr.SetBackup(fake)
	for _, row := range queueDeleteRows {
		save := filepath.Join(root, row.category)
		dir := filepath.Join(save, row.name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, row.name+".mkv"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Queue().Add(&storage.Entry{
			InfoHash: row.hash, Name: row.name, Category: row.category, SavePath: save,
			Protocol: config.ProtocolTorrent, AddedOn: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Storage().AddOrUpdate(&storage.Entry{
			InfoHash: row.hash, Name: row.name, Category: row.category, Protocol: config.ProtocolTorrent,
			CreatedAt: time.Now(), Files: map[string]*storage.File{},
			Providers: map[string]*storage.ProviderEntry{},
		}); err != nil {
			t.Fatal(err)
		}
	}
	return &queueDeleteFixture{mgr: mgr, backup: fake, server: &Server{logger: zerolog.Nop(), manager: mgr}, root: root}
}

// state reports, for each fixture row in order, whether its queue row, its
// download folder and its stored entry are still there, as "q f e" with a
// dash for each that is gone.
func (f *queueDeleteFixture) state(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, row := range queueDeleteRows {
		s := []byte("q f e")
		if _, err := f.mgr.Queue().GetTorrent(row.hash); err != nil {
			s[0] = '-'
		}
		if _, err := os.Stat(filepath.Join(f.root, row.category, row.name)); err != nil {
			s[2] = '-'
		}
		if ok, err := f.mgr.EntryExists(row.hash); err != nil || !ok {
			s[4] = '-'
		}
		out = append(out, string(s))
	}
	return out
}

// Deleting one queue row from the Arr (DELETE /api/torrents/{category}/{hash})
// removes that row and its download folder, and its stored entry only with
// removeFromDebrid; the other rows, folders and entries stay. A refused
// safety snapshot answers 409 and removes nothing; no hash is a 400.
func TestDeleteQueueRow(t *testing.T) {
	a := queueDeleteRows[0].hash
	for name, tc := range map[string]struct {
		hash, query string
		refused     bool
		code        int
		actions     []string
		want        []string
	}{
		"row only":              {hash: a, code: http.StatusOK, actions: []string{backup.ActionDeleteEntry}, want: []string{"- - e", "q f e", "q f e"}},
		"upper-case hash":       {hash: strings.ToUpper(a), code: http.StatusOK, actions: []string{backup.ActionDeleteEntry}, want: []string{"- - e", "q f e", "q f e"}},
		"with removeFromDebrid": {hash: a, query: "?removeFromDebrid=true", code: http.StatusOK, actions: []string{backup.ActionDeleteEntry}, want: []string{"- - -", "q f e", "q f e"}},
		"refused":               {hash: a, query: "?removeFromDebrid=true", refused: true, code: http.StatusConflict, actions: []string{backup.ActionDeleteEntry}, want: []string{"q f e", "q f e", "q f e"}},
		"no hash":               {hash: "", query: "?removeFromDebrid=true", code: http.StatusBadRequest, want: []string{"q f e", "q f e", "q f e"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newQueueDeleteFixture(t, tc.refused)
			rctx := chi.NewRouteContext()
			rctx.URLParams.Add("category", "sonarr")
			rctx.URLParams.Add("hash", tc.hash)
			req := httptest.NewRequest(http.MethodDelete, "/api/torrents/sonarr/"+tc.hash+tc.query, nil)
			req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
			rec := httptest.NewRecorder()
			f.server.handleDeleteTorrent(rec, req)

			if rec.Code != tc.code {
				t.Errorf("status %d (%s), want %d", rec.Code, rec.Body, tc.code)
			}
			if tc.refused && !strings.Contains(rec.Body.String(), "safety snapshot") {
				t.Errorf("refused body %q does not name the safety snapshot", rec.Body)
			}
			if got := f.backup.PreActions(); !slices.Equal(got, tc.actions) {
				t.Errorf("pre-actions = %v, want %v", got, tc.actions)
			}
			if got := f.state(t); !slices.Equal(got, tc.want) {
				t.Errorf("rows after the delete = %q, want %q", got, tc.want)
			}
		})
	}
}

// The bulk delete (DELETE /api/torrents?hashes=…) removes the listed rows
// in any category and their folders, and their stored entries only with
// removeFromDebrid; an unlisted row stays whole. A refused safety snapshot
// answers 409 and removes nothing; no hashes is a 400.
func TestDeleteQueueRows(t *testing.T) {
	a, c := queueDeleteRows[0].hash, queueDeleteRows[2].hash
	for name, tc := range map[string]struct {
		query   string
		refused bool
		code    int
		actions []string
		want    []string
	}{
		"rows only":             {query: "?hashes=" + a + "," + strings.ToUpper(c), code: http.StatusOK, actions: []string{backup.ActionDeleteEntries}, want: []string{"- - e", "q f e", "- - e"}},
		"with removeFromDebrid": {query: "?removeFromDebrid=true&hashes=" + a + "," + c, code: http.StatusOK, actions: []string{backup.ActionDeleteEntries}, want: []string{"- - -", "q f e", "- - -"}},
		"unknown hash":          {query: "?hashes=dddd000000000000000000000000000000000004", code: http.StatusOK, actions: []string{backup.ActionDeleteEntries}, want: []string{"q f e", "q f e", "q f e"}},
		"refused":               {query: "?removeFromDebrid=true&hashes=" + a + "," + c, refused: true, code: http.StatusConflict, actions: []string{backup.ActionDeleteEntries}, want: []string{"q f e", "q f e", "q f e"}},
		"no hashes":             {query: "?removeFromDebrid=true", code: http.StatusBadRequest, want: []string{"q f e", "q f e", "q f e"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newQueueDeleteFixture(t, tc.refused)
			rec := httptest.NewRecorder()
			f.server.handleDeleteTorrents(rec, httptest.NewRequest(http.MethodDelete, "/api/torrents"+tc.query, nil))

			if rec.Code != tc.code {
				t.Errorf("status %d (%s), want %d", rec.Code, rec.Body, tc.code)
			}
			if tc.refused && !strings.Contains(rec.Body.String(), "safety snapshot") {
				t.Errorf("refused body %q does not name the safety snapshot", rec.Body)
			}
			if got := f.backup.PreActions(); !slices.Equal(got, tc.actions) {
				t.Errorf("pre-actions = %v, want %v", got, tc.actions)
			}
			if got := f.state(t); !slices.Equal(got, tc.want) {
				t.Errorf("rows after the delete = %q, want %q", got, tc.want)
			}
		})
	}
}

// A pack delete whose own row is already gone removes the season rows and
// their folders, and so answers 200, not 404.
func TestDeletePackWhoseRowIsGone(t *testing.T) {
	f := newQueueDeleteFixture(t, false)
	const pack = "eeee000000000000000000000000000000000005"
	// A season split's hash is md5("<pack>-<season>") and its files carry the
	// pack's id.
	season := fmt.Sprintf("%x", md5.Sum([]byte(pack+"-1")))
	save := filepath.Join(f.root, "sonarr")
	dir := filepath.Join(save, "Show.C.S01")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := f.mgr.Queue().Add(&storage.Entry{
		InfoHash: season, Name: "Show.C.S01", Category: "sonarr", SavePath: save,
		Protocol: config.ProtocolNZB, AddedOn: time.Now(),
		Files: map[string]*storage.File{"e1.mkv": {Name: "e1.mkv", InfoHash: pack}},
	}); err != nil {
		t.Fatal(err)
	}

	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("category", "sonarr")
	rctx.URLParams.Add("hash", pack)
	req := httptest.NewRequest(http.MethodDelete, "/api/torrents/sonarr/"+pack, nil)
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
	rec := httptest.NewRecorder()
	f.server.handleDeleteTorrent(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status %d (%s), want 200", rec.Code, rec.Body)
	}
	if _, err := f.mgr.Queue().GetTorrent(season); err == nil {
		t.Error("the season row is still queued")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Errorf("the season folder is still there (%v)", err)
	}

	// Nothing left to remove: now it is a miss.
	rec = httptest.NewRecorder()
	f.server.handleDeleteTorrent(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Errorf("second delete: status %d (%s), want 404", rec.Code, rec.Body)
	}
}

// The bulk delete with removeFromDebrid answers the hashes deleted and the
// hashes that failed. A debrid removal that fails is logged at error with the
// entry name and listed as failed, though the queue row is gone and the other
// rows are deleted (200). Every row failing answers 500 with the same lists.
func TestDeleteQueueRowsReportsFailedDebridRemovals(t *testing.T) {
	a, b, c := queueDeleteRows[0].hash, queueDeleteRows[1].hash, queueDeleteRows[2].hash
	for name, tc := range map[string]struct {
		failing           map[string]bool
		code              int
		wantDel, wantFail []string
	}{
		"control, all ok": {failing: nil, code: http.StatusOK, wantDel: []string{a, b, c}, wantFail: []string{}},
		"one removal fails": {failing: map[string]bool{b: true}, code: http.StatusOK,
			wantDel: []string{a, c}, wantFail: []string{b}},
		"every removal fails": {failing: map[string]bool{a: true, b: true, c: true}, code: http.StatusInternalServerError,
			wantDel: []string{}, wantFail: []string{a, b, c}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newQueueDeleteFixture(t, false)
			var logs strings.Builder
			f.server.logger = zerolog.New(&logs)
			f.server.removeEntry = func(h string) error {
				if tc.failing[h] {
					return fmt.Errorf("debrid refused %s", h)
				}
				return f.mgr.DeleteEntry(h, true)
			}
			rec := httptest.NewRecorder()
			f.server.handleDeleteTorrents(rec, httptest.NewRequest(http.MethodDelete,
				"/api/torrents?removeFromDebrid=true&hashes="+a+","+b+","+c, nil))
			if rec.Code != tc.code {
				t.Fatalf("status %d (%s), want %d", rec.Code, rec.Body, tc.code)
			}
			var got DeleteTorrentsResult
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("body %q: %v", rec.Body, err)
			}
			slices.Sort(got.Deleted)
			slices.Sort(got.Failed)
			if !slices.Equal(got.Deleted, tc.wantDel) || !slices.Equal(got.Failed, tc.wantFail) {
				t.Errorf("deleted %v failed %v, want %v and %v", got.Deleted, got.Failed, tc.wantDel, tc.wantFail)
			}
			for h := range tc.failing {
				name := ""
				for _, r := range queueDeleteRows {
					if r.hash == h {
						name = r.name
					}
				}
				if !strings.Contains(logs.String(), `"level":"error"`) || !strings.Contains(logs.String(), name) {
					t.Errorf("no error log naming %s: %q", name, logs.String())
				}
			}
			if len(tc.failing) == 0 && logs.Len() != 0 {
				t.Errorf("control logged %q", logs.String())
			}
		})
	}
}
