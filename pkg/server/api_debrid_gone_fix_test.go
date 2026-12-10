package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// debridGoneFixture is a manager with no debrid configured, so every torrent
// entry is unservable, and one Radarr whose library is empty, so no Arr
// points at any of them: each is an orphan a delete=1 batch may delete.
type debridGoneFixture struct {
	mgr          *manager.Manager
	server       *Server
	radarrMu     sync.Mutex
	radarrWrites []string
	radarrGets   int
}

func newDebridGoneFixture(t *testing.T) *debridGoneFixture {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	f := &debridGoneFixture{}
	radarr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.radarrMu.Lock()
		defer f.radarrMu.Unlock()
		if r.Method != http.MethodGet {
			f.radarrWrites = append(f.radarrWrites, r.Method+" "+r.URL.String())
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		f.radarrGets++
		if r.URL.Path != "/api/v3/movie" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))
	t.Cleanup(radarr.Close)

	f.mgr = newTestManager(t)
	f.mgr.Arr().AddOrUpdate(arr.New("radarr", radarr.URL, "key", false, nil, "", ""))
	f.server = &Server{logger: zerolog.Nop(), manager: f.mgr}

	for _, e := range []*storage.Entry{
		// Neither hash nor insertion order is name order: batches go by name.
		goneTorrent("ha", "Orphan.C"), goneTorrent("hz", "Orphan.A"), goneTorrent("hm", "Orphan.B"),
		{Protocol: config.ProtocolNZB, InfoHash: "nzb1", Name: "Usenet.Film", Files: map[string]*storage.File{
			"Usenet.Film.mkv": {Name: "Usenet.Film.mkv", Size: 1000, InfoHash: "nzb1"},
		}},
	} {
		if err := f.mgr.Storage().AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// goneTorrent is a torrent entry placed only on TorBox, which is not
// configured.
func goneTorrent(hash, name string) *storage.Entry {
	return &storage.Entry{
		Protocol:       config.ProtocolTorrent,
		InfoHash:       hash,
		Name:           name,
		ActiveProvider: "torbox",
		Providers:      map[string]*storage.ProviderEntry{"torbox": {Provider: "torbox", ID: "tb-" + hash}},
		Files:          map[string]*storage.File{name + ".mkv": {Name: name + ".mkv", Size: 1000, InfoHash: hash}},
	}
}

func (f *debridGoneFixture) fix(t *testing.T, query string) (int, manager.DebridGoneResult, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	f.server.handleFixDebridGone(rec, httptest.NewRequest(http.MethodPost, "/api/repair/debrid-gone/fix"+query, nil))
	var res manager.DebridGoneResult
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatalf("decode %s: %v", rec.Body.String(), err)
		}
	}
	return rec.Code, res, rec.Body.String()
}

// stored lists the entry hashes still in the store.
func (f *debridGoneFixture) stored(t *testing.T) []string {
	t.Helper()
	var out []string
	if err := f.mgr.Storage().ForEachBatch(100, func(batch []*storage.Entry) error {
		for _, e := range batch {
			out = append(out, e.InfoHash)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

func orphanNames(res manager.DebridGoneResult) []string {
	var out []string
	for _, o := range res.Orphans {
		out = append(out, o.Name)
	}
	return out
}

// Fix debrid-gone deletes orphans only with delete=1 (or true), at most
// delete_limit per press and in name order, so repeated presses work through
// them. The Usenet entry, Radarr and the store's run history are left alone.
func TestFixDebridGoneDeletesOrphansInBatches(t *testing.T) {
	f := newDebridGoneFixture(t)

	// Without delete there is nothing it may do: refused, nothing deleted.
	code, _, body := f.fix(t, "")
	if code != http.StatusBadRequest || !strings.Contains(body, "no unservable debrid entries") {
		t.Fatalf("without delete: %d %s, want 400 nothing to do", code, body)
	}
	if got := f.stored(t); !slices.Equal(got, []string{"ha", "hm", "hz", "nzb1"}) {
		t.Fatalf("entries after a press without delete: %v", got)
	}

	code, res, body := f.fix(t, "?delete=1&delete_limit=2")
	if code != http.StatusOK {
		t.Fatalf("delete_limit=2: %d %s", code, body)
	}
	if res.Deleted != 2 || res.DeleteFailed != 0 || res.Marked != 0 || res.Run != nil || res.Orphaned != 3 ||
		!slices.Equal(orphanNames(res), []string{"Orphan.A", "Orphan.B"}) {
		t.Fatalf("first batch %+v, want Orphan.A and Orphan.B deleted of 3 orphans, no run", res)
	}
	if got := f.stored(t); !slices.Equal(got, []string{"ha", "nzb1"}) {
		t.Fatalf("entries after the first batch: %v, want ha (Orphan.C) and nzb1", got)
	}

	code, res, body = f.fix(t, "?delete=true")
	if code != http.StatusOK || res.Deleted != 1 || res.Orphaned != 1 || !slices.Equal(orphanNames(res), []string{"Orphan.C"}) {
		t.Fatalf("second batch: %d %+v %s, want Orphan.C deleted", code, res, body)
	}
	if got := f.stored(t); !slices.Equal(got, []string{"nzb1"}) {
		t.Fatalf("entries after the second batch: %v, want only the Usenet entry", got)
	}

	code, _, body = f.fix(t, "?delete=1")
	if code != http.StatusBadRequest {
		t.Fatalf("nothing left: %d %s, want 400", code, body)
	}

	f.radarrMu.Lock()
	writes, gets := slices.Clone(f.radarrWrites), f.radarrGets
	f.radarrMu.Unlock()
	if len(writes) != 0 || gets == 0 {
		t.Fatalf("radarr writes %v (gets %d), want none and its library read", writes, gets)
	}
	if runs, err := f.mgr.Storage().ListRepairRuns(); err != nil || len(runs) != 0 {
		t.Fatalf("repair runs %d (%v), want none: nothing was re-grabbed", len(runs), err)
	}
	if h, _ := f.mgr.Storage().GetEntryHealth("Usenet.Film"); h != nil && (h.Status == storage.HealthBroken || len(h.BrokenFiles) != 0) {
		t.Fatalf("Usenet entry marked broken: %+v", h)
	}
}

// A Radarr that cannot be listed refuses the batch before anything is
// deleted: an unknown library must not read as "nothing uses this".
func TestFixDebridGoneRefusedWhenTheArrCannotBeListed(t *testing.T) {
	f := newDebridGoneFixture(t)
	f.mgr.Arr().AddOrUpdate(arr.New("radarr", "http://127.0.0.1:1", "key", false, nil, "", ""))

	code, _, body := f.fix(t, "?delete=1")
	if code != http.StatusBadRequest || !strings.Contains(body, "could not list the Arrs' libraries") {
		t.Fatalf("Arr down: %d %s, want 400 naming the Arr libraries", code, body)
	}
	if got := f.stored(t); !slices.Equal(got, []string{"ha", "hm", "hz", "nzb1"}) {
		t.Fatalf("entries after a refused batch: %v", got)
	}
}
