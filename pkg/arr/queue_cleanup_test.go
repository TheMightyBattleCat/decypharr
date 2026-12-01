package arr

// The Arr queue clean-up (CleanupQueue) acts only on decypharr's own
// downloads, and never on a queue listing that failed part-way. Each rule
// under each action does exactly that action to the items it matches.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// queueCleanupRun makes download IDs unique per run: the manual-import gate is a
// package global keyed by download ID with a 30 min cooldown, and replacing
// it would race an import goroutine still running from an earlier run.
var queueCleanupRun atomic.Int64

func queueCleanupDL(prefix string, id int) string {
	return fmt.Sprintf("%s%d-%d", prefix, id, queueCleanupRun.Load())
}

type queueCleanupItem struct {
	ID       int
	DL       string
	Status   string // "failed" or "completed"
	Tracked  string // "warning", "ok", ...
	Title    string
	Msg      string
	Client   string
	Protocol string
}

type queueCleanupArr struct {
	srv      *httptest.Server
	mu       sync.Mutex
	items    []queueCleanupItem
	pageSize int
	failPage int // this page answers 500
	calls    []string
}

func newQueueCleanupArr(t *testing.T, items []queueCleanupItem) *queueCleanupArr {
	q := &queueCleanupArr{items: items, pageSize: 1000}
	q.srv = httptest.NewServer(http.HandlerFunc(q.serve))
	t.Cleanup(q.srv.Close)
	return q
}

func (q *queueCleanupArr) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	q.mu.Lock()
	q.calls = append(q.calls, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery+" "+string(body))
	items := append([]queueCleanupItem(nil), q.items...)
	ps, fail := q.pageSize, q.failPage
	q.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.URL.Path == "/api/v3/queue" && r.Method == http.MethodGet:
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if page < 1 {
			page = 1
		}
		if page == fail {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		var recs []map[string]any
		for i := (page - 1) * ps; i < len(items) && i < page*ps; i++ {
			it := items[i]
			recs = append(recs, map[string]any{
				"id": it.ID, "downloadId": it.DL, "title": "Show.S01E0" + strconv.Itoa(it.ID%9),
				"status": it.Status, "trackedDownloadStatus": it.Tracked, "trackedDownloadState": "importPending",
				"statusMessages": []map[string]any{{"title": it.Title, "messages": []string{it.Msg}}},
				"protocol":       it.Protocol, "downloadClient": it.Client, "seriesId": 1, "episodeId": it.ID,
			})
		}
		if recs == nil {
			recs = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"page": page, "pageSize": ps, "totalRecords": len(items), "records": recs})
	case r.URL.Path == "/api/v3/queue/bulk" && r.Method == http.MethodDelete:
		_, _ = w.Write([]byte(`{}`))
	case r.URL.Path == "/api/v3/manualimport" && r.Method == http.MethodGet:
		_, _ = w.Write([]byte(`[]`))
	case r.URL.Path == "/api/v3/command":
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":1}`))
	default:
		http.NotFound(w, r)
	}
}

// acted returns what was done per queue id / download id: "bl" (blacklist,
// no re-search), "blr" (blacklist + re-search), "imp" (a manual import
// scan); each removal call's flags are checked too.
func (q *queueCleanupArr) acted(t *testing.T) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	q.mu.Lock()
	calls := append([]string(nil), q.calls...)
	q.mu.Unlock()
	for _, c := range calls {
		switch {
		case strings.HasPrefix(c, "DELETE /api/v3/queue/bulk?"):
			qs := strings.SplitN(strings.TrimPrefix(c, "DELETE /api/v3/queue/bulk?"), " ", 2)
			v, _ := urlParse(qs[0])
			kind := "blr"
			if v["skipRedownload"] == "true" {
				kind = "bl"
			}
			if v["removeFromClient"] != "true" || v["blocklist"] != "true" {
				t.Errorf("removal flags: %s", qs[0])
			}
			var p struct{ Ids []int }
			_ = json.Unmarshal([]byte(qs[1]), &p)
			for _, id := range p.Ids {
				out[fmt.Sprint(id)] = append(out[fmt.Sprint(id)], kind)
			}
		case strings.HasPrefix(c, "GET /api/v3/manualimport?"):
			v, _ := urlParse(strings.SplitN(strings.TrimPrefix(c, "GET /api/v3/manualimport?"), " ", 2)[0])
			out[v["downloadId"]] = append(out[v["downloadId"]], "imp")
		}
	}
	return out
}

// ownedByPrefix answers for decypharr's own downloads: IDs that start with
// one of the prefixes the test gives them.
func ownedByPrefix(prefixes ...string) func(string) bool {
	return func(id string) bool {
		for _, p := range prefixes {
			if strings.HasPrefix(id, p) {
				return true
			}
		}
		return false
	}
}

func urlParse(raw string) (map[string]string, error) {
	out := map[string]string{}
	for _, kv := range strings.Split(raw, "&") {
		k, v, _ := strings.Cut(kv, "=")
		out[k] = v
	}
	return out, nil
}

func queueCleanupConfig(t *testing.T, rules []config.QueueCleanupRule) {
	t.Helper()
	dir := t.TempDir()
	raw, _ := json.Marshal(map[string]any{"queue_cleanup": map[string]any{"rules": rules}})
	if err := os.WriteFile(filepath.Join(dir, "config.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	prev := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(dir)
	t.Cleanup(func() { config.Reset(); config.SetConfigPath(prev) })
	_ = config.Get()
}

// The shapes each catalog rule matches (Sonarr's queue texts) and a custom one.
var queueCleanupShapes = []struct{ rule, status, tracked, title, msg string }{
	{"failed_download", "failed", "warning", "Download failed", "The download failed"},
	{"title_mismatch", "completed", "warning", "Show.S01E01", "Title mismatch; automatic import is not possible. Check the download troubleshooting entry on the wiki for common causes."},
	{"matched_by_id", "completed", "warning", "Show.S01E02", "Found matching series via grab history, but release was matched to series by ID. Automatic import is not possible."},
	{"unable_to_parse", "completed", "warning", "Show.S01E03", "Unable to parse download, automatic import is not possible."},
	{"no_eligible_files", "completed", "warning", "Show.S01E04", "No files found are eligible for import in /downloads/x"},
	{"episodes_missing", "completed", "warning", "Show.S01", "One or more episodes expected in this release were not imported or missing from the release"},
	{"file_empty", "completed", "warning", "Show.S01E05.mkv", "Downloaded file is empty"},
	{"invalid_local_path", "completed", "warning", "Show.S01E06", "Import failed, path does not exist or is not accessible by Sonarr: /x. /x is not a valid local path. You may need a Remote Path Mapping."},
	{"not_grabbed", "completed", "warning", "Show.S01E07", "Download wasn't grabbed by Sonarr and not in a category, Skipping."},
	{"", "completed", "warning", "Show.S01E08", "zz9 custom problem text"},
}

func TestQueueCleanupRulesByAction(t *testing.T) {
	want := map[string]string{"": "", "import": "imp", "blacklist": "bl", "blacklist_research": "blr"}
	for _, action := range []string{"", "import", "blacklist", "blacklist_research"} {
		t.Run("action="+action, func(t *testing.T) {
			queueCleanupRun.Add(1)
			var rules []config.QueueCleanupRule
			var items []queueCleanupItem
			for i, s := range queueCleanupShapes {
				if s.rule == "" {
					rules = append(rules, config.QueueCleanupRule{Match: "zz9 custom problem", Action: action})
				} else {
					rules = append(rules, config.QueueCleanupRule{ID: s.rule, Action: action})
				}
				items = append(items, queueCleanupItem{ID: 100 + i, DL: queueCleanupDL("DL", 100+i), Status: s.status, Tracked: s.tracked, Title: s.title, Msg: s.msg, Client: "decypharr", Protocol: "usenet"})
			}
			items = append(items, queueCleanupItem{ID: 900, DL: queueCleanupDL("DL", 900), Status: "downloading", Tracked: "ok", Title: "fine", Msg: "", Client: "decypharr", Protocol: "usenet"})
			queueCleanupConfig(t, rules)
			q := newQueueCleanupArr(t, items)
			a := New("sonarr", q.srv.URL, "k", false, nil, "", "manual")
			if err := a.CleanupQueue(ownedByPrefix("DL")); err != nil {
				t.Fatal(err)
			}
			time.Sleep(300 * time.Millisecond) // the import runs in a goroutine
			got := q.acted(t)
			for i, s := range queueCleanupShapes {
				key := fmt.Sprint(100 + i)
				if want[action] == "imp" {
					key = queueCleanupDL("DL", 100+i)
				}
				g := strings.Join(got[key], ",")
				if g != want[action] {
					t.Errorf("rule %q action %q: got %q, want %q", s.rule, action, g, want[action])
				}
			}
			if len(got["900"]) != 0 || len(got[queueCleanupDL("DL", 900)]) != 0 {
				t.Errorf("a healthy item was acted on: %v %v", got["900"], got[queueCleanupDL("DL", 900)])
			}
		})
	}
}

// Items of another download client (a real qBittorrent, a real SABnzbd)
// with the same warnings, default rules, next to one of decypharr's own:
// only decypharr's item is acted on.
func TestQueueCleanupOtherClient(t *testing.T) {
	queueCleanupRun.Add(1)
	queueCleanupConfig(t, nil) // the default catalog
	var items []queueCleanupItem
	for i, s := range queueCleanupShapes[:7] {
		client, proto := "qBittorrent", "torrent"
		if i%2 == 1 {
			client, proto = "SABnzbd", "usenet"
		}
		items = append(items, queueCleanupItem{ID: 200 + i, DL: queueCleanupDL("OTHER", 200+i), Status: s.status, Tracked: s.tracked, Title: s.title, Msg: s.msg, Client: client, Protocol: proto})
	}
	own := queueCleanupShapes[0] // failed_download: blacklist_research by default
	items = append(items, queueCleanupItem{ID: 299, DL: queueCleanupDL("OWN", 299), Status: own.status, Tracked: own.tracked, Title: own.title, Msg: own.msg, Client: "decypharr", Protocol: "usenet"})
	q := newQueueCleanupArr(t, items)
	a := New("sonarr", q.srv.URL, "k", false, nil, "", "manual")
	if err := a.CleanupQueue(ownedByPrefix("OWN")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	got := q.acted(t)
	var hit []string
	for k, v := range got {
		if k != "299" {
			hit = append(hit, k+":"+strings.Join(v, ","))
		}
	}
	sort.Strings(hit)
	if len(hit) != 0 {
		t.Errorf("items of other download clients acted on (removeFromClient=true): %v", hit)
	}
	if g := strings.Join(got["299"], ","); g != "blr" {
		t.Errorf("decypharr's own failed download: got %q, want blr", g)
	}
}

// The queue has two pages; the second answers 500.
func TestQueueCleanupPageFails(t *testing.T) {
	queueCleanupRun.Add(1)
	queueCleanupConfig(t, nil)
	var items []queueCleanupItem
	for i := 0; i < 10; i++ {
		s := queueCleanupShapes[3] // unable_to_parse: blacklist_research by default
		items = append(items, queueCleanupItem{ID: 300 + i, DL: queueCleanupDL("P", 300+i), Status: s.status, Tracked: s.tracked, Title: s.title, Msg: s.msg, Client: "decypharr", Protocol: "usenet"})
	}
	q := newQueueCleanupArr(t, items)
	q.pageSize, q.failPage = 5, 2
	a := New("sonarr", q.srv.URL, "k", false, nil, "", "manual")
	if err := a.CleanupQueue(ownedByPrefix("P")); err == nil {
		t.Error("a queue listing that failed part-way returned no error")
	}
	got := q.acted(t)
	if len(got) != 0 {
		t.Errorf("a queue listing that failed part-way was acted on: %d items removed (%v)", len(got), got)
	}
}

// Three ticks over one stuck title-mismatch download send one
// manual import scan.
func TestQueueCleanupImportOncePerCooldown(t *testing.T) {
	queueCleanupRun.Add(1)
	queueCleanupConfig(t, nil)
	s := queueCleanupShapes[1]
	q := newQueueCleanupArr(t, []queueCleanupItem{{ID: 400, DL: queueCleanupDL("STUCK", 400), Status: s.status, Tracked: s.tracked, Title: s.title, Msg: s.msg, Client: "decypharr", Protocol: "usenet"}})
	a := New("sonarr", q.srv.URL, "k", false, nil, "", "manual")
	for i := 0; i < 3; i++ {
		_ = a.CleanupQueue(ownedByPrefix("STUCK"))
		time.Sleep(200 * time.Millisecond)
	}
	if n := len(q.acted(t)[queueCleanupDL("STUCK", 400)]); n != 1 {
		t.Errorf("manual import scans for one stuck download over 3 ticks: %d, want 1", n)
	}
}
