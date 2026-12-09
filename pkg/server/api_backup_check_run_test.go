package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/backup/backuptest"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// checkRunFixture is a real backup service with one database snapshot in a
// folder repository, served by the web routes.
type checkRunFixture struct {
	svc       *backup.BackupService
	handler   http.Handler
	store     *storage.Storage
	repoDir   string
	dataDir   string
	streaming atomic.Bool

	mu     sync.Mutex
	events []config.NotificationEvent
}

func newCheckRunFixture(t *testing.T, configured bool) *checkRunFixture {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	st, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	for _, e := range []*storage.Entry{
		{InfoHash: "aaa", Name: "One", Category: "movies", Status: debridTypes.TorrentStatus("downloaded")},
		{InfoHash: "bbb", Name: "Two", Category: "tv", Status: debridTypes.TorrentStatus("downloaded")},
	} {
		if err := st.AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
	}
	f := &checkRunFixture{store: st, repoDir: filepath.Join(t.TempDir(), "repo"), dataDir: t.TempDir()}
	dir := f.repoDir
	if !configured {
		dir = ""
	}
	f.svc = backup.NewService(backup.Deps{
		DataDir: f.dataDir,
		Config: func() config.Backup {
			return config.Backup{
				Dir:                 dir,
				PauseWhileStreaming: true,
				Jobs:                []config.BackupJob{{Name: "quick", Enabled: true, Components: []string{"db"}, Retention: config.BackupRetention{Last: 5}}},
				Check:               config.BackupCheck{Enabled: true, Schedule: config.DefaultBackupCheckSchedule, RestoreTest: true},
				Notify:              config.BackupNotify{OnFailure: true},
			}
		},
		DBExport:  backup.NewDBExporter(st),
		Streaming: f.streaming.Load,
		Notify: func(ev config.NotificationEvent, _, _ string, _ error) {
			f.mu.Lock()
			f.events = append(f.events, ev)
			f.mu.Unlock()
		},
	})
	f.handler = newRouteServerFor(t, f.svc)
	// Registered after the temp folders, so it runs before they are removed:
	// a check held by the streaming pause must not outlive the test.
	t.Cleanup(func() {
		f.streaming.Store(false)
		f.waitStatus(t, "the check to end", func(s backup.StatusResponse) bool { return s.Check == nil || !s.Check.Running })
	})
	if configured {
		if _, err := f.svc.RunJob(context.Background(), "quick"); err != nil {
			t.Fatal(err)
		}
		f.waitStatus(t, "the backup", func(s backup.StatusResponse) bool { return s.Snapshots == 1 && !s.Jobs[0].Running })
	}
	return f
}

func (f *checkRunFixture) post(t *testing.T) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/backups/check/run", nil))
	return rec
}

func (f *checkRunFixture) waitStatus(t *testing.T, what string, ok func(backup.StatusResponse) bool) backup.StatusResponse {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := f.svc.Status(context.Background())
		if err == nil && ok(st) {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s: %+v (err %v)", what, st, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (f *checkRunFixture) notices() []config.NotificationEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]config.NotificationEvent(nil), f.events...)
}

// treeOf lists every file under dir with its size and content hash, and
// every folder, keyed by slash path relative to dir.
func treeOf(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) && p == dir {
				return filepath.SkipDir
			}
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			out[rel+"/"] = "dir"
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		out[rel] = hex.EncodeToString(sum[:])
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// treeChanges names the paths added, removed or changed between two trees.
func treeChanges(before, after map[string]string) []string {
	var out []string
	for k, v := range before {
		if w, ok := after[k]; !ok {
			out = append(out, "removed "+k)
		} else if w != v {
			out = append(out, "changed "+k)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			out = append(out, "added "+k)
		}
	}
	sort.Strings(out)
	return out
}

func entryNames(t *testing.T, st *storage.Storage) []string {
	t.Helper()
	all, err := st.List(nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range all {
		names = append(names, e.InfoHash+"="+e.Name+"/"+e.Category)
	}
	sort.Strings(names)
	return names
}

// POST /api/backups/check/run starts the check of the repository: it reads
// the snapshots' blobs back, test-restores the newest database and records
// the result. It changes nothing else: not the blobs, not the snapshots, not
// the live database, not the data folder.
func TestBackupCheckRunChecksTheRepositoryAndChangesNothingElse(t *testing.T) {
	f := newCheckRunFixture(t, true)
	repoBefore := treeOf(t, f.repoDir)
	dataBefore := treeOf(t, f.dataDir)
	entriesBefore := entryNames(t, f.store)
	snapsBefore, err := f.svc.ListSnapshots(context.Background())
	if err != nil || len(snapsBefore) != 1 {
		t.Fatalf("snapshots before the check: %v %v", snapsBefore, err)
	}

	rec := f.post(t)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"started": true`) {
		t.Fatalf("POST check/run = %d %s, want 202 started", rec.Code, rec.Body.String())
	}
	st := f.waitStatus(t, "the check", func(s backup.StatusResponse) bool {
		return s.Check != nil && s.Check.Last != nil && !s.Check.Running
	})
	last := st.Check.Last
	if !last.OK || last.Trigger != "manual:check" || last.Snapshots != 1 || last.BlobsChecked == 0 ||
		last.Missing != 0 || last.Corrupt != 0 || last.Error != "" {
		t.Fatalf("check result of a good repository: %+v", last)
	}
	if rt := last.RestoreTest; rt == nil || !rt.OK || rt.Snapshot != snapsBefore[0].ID || rt.Records < 2 {
		t.Fatalf("restore test of the newest database: %+v", rt)
	}
	if st.Check.Queued != "" {
		t.Fatalf("check queued after a manual run: %q", st.Check.Queued)
	}

	// The result is kept in the repository's index.
	b, err := os.ReadFile(filepath.Join(f.repoDir, "index", "check.json"))
	if err != nil {
		t.Fatal(err)
	}
	var kept backup.CheckResult
	if err := json.Unmarshal(b, &kept); err != nil || !kept.OK || kept.Trigger != "manual:check" {
		t.Fatalf("index/check.json = %s (%v)", b, err)
	}

	// Nothing else in the repository changed: the only addition is the
	// result file (and the restore test's tmp/ folder, left empty).
	var unexpected []string
	for _, c := range treeChanges(repoBefore, treeOf(t, f.repoDir)) {
		if c == "added index/check.json" || c == "added tmp/" {
			continue
		}
		unexpected = append(unexpected, c)
	}
	if len(unexpected) != 0 {
		t.Fatalf("the check changed the repository: %v", unexpected)
	}
	if left, _ := filepath.Glob(filepath.Join(f.repoDir, "tmp", "*")); len(left) != 0 {
		t.Fatalf("the restore test left %v behind", left)
	}
	if c := treeChanges(dataBefore, treeOf(t, f.dataDir)); len(c) != 0 {
		t.Fatalf("the check changed the data folder: %v", c)
	}
	if got := entryNames(t, f.store); strings.Join(got, ",") != strings.Join(entriesBefore, ",") {
		t.Fatalf("live database entries %v, want %v", got, entriesBefore)
	}
	snapsAfter, err := f.svc.ListSnapshots(context.Background())
	if err != nil || len(snapsAfter) != 1 || snapsAfter[0].ID != snapsBefore[0].ID {
		t.Fatalf("snapshots after the check: %v %v", snapsAfter, err)
	}
	if n := f.notices(); len(n) != 0 {
		t.Fatalf("a passing check sent notices: %v", n)
	}
}

// A second start while the first check runs is refused with 409 and is not
// queued: the first check carries on alone and finishes.
func TestBackupCheckRunRefusedWhileACheckRuns(t *testing.T) {
	f := newCheckRunFixture(t, true)
	f.streaming.Store(true) // holds the check in its pause before the first blob

	if rec := f.post(t); rec.Code != http.StatusAccepted {
		t.Fatalf("first POST check/run = %d %s, want 202", rec.Code, rec.Body.String())
	}
	// The run is on record in the data folder once the check has started.
	queuePath := filepath.Join(f.dataDir, backup.RunQueueFile)
	readQueue := func() (doc struct {
		Running *struct{ Kind, Trigger string } `json:"running"`
		Queue   []json.RawMessage                `json:"queue"`
	}) {
		b, err := os.ReadFile(queuePath)
		if err != nil {
			return doc
		}
		_ = json.Unmarshal(b, &doc)
		return doc
	}
	deadline := time.Now().Add(10 * time.Second)
	for readQueue().Running == nil {
		if time.Now().After(deadline) {
			t.Fatal("the first check never recorded itself as running")
		}
		time.Sleep(10 * time.Millisecond)
	}

	rec := f.post(t)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), backup.ErrBusy.Error()) {
		t.Fatalf("second POST check/run = %d %s, want 409 busy", rec.Code, rec.Body.String())
	}
	doc := readQueue()
	if doc.Running == nil || doc.Running.Kind != "check" || doc.Running.Trigger != "manual:check" || len(doc.Queue) != 0 {
		t.Fatalf("queue file after the refusal: running %+v, queue %d", doc.Running, len(doc.Queue))
	}
	st, err := f.svc.Status(context.Background())
	if err != nil || st.Check == nil || !st.Check.Running || st.Check.Queued != "" || st.Check.Last != nil {
		t.Fatalf("status after the refusal: %+v %v", st.Check, err)
	}

	f.streaming.Store(false)
	st = f.waitStatus(t, "the first check", func(s backup.StatusResponse) bool {
		return s.Check != nil && s.Check.Last != nil && !s.Check.Running
	})
	if !st.Check.Last.OK || st.Check.Last.Trigger != "manual:check" || st.Check.Queued != "" {
		t.Fatalf("first check after the refusal: %+v, queued %q", st.Check.Last, st.Check.Queued)
	}
	if _, err := os.Stat(queuePath); !os.IsNotExist(err) {
		t.Fatalf("run queue file left after the check: %v", err)
	}
}

// With no repository folder set the check is refused with 409 and writes
// nothing.
func TestBackupCheckRunRefusedWithoutARepository(t *testing.T) {
	f := newCheckRunFixture(t, false)
	dataBefore := treeOf(t, f.dataDir)

	rec := f.post(t)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), backup.ErrNotConfigured.Error()) {
		t.Fatalf("POST check/run without a repository = %d %s, want 409 not configured", rec.Code, rec.Body.String())
	}
	// Give a wrongly started check time to write.
	time.Sleep(100 * time.Millisecond)
	if c := treeChanges(dataBefore, treeOf(t, f.dataDir)); len(c) != 0 {
		t.Fatalf("a refused check changed the data folder: %v", c)
	}
	if _, err := os.Stat(f.repoDir); !os.IsNotExist(err) {
		t.Fatalf("a refused check created the repository folder: %v", err)
	}
	if n := f.notices(); len(n) != 0 {
		t.Fatalf("a refused check sent notices: %v", n)
	}
}

// A service with no check (the placeholder before the real one is installed)
// answers 501.
func TestBackupCheckRunNotImplementedWithoutACheckRunner(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	rec := httptest.NewRecorder()
	newRouteServerFor(t, backuptest.NewService()).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/backups/check/run", nil))
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("POST check/run on a service without a check = %d %s, want 501", rec.Code, rec.Body.String())
	}
}
