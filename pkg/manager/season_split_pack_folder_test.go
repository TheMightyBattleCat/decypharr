package manager

import (
	"bytes"
	"context"
	"io/fs"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A multi-season pack is split into one entry per season. The Arr knows only
// the pack's ID and imports from the pack's folder, so every season's links
// go inside it (<category>/<pack>/<season>/), and the pack reports Completed
// when at least one season made it (T-8).

const (
	packID   = "pack-nzb-id"
	packName = "Multi.Show.S01-S02.1080p.WEB-DL.x264-GRP"
	packS01  = "Multi.Show.S01.1080p.WEB-DL.x264-GRP"
	packS02  = "Multi.Show.S02.1080p.WEB-DL.x264-GRP"
)

type packFixture struct {
	m      *Manager
	d      *Downloader
	parent *storage.Entry
	eps    map[string][]byte // episode name -> bytes served on the mount
	mount  string            // the pack's mount folder
	cat    string            // <download_folder>/sonarr
}

func newPackFixture(t *testing.T) packFixture {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	root := t.TempDir()
	cfg.DownloadFolder = filepath.Join(root, "downloads")
	cfg.Mount.MountPath = filepath.Join(root, "mnt")

	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	m := &Manager{
		storage: store, config: cfg, ctx: t.Context(), queue: newQueue(store, ""),
		arr: arr.NewStorage(), logger: zerolog.Nop(),
		Notifications: notifications.New(&cfg.Notifications, zerolog.Nop()),
		clients:       xsync.NewMap[string, debrid.Client](), processingEntries: xsync.NewMap[string, struct{}](),
	}
	d := NewDownloadManager(m)
	m.downloader = d

	f := packFixture{m: m, d: d, eps: map[string][]byte{}, cat: filepath.Join(cfg.DownloadFolder, "sonarr")}
	files := map[string]*storage.File{}
	for i, se := range []string{"S01E01", "S01E02", "S02E01", "S02E02"} {
		name := "Multi.Show." + se + ".1080p.WEB-DL.x264-GRP.mkv"
		f.eps[name] = bytes.Repeat([]byte{byte('a' + i)}, 4096+i)
		files[name] = &storage.File{Name: name, Size: int64(len(f.eps[name])), InfoHash: packID}
	}
	f.parent = &storage.Entry{
		InfoHash: packID, Name: packName, Protocol: config.ProtocolNZB, Category: "sonarr",
		State: storage.EntryStateDownloading, Action: config.DownloadActionSymlink, SavePath: f.cat,
		Files: files, Providers: map[string]*storage.ProviderEntry{},
	}
	if err := store.AddOrUpdate(f.parent); err != nil {
		t.Fatal(err)
	}
	if err := m.queue.Add(f.parent); err != nil {
		t.Fatal(err)
	}
	f.mount = m.GetTorrentMountPath(f.parent)
	if err := os.MkdirAll(f.mount, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, b := range f.eps {
		if err := os.WriteFile(filepath.Join(f.mount, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// links walks dir and returns each symlink below it (path relative to dir)
// with the bytes it reads.
func (f packFixture) links(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	_ = filepath.WalkDir(dir, func(p string, de fs.DirEntry, err error) error {
		if err != nil || de.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		rel, _ := filepath.Rel(dir, p)
		b, rerr := os.ReadFile(p)
		if rerr != nil {
			t.Errorf("link %s does not read: %v", rel, rerr)
		}
		out[rel] = b
		return nil
	})
	return out
}

func (f packFixture) row(t *testing.T, id string) *storage.Entry {
	t.Helper()
	e, err := f.m.queue.GetTorrent(id)
	if err != nil {
		t.Fatalf("queue row %s: %v", id, err)
	}
	return e
}

func TestDownload_SplitSeasonsLinkInsideThePackFolder(t *testing.T) {
	f := newPackFixture(t)
	if err := f.d.download(f.parent); err != nil {
		t.Fatalf("download: %v", err)
	}
	parent := f.row(t, packID)
	if parent.State != storage.EntryStatePausedUP {
		t.Fatalf("pack row %s %q, want Completed", parent.State, parent.LastError)
	}

	// The folder the Arr imports from holds all four episodes, each under
	// its season's folder, reading the posted bytes.
	got := f.links(t, parent.DownloadPath())
	if len(got) != len(f.eps) {
		names := make([]string, 0, len(got))
		for n := range got {
			names = append(names, n)
		}
		sort.Strings(names)
		t.Fatalf("pack folder %s holds %v, want the 4 episodes", parent.DownloadPath(), names)
	}
	for rel, b := range got {
		season, name := filepath.Split(rel)
		want := packS01
		if strings.Contains(name, ".S02E") {
			want = packS02
		}
		if filepath.Clean(season) != want {
			t.Errorf("%s: in folder %q, want %q", name, filepath.Clean(season), want)
		}
		if !bytes.Equal(b, f.eps[name]) {
			t.Errorf("%s: link reads other bytes", rel)
		}
	}
	for n, name := range []string{packS01, packS02} {
		season := f.row(t, generateSeasonHash(packID, n+1))
		if season.Name != name || season.State != storage.EntryStatePausedUP {
			t.Errorf("season row %d: %s %s, want %s Completed", n+1, season.Name, season.State, name)
		}
		if filepath.Dir(season.DownloadPath()) != parent.DownloadPath() {
			t.Errorf("season %s folder %s, want inside %s", name, season.DownloadPath(), parent.DownloadPath())
		}
	}

	// Deleting the pack (the Arr's history delete) takes its seasons' rows
	// and folders with it; the mount is not touched.
	if err := f.m.queue.Delete(packID, true, nil); err != nil {
		t.Fatalf("delete pack: %v", err)
	}
	if left, _ := f.m.storage.FilterQueued(nil); len(left) != 0 {
		for _, e := range left {
			t.Errorf("queue row left after deleting the pack: %s %s", e.InfoHash, e.Name)
		}
	}
	if _, err := os.Lstat(parent.DownloadPath()); !os.IsNotExist(err) {
		t.Errorf("pack folder still there after the delete (%v): %v", err, f.links(t, parent.DownloadPath()))
	}
	for name := range f.eps {
		if _, err := os.Stat(filepath.Join(f.mount, name)); err != nil {
			t.Errorf("mount file %s gone: %v", name, err)
		}
	}
}

// A bulk delete naming the pack (the UI's delete, a qBittorrent delete by
// hashes) removes its seasons too, and only those.
func TestQueueDeleteWhere_PackTakesItsSeasons(t *testing.T) {
	f := newPackFixture(t)
	if err := f.d.download(f.parent); err != nil {
		t.Fatalf("download: %v", err)
	}
	other := &storage.Entry{
		InfoHash: "other-id", Name: "Other.Show.S01", Protocol: config.ProtocolNZB, Category: "sonarr",
		State: storage.EntryStatePausedUP, SavePath: f.cat,
		Files: map[string]*storage.File{"o.mkv": {Name: "o.mkv", InfoHash: "other-id"}},
	}
	if err := f.m.queue.Add(other); err != nil {
		t.Fatal(err)
	}
	if err := f.m.queue.DeleteWhere("", config.ProtocolAll, "", []string{packID}, nil); err != nil {
		t.Fatalf("DeleteWhere: %v", err)
	}
	left, _ := f.m.storage.FilterQueued(nil)
	if len(left) != 1 || left[0].InfoHash != other.InfoHash {
		for _, e := range left {
			t.Logf("left: %s %s", e.InfoHash, e.Name)
		}
		t.Errorf("%d rows left, want only the other download's", len(left))
	}
}

func TestDownload_SplitPackFailsOnlyWhenEverySeasonFails(t *testing.T) {
	t.Run("one season fails", func(t *testing.T) {
		f := newPackFixture(t)
		// A file where the second season's folder goes: its links cannot be
		// made.
		packDir := f.parent.DownloadPath()
		if err := os.MkdirAll(packDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(packDir, packS02), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := f.d.download(f.parent); err != nil {
			t.Fatalf("download: %v", err)
		}
		parent := f.row(t, packID)
		if parent.State != storage.EntryStatePausedUP {
			t.Errorf("pack row %s %q, want Completed (one season made it)", parent.State, parent.LastError)
		}
		if s2 := f.row(t, generateSeasonHash(packID, 2)); s2.State != storage.EntryStateError {
			t.Errorf("failed season row %s, want Failed", s2.State)
		}
		got := f.links(t, packDir)
		for _, name := range []string{"Multi.Show.S01E01.1080p.WEB-DL.x264-GRP.mkv", "Multi.Show.S01E02.1080p.WEB-DL.x264-GRP.mkv"} {
			if b, ok := got[filepath.Join(packS01, name)]; !ok || !bytes.Equal(b, f.eps[name]) {
				t.Errorf("season 1 episode %s not linked in the pack folder (have %d links)", name, len(got))
			}
		}
	})
	t.Run("every season fails", func(t *testing.T) {
		f := newPackFixture(t)
		// The category folder is a file: no season's folder can be made.
		if err := os.MkdirAll(filepath.Dir(f.cat), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f.cat, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := f.d.download(f.parent); err != nil {
			t.Fatalf("download: %v", err)
		}
		parent := f.row(t, packID)
		if parent.State != storage.EntryStateError || !strings.Contains(parent.LastError, "every season") {
			t.Errorf("pack row %s %q, want Failed naming every season", parent.State, parent.LastError)
		}
		if parent.Progress != 1 {
			t.Errorf("pack row progress = %v after every season finished, want 1", parent.Progress)
		}
	})
}

// A season's import check rejecting a file must not blocklist the grab the
// seasons share: the other season may pass. The pack's own rejection still
// does.
func TestRegrabImportGrab_SeasonLeavesThePackGrab(t *testing.T) {
	fake := &fakeRadarr{byDownload: map[string][]arr.HistoryRecord{packID: {{ID: 7, DownloadID: packID, MovieID: 1}}}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	repair := newTestRepairForFix(t)
	repair.manager.arr.AddOrUpdate(arr.New("radarr", srv.URL, "token", false, nil, "", ""))

	file := &storage.File{Name: "Multi.Show.S02E01.mkv", InfoHash: packID}
	season := &storage.Entry{
		InfoHash: generateSeasonHash(packID, 2), Name: packS02, Category: "radarr", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{file.Name: file},
	}
	if err := repair.RegrabImportGrab(context.Background(), season, file.Name, "test"); err != nil {
		t.Logf("season: %v", err)
	}
	if n := fake.count("POST /api/v3/history/failed/"); n != 0 {
		t.Fatalf("a season's rejection blocklisted the pack's grab: %v", fake.calls)
	}

	pack := &storage.Entry{
		InfoHash: packID, Name: packName, Category: "radarr", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{file.Name: file},
	}
	if err := repair.RegrabImportGrab(context.Background(), pack, file.Name, "test"); err != nil {
		t.Fatalf("pack: %v", err)
	}
	if n := fake.count("POST /api/v3/history/failed/7"); n != 1 {
		t.Errorf("the pack's own rejection: %d blocklist calls, want 1: %v", n, fake.calls)
	}
}

// After a restart a queued row's download folder comes from its SavePath; a
// nested season's is two levels up. A delete accepts a nested season's
// folder below a category folder outside download_folder (a UI import).
func TestNestedSeasonFolders(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	root := t.TempDir()
	cfg.DownloadFolder = filepath.Join(root, "downloads")

	own := filepath.Join(root, "elsewhere")
	pack := &storage.Entry{
		InfoHash: packID, Name: packName, Category: "sonarr", SavePath: filepath.Join(own, "sonarr"),
		Files: map[string]*storage.File{"a.mkv": {Name: "a.mkv", InfoHash: packID}, "b.mkv": {Name: "b.mkv", InfoHash: packID}},
	}
	seasons := convertToMultiSeason(pack, []SeasonInfo{
		{SeasonNumber: 1, Files: []*storage.File{pack.Files["a.mkv"]}, InfoHash: generateSeasonHash(packID, 1), Name: packS01},
		{SeasonNumber: 2, Files: []*storage.File{pack.Files["b.mkv"]}, InfoHash: generateSeasonHash(packID, 2), Name: packS02},
	})
	s1 := seasons[0]
	if want := filepath.Join(own, "sonarr", packName, packS01); s1.DownloadPath() != want {
		t.Fatalf("season folder %s, want %s", s1.DownloadPath(), want)
	}
	if got := downloadFolderForEntry(cfg.DownloadFolder, s1); got != own {
		t.Errorf("season's download folder after a restart %s, want %s", got, own)
	}
	if got := downloadFolderForEntry(cfg.DownloadFolder, pack); got != own {
		t.Errorf("pack's download folder %s, want %s", got, own)
	}
	if p, err := entryRemovablePath(s1); err != nil || p != s1.DownloadPath() {
		t.Errorf("entryRemovablePath(season) = %q, %v; want %s", p, err, s1.DownloadPath())
	}
	// A season split before seasons were nested keeps its old folder.
	old := *s1
	old.SavePath = pack.SavePath
	if got := downloadFolderForEntry(cfg.DownloadFolder, &old); got != own {
		t.Errorf("old-layout season's download folder %s, want %s", got, own)
	}
	if p, err := entryRemovablePath(&old); err != nil || p != filepath.Join(own, "sonarr", packS01) {
		t.Errorf("entryRemovablePath(old-layout season) = %q, %v", p, err)
	}
	// Not a season (its InfoHash is not one of the pack's): no extra level.
	fake := *s1
	fake.InfoHash = "not-a-season"
	if _, err := entryRemovablePath(&fake); err == nil {
		t.Error("an entry that is not a season was allowed a folder two levels below the category")
	}
}

// The Arr reads only the pack's row, so its progress must rise as the seasons
// finish: they download under rows the Arr never sees.
func TestDownload_SplitPackProgressRisesPerSeason(t *testing.T) {
	f := newPackFixture(t)
	f.parent.Progress = 1.0 // as processNZB leaves it

	// Hold season 2 back: its import waits for the files to appear.
	var held []string
	for name := range f.eps {
		if strings.Contains(name, "S02") {
			held = append(held, name)
			if err := os.Remove(filepath.Join(f.mount, name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	done := make(chan error, 1)
	go func() { done <- f.d.download(f.parent) }()

	var progress float64
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if progress = f.row(t, packID).Progress; progress == 0.5 {
			break
		}
	}
	if progress != 0.5 {
		t.Errorf("pack progress = %v with one of two seasons done, want 0.5", progress)
	}

	for _, name := range held {
		if err := os.WriteFile(filepath.Join(f.mount, name), f.eps[name], 0o644); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Minute):
		t.Fatal("download did not finish")
	}
	if got := f.row(t, packID); got.State != storage.EntryStatePausedUP || got.Progress != 1.0 {
		t.Errorf("pack row ended %s at %v, want completed at 1", got.State, got.Progress)
	}
}
