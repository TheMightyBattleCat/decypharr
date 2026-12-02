package manager

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// guardTree is a download folder with two categories, each holding another
// release's file, a file in download_folder itself and a folder next to it:
// every path a delete must never reach.
type guardTree struct {
	root, downloads, victim string
	sentinels               []string
}

func newGuardTree(t *testing.T) guardTree {
	t.Helper()
	g := guardTree{root: t.TempDir()}
	g.downloads = filepath.Join(g.root, "downloads")
	g.victim = filepath.Join(g.root, "victim")
	cfg := config.Get()
	old := cfg.DownloadFolder
	cfg.DownloadFolder = g.downloads
	t.Cleanup(func() { cfg.DownloadFolder = old })
	for _, p := range []string{
		filepath.Join(g.downloads, "root-sentinel.txt"),
		filepath.Join(g.downloads, "radarr", "Other.Movie.2020", "keep.mkv"),
		filepath.Join(g.downloads, "sonarr", "Other.Show.S01E01", "keep.mkv"),
		filepath.Join(g.victim, "keep.txt"),
		filepath.Join(g.root, "outside.txt"),
	} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("not this release's"), 0o644); err != nil {
			t.Fatal(err)
		}
		g.sentinels = append(g.sentinels, p)
	}
	return g
}

func (g guardTree) removed() []string {
	var gone []string
	for _, p := range g.sentinels {
		if _, err := os.Stat(p); err != nil {
			gone = append(gone, strings.TrimPrefix(p, g.root))
		}
	}
	sort.Strings(gone)
	return gone
}

// A queue delete with deleteFiles removes only the release's own folder
// strictly inside its category folder: an empty, dot or path-like name, or
// a category that is not one folder name, removes nothing (T-14, T-100,
// T-125). Before the fix each case below removed a category folder, all of
// download_folder, or a folder outside it.
func TestDeleteEntryFilesStaysInsideTheCategoryFolder(t *testing.T) {
	for _, c := range []struct {
		label, category, name string
	}{
		{"no dn", "sonarr", ""},
		{"dn dot", "sonarr", "."},
		{"dn dotdot", "sonarr", ".."},
		{"dn ../x", "radarr", "../victim"},
		{"dn ../../victim", "radarr", "../../victim"},
		{"dn a/b", "radarr", "Other.Movie.2020/sub"},
		{"category dotdot", "..", "victim"},
		{"category dot", ".", "radarr"},
		{"category empty", "", "radarr"},
		{"category empty, a release named like a category", "", "sonarr"},
		{"category a/b", "radarr/Other.Movie.2020", "x"},
		{"no save path", "", "Other.Movie.2020"},
	} {
		t.Run(c.label, func(t *testing.T) {
			g := newGuardTree(t)
			entry := &storage.Entry{InfoHash: "h1", Name: c.name, Category: c.category, Protocol: config.ProtocolTorrent}
			if c.label != "no save path" {
				entry.SavePath = filepath.Join(g.downloads, c.category)
			}
			q := &Queue{logger: zerolog.Nop()}
			q.deleteEntryFiles(entry)
			if gone := g.removed(); len(gone) != 0 {
				t.Fatalf("name %q category %q (path %q): delete removed %v", c.name, c.category, entry.DownloadPath(), gone)
			}
			if _, err := os.Stat(filepath.Join(g.downloads, "radarr")); err != nil {
				t.Fatalf("the radarr category folder is gone: %v", err)
			}
		})
	}
}

// The control: a normal release's folder is removed, including after the
// Arr moved the row to another category (qBit setCategory keeps SavePath)
// and when the UI import chose its own download folder.
func TestDeleteEntryFilesRemovesTheReleaseFolder(t *testing.T) {
	for _, c := range []struct {
		label, saveCategory, category string
		customRoot                    bool
	}{
		{"plain", "radarr", "radarr", false},
		{"after setCategory", "radarr", "radarr-imported", false},
		{"UI import, own folder", "radarr", "radarr", true},
	} {
		t.Run(c.label, func(t *testing.T) {
			g := newGuardTree(t)
			root := g.downloads
			if c.customRoot {
				root = filepath.Join(g.root, "elsewhere")
			}
			save := filepath.Join(root, c.saveCategory)
			own := filepath.Join(save, "Mine.2021.1080p")
			if err := os.MkdirAll(own, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(own, "Mine.2021.1080p.mkv"), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
			entry := &storage.Entry{InfoHash: "h2", Name: "Mine.2021.1080p", Category: c.category, SavePath: save, Protocol: config.ProtocolTorrent}
			(&Queue{logger: zerolog.Nop()}).deleteEntryFiles(entry)
			if _, err := os.Stat(own); !os.IsNotExist(err) {
				t.Fatalf("the release's own folder %s is still there (err %v)", own, err)
			}
			if _, err := os.Stat(save); err != nil {
				t.Fatalf("its category folder %s went with it: %v", save, err)
			}
			if gone := g.removed(); len(gone) != 0 {
				t.Fatalf("delete also removed %v", gone)
			}
		})
	}
}

// The NZB the delete removes must be a staged one (<main>/usenet/nzbs/*.queued).
func TestDeleteEntryFilesRemovesOnlyAStagedNZB(t *testing.T) {
	g := newGuardTree(t)
	stagedDir := filepath.Join(config.GetMainPath(), "usenet", "nzbs")
	if err := os.MkdirAll(stagedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(stagedDir, "nzb-1.queued")
	if err := os.WriteFile(staged, []byte("<nzb/>"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(staged) })
	q := &Queue{logger: zerolog.Nop()}
	q.deleteEntryFiles(&storage.Entry{InfoHash: "nzb-2", Name: "X", Protocol: config.ProtocolNZB,
		SavePath: filepath.Join(g.downloads, "radarr"), Magnet: filepath.Join(g.root, "outside.txt")})
	if gone := g.removed(); len(gone) != 0 {
		t.Fatalf("an NZB path outside the staging dir was removed: %v", gone)
	}
	q.deleteEntryFiles(&storage.Entry{InfoHash: "nzb-1", Name: "X", Protocol: config.ProtocolNZB,
		SavePath: filepath.Join(g.downloads, "radarr"), Magnet: staged})
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatalf("the staged NZB was not removed (err %v)", err)
	}
}

// A torrent row is named by the magnet's dn, then by the provider. Neither
// may name the category folder or a folder above it: with action "none"
// the completed row is deleted with its files at once, so a provider name
// of ".." removed all of download_folder (T-100).
func TestTorrentEntryNameIsOneFolderName(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", "abc"},
		{".", "abc"},
		{"..", "abc"},
		{"...", "..."}, // a real folder name
		{"../x", "-x"},
		{"AC/DC.Live", "AC-DC.Live"},
		{`a\b`, "a-b"},
		{"Show: Name [x]", "Show: Name [x]"}, // other names are kept exactly
		{".hack.S01", ".hack.S01"},
	} {
		if got := torrentEntryName(c.in, "abc"); got != c.want {
			t.Errorf("torrentEntryName(%q) = %q, want %q", c.in, got, c.want)
		}
	}

	g := newGuardTree(t)
	req := &ImportRequest{DownloadFolder: g.downloads, Magnet: &utils.Magnet{InfoHash: "abc", Name: ""}}
	req.Arr = arr.New("sonarr", "", "", false, nil, "", "")
	entry := newTorrentQueueEntry(req, filepath.Join(g.downloads, "sonarr"), debridTypes.TorrentStatusQueued)
	if entry.Name != "abc" || filepath.Dir(entry.ContentPath) != filepath.Join(g.downloads, "sonarr") {
		t.Fatalf("no dn: name %q content path %q", entry.Name, entry.ContentPath)
	}
	applyDebridTorrentToEntry(entry, &debridTypes.Torrent{Name: "..", Debrid: "realdebrid", InfoHash: "abc", Files: map[string]debridTypes.File{}})
	if entry.Name != "abc" {
		t.Fatalf("provider name \"..\" stored as %q", entry.Name)
	}
	(&Queue{logger: zerolog.Nop()}).deleteEntryFiles(entry)
	if gone := g.removed(); len(gone) != 0 {
		t.Fatalf("action none delete of a \"..\" row removed %v", gone)
	}
}

// The DFS cache checks refuse a folder name that resolves to the cache root
// itself (T-125): "." or "" would have removed the whole cache.
func TestCacheDirChecksRefuseTheCacheRoot(t *testing.T) {
	cfg := config.Get()
	oldType, oldDir := cfg.Mount.Type, cfg.Mount.DFS.CacheDir
	t.Cleanup(func() { cfg.Mount.Type, cfg.Mount.DFS.CacheDir = oldType, oldDir })
	cache := t.TempDir()
	cfg.Mount.Type = config.MountTypeDFS
	cfg.Mount.DFS.CacheDir = cache
	keep := filepath.Join(cache, "Other.Release", "chunk")
	if err := os.MkdirAll(filepath.Dir(keep), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keep, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	m := newTestManager(t)
	r := &Repair{manager: m, logger: zerolog.Nop()}
	for _, name := range []string{".", "./", "Other.Release/.."} {
		if p, ok := r.staleNZBCacheDirPath(name); ok {
			t.Errorf("staleNZBCacheDirPath(%q) = %q, true: the cache root", name, p)
		}
		if m.removeWebhookCacheDir(name) {
			t.Errorf("removeWebhookCacheDir(%q) removed something", name)
		}
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("the cache lost another release's folder: %v", err)
	}
	// Control: a release folder inside the cache is still found and removed.
	if p, ok := r.staleNZBCacheDirPath("Other.Release"); !ok || p != filepath.Dir(keep) {
		t.Fatalf("staleNZBCacheDirPath(Other.Release) = %q, %v", p, ok)
	}
	if !m.removeWebhookCacheDir("Other.Release") {
		t.Fatal("removeWebhookCacheDir(Other.Release) removed nothing")
	}
}
