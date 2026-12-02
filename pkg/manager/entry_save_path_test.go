package manager

import (
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// A new entry's save path is the download folder joined with its category,
// and the category can never lead outside that folder (T-138): the same
// check holds for every add route, not only the ones that check first.
func TestEntrySavePathKeepsTheCategoryInsideItsRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "downloads")
	for _, c := range []struct{ category, want string }{
		{"", root},
		{"radarr", filepath.Join(root, "radarr")},
		{"Sonarr 4K", filepath.Join(root, "Sonarr 4K")},
	} {
		got, err := entrySavePath(root, c.category)
		if err != nil || got != c.want {
			t.Errorf("entrySavePath(%q) = %q, %v; want %q", c.category, got, err, c.want)
		}
	}
	for _, category := range []string{"..", ".", "../x", "../../escaped", "radarr/../..", "a/b", `a\b`, "/abs"} {
		if got, err := entrySavePath(root, category); err == nil {
			t.Errorf("entrySavePath(%q) = %q, want an error", category, got)
		}
	}
}

// An NZB add whose category is not one folder name is refused before
// anything is staged or queued.
func TestAddNewNZBRefusesACategoryOutsideTheDownloadFolder(t *testing.T) {
	oldPath := config.GetMainPath()
	mainPath := t.TempDir()
	config.SetConfigPath(mainPath)
	t.Cleanup(func() { config.SetConfigPath(oldPath) })

	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{
		Providers:                []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1}},
		MaxConnections:           1,
		ProcessingMaxConnections: 1,
		DiskBufferPath:           t.TempDir(),
	}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })

	usenetClient, err := usenet.New()
	if err != nil {
		t.Fatalf("create usenet client: %v", err)
	}
	t.Cleanup(func() { _ = usenetClient.Close() })
	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("create storage: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	m := &Manager{usenet: usenetClient, queue: newQueue(store, ""), logger: zerolog.Nop()}

	downloads := filepath.Join(t.TempDir(), "chosen")
	req := NewNZBRequest("release.nzb", downloads, []byte("<nzb/>"), &arr.Arr{Name: "../../escaped"},
		config.DownloadActionDownload, "", ImportTypeAPI, false)
	id, err := m.AddNewNZB(t.Context(), req)
	if err == nil || !strings.Contains(err.Error(), "invalid category") {
		t.Fatalf("AddNewNZB with category \"../../escaped\" = %q, %v; want an invalid category error", id, err)
	}
	var staged []string
	_ = filepath.WalkDir(mainPath, func(p string, d fs.DirEntry, err error) error {
		if err == nil && strings.HasSuffix(d.Name(), ".queued") {
			staged = append(staged, p)
		}
		return nil
	})
	if len(staged) != 0 {
		t.Errorf("refused add staged %v", staged)
	}
	if _, err := m.queue.GetTorrent(req.Id); err == nil {
		t.Errorf("refused add was queued")
	}
}

// A torrent add whose category is not one folder name is refused before it
// is sent to a debrid provider.
func TestAddNewTorrentRefusesACategoryBeforeTheProvider(t *testing.T) {
	m := &Manager{logger: zerolog.Nop()}
	req := &ImportRequest{
		DownloadFolder: t.TempDir(),
		Magnet:         &utils.Magnet{InfoHash: "abc", Name: "Release"},
		Arr:            &arr.Arr{Name: "../x"},
	}
	if err := m.addNewTorrent(t.Context(), req); err == nil || !strings.Contains(err.Error(), "invalid category") {
		t.Fatalf("addNewTorrent with category \"../x\" = %v; want an invalid category error", err)
	}
}
