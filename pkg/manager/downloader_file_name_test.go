package manager

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

func TestEntryFilePathStaysInTheReleaseFolder(t *testing.T) {
	d := &Downloader{logger: zerolog.Nop()}
	entry := &storage.Entry{Name: "Rel"}
	dir := filepath.Join(t.TempDir(), "radarr", "Rel")
	for _, name := range []string{"movie.mkv", "Sub/movie.mkv", "/tmp/abs.mkv", "a..b.mkv", "..mkv"} {
		got, err := d.entryFilePath(entry, dir, name)
		if err != nil {
			t.Errorf("%q refused: %v", name, err)
			continue
		}
		if rel, _ := filepath.Rel(dir, got); rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
			t.Errorf("%q joined to %q, outside %q", name, got, dir)
		}
	}
	for _, name := range []string{"..", "../victim.mkv", "../Other/Other.mkv", "../../../x.mkv", "a/../../x.mkv", "", ".", "a/.."} {
		if got, err := d.entryFilePath(entry, dir, name); err == nil {
			t.Errorf("%q accepted as %q: it leaves the release folder or is the folder itself", name, got)
		}
	}
}

// A file record stored before names from inside the NZB were cleaned can
// still hold "../": the download action must not create or truncate the file
// it points at, a sibling release's file in the same category folder.
func TestUsenetDownloadRefusesAFileNameOutsideTheReleaseFolder(t *testing.T) {
	config.Reset()
	t.Cleanup(config.Reset)
	config.SetConfigPath(t.TempDir())
	// A provider nobody answers on: the download must stop before any fetch.
	config.Get().Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1, Priority: 1}},
		MaxConnections: 1,
	}
	root := t.TempDir()
	category := filepath.Join(root, "radarr")
	victim := filepath.Join(category, "Other", "Other.mkv")
	if err := os.MkdirAll(filepath.Dir(victim), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(victim, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	u, err := usenet.New()
	if err != nil {
		t.Fatalf("usenet.New: %v", err)
	}
	t.Cleanup(func() { _ = u.Close() })
	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	m := &Manager{storage: store, ctx: t.Context(), queue: newQueue(store, ""), logger: zerolog.Nop(), usenet: u}
	d := &Downloader{manager: m, logger: zerolog.Nop()}

	hostile := "../Other/Other.mkv"
	entry := &storage.Entry{
		InfoHash: "rel-nzb", Name: "Rel", Protocol: config.ProtocolNZB, SavePath: category,
		Files: map[string]*storage.File{hostile: {Name: hostile, Size: 4, InfoHash: "rel-nzb"}},
	}
	if err := d.processUsenetDownload(entry); err == nil {
		t.Error("download of a file named ../Other/Other.mkv succeeded, want it refused")
	}
	got, err := os.ReadFile(victim)
	if err != nil {
		t.Fatalf("the sibling release's file is gone: %v", err)
	}
	if string(got) != "keep" {
		t.Errorf("the sibling release's file was overwritten: %q", got)
	}
}
