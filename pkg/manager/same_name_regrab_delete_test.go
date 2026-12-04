package manager

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// regrabFixture is two grabs of one release name in the radarr category: a
// first one that failed and a second one whose links sit in the folder both
// name, <download_folder>/radarr/<name>/ (T-10).
type regrabFixture struct {
	q             *Queue
	strg          *storage.Storage
	first, second *storage.Entry
	dir           string // the shared download folder
	secondLink    string // the second grab's link, the one the Arr imports
	firstOnlyLink string // a link only the first grab had
}

const regrabName = "Same.Name.Movie.2023.1080p"

func newRegrabFixture(t *testing.T, secondState func(*storage.Entry)) regrabFixture {
	t.Helper()
	root := t.TempDir()
	cfg := config.Get()
	oldDL, oldMount, oldNaming := cfg.DownloadFolder, cfg.Mount.MountPath, cfg.FolderNaming
	cfg.DownloadFolder = filepath.Join(root, "downloads")
	cfg.Mount.MountPath = filepath.Join(root, "mnt")
	cfg.FolderNaming = config.WebDavUseFileName
	t.Cleanup(func() { cfg.DownloadFolder, cfg.Mount.MountPath, cfg.FolderNaming = oldDL, oldMount, oldNaming })
	config.SetConfigPath(t.TempDir())

	strg, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage.NewStorage: %v", err)
	}
	t.Cleanup(func() { _ = strg.Close() })

	save := filepath.Join(cfg.DownloadFolder, "radarr")
	now := time.Now()
	file := func(hash, name string) *storage.File {
		return &storage.File{Name: name, InfoHash: hash, Size: 100, AddedOn: now}
	}
	mkv := regrabName + ".mkv"
	sample := regrabName + ".sample.mkv"
	first := &storage.Entry{
		InfoHash: "nzb-first", Name: regrabName, Category: "radarr", SavePath: save,
		Protocol: config.ProtocolNZB, Action: config.DownloadActionSymlink,
		Files: map[string]*storage.File{mkv: file("nzb-first", mkv), sample: file("nzb-first", sample)},
	}
	first.MarkAsError(os.ErrNotExist)
	second := &storage.Entry{
		InfoHash: "nzb-second", Name: regrabName, Category: "radarr", SavePath: save,
		Protocol: config.ProtocolNZB, Action: config.DownloadActionSymlink,
		Files: map[string]*storage.File{mkv: file("nzb-second", mkv)},
	}
	secondState(second)
	for _, e := range []*storage.Entry{first, second} {
		if err := strg.AddQueue(e); err != nil {
			t.Fatalf("AddQueue %s: %v", e.InfoHash, err)
		}
	}
	if err := strg.AddOrUpdate(second); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}

	f := regrabFixture{q: newQueue(strg, ""), strg: strg, first: first, second: second, dir: first.DownloadPath()}
	if err := os.MkdirAll(f.dir, 0o755); err != nil {
		t.Fatal(err)
	}
	mountDir := filepath.Join(cfg.Mount.MountPath, EntryAllFolder, second.GetFolder())
	f.secondLink = filepath.Join(f.dir, mkv)
	f.firstOnlyLink = filepath.Join(f.dir, sample)
	for _, l := range []string{f.secondLink, f.firstOnlyLink} {
		if err := os.Symlink(filepath.Join(mountDir, filepath.Base(l)), l); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f regrabFixture) check(t *testing.T, what string) {
	t.Helper()
	if _, err := os.Lstat(f.secondLink); err != nil {
		t.Fatalf("%s removed the second grab's link the Arr is to import: %v", what, err)
	}
	if _, err := os.Lstat(f.firstOnlyLink); !os.IsNotExist(err) {
		t.Fatalf("%s left the failed grab's own link %s (err %v)", what, filepath.Base(f.firstOnlyLink), err)
	}
}

func completed(e *storage.Entry) {
	e.State = storage.EntryStatePausedUP
	e.IsComplete = true
}

func importing(e *storage.Entry) {
	e.State = storage.EntryStateDownloading
	e.IsDownloading = true
}

// The Arr removes the failed first grab from its history with del_files
// once the second grab of the same name has completed, or while the second
// is between making its links and its import gates. The second grab's link
// stays; the first grab's own link goes.
func TestDeletingAFailedGrabKeepsASameNameRegrabsLinks(t *testing.T) {
	for _, c := range []struct {
		label string
		state func(*storage.Entry)
	}{
		{"second grab completed", completed},
		{"second grab between links and gates", importing},
	} {
		t.Run(c.label, func(t *testing.T) {
			f := newRegrabFixture(t, c.state)
			if err := f.q.Delete(f.first.InfoHash, true, nil); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			f.check(t, "the history delete")
		})
	}
}

// The same through DeleteWhere, as a delete by hashes or category sends it.
func TestDeleteWhereKeepsASameNameRegrabsLinks(t *testing.T) {
	f := newRegrabFixture(t, completed)
	if err := f.q.DeleteWhere("", config.ProtocolAll, "", []string{f.first.InfoHash}, nil); err != nil {
		t.Fatalf("DeleteWhere: %v", err)
	}
	f.check(t, "DeleteWhere")

	// Both rows removed in one delete: nothing keeps the folder.
	g := newRegrabFixture(t, completed)
	if err := g.q.DeleteWhere("radarr", config.ProtocolAll, "", nil, nil); err != nil {
		t.Fatalf("DeleteWhere: %v", err)
	}
	if _, err := os.Stat(g.dir); !os.IsNotExist(err) {
		t.Fatalf("deleting both grabs left their folder (err %v)", err)
	}
}

// Two completed grabs of one name, both with a stored entry, removed in one
// delete: neither's stored entry keeps the folder for the other.
func TestDeleteWhereOfBothStoredGrabsRemovesTheFolder(t *testing.T) {
	f := newRegrabFixture(t, completed)
	completed(f.first)
	if err := f.q.Update(f.first); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := f.strg.AddOrUpdate(f.first); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}
	if err := f.q.DeleteWhere("radarr", config.ProtocolAll, "", nil, nil); err != nil {
		t.Fatalf("DeleteWhere: %v", err)
	}
	if _, err := os.Stat(f.dir); !os.IsNotExist(err) {
		t.Fatalf("deleting both grabs left their folder (err %v)", err)
	}
}

// A rejected import while another grab of the name is importing into the
// same folder takes out only its own links.
func TestRejectedImportKeepsASameNameGrabsLinks(t *testing.T) {
	f := newRegrabFixture(t, importing)
	m, _ := newCacheDirTestManager(t)
	m.queue = f.q
	rejected := f.first
	rejected.State, rejected.Status = storage.EntryStateDownloading, ""
	(&Downloader{manager: m, logger: zerolog.Nop()}).cleanupRejectedImport(rejected)
	f.check(t, "the rejected import's cleanup")
}

// Control: when the only other grab of the name has failed, the delete
// removes the folder as before.
func TestDeletingAGrabRemovesTheFolderWhenNoOtherGrabUsesIt(t *testing.T) {
	f := newRegrabFixture(t, func(e *storage.Entry) { e.MarkAsError(os.ErrNotExist) })
	if err := f.strg.UpdateQueue(f.second); err != nil {
		t.Fatal(err)
	}
	if err := f.q.Delete(f.first.InfoHash, true, nil); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := os.Stat(f.dir); !os.IsNotExist(err) {
		t.Fatalf("the folder %s is still there (err %v)", f.dir, err)
	}
}
