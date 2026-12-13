package manager

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/strm"
)

// A rename saved through AddOrUpdate moves the entry's export folder: the
// new folder gets the .strm and the old folder is cleared without waiting
// for a sweep. Both id forms are checked: a Usenet entry's UUID and a
// torrent's hex hash.
func TestAddOrUpdateRenameClearsOldStrmFolder(t *testing.T) {
	m := newTestManager(t)
	m.strm = strm.NewReconciler(t.Context(), m.storage, nil, m.logger)

	// Publish new snapshots rather than editing the live one: the sync
	// goroutines read the config they loaded while the cleanup runs.
	// Update saves to the config path; an earlier test may have left it
	// on a temp folder that is gone, so save into one of our own.
	saved := config.Get()
	savedPath := config.GetMainPath()
	config.SetConfigPath(t.TempDir())
	strmPath := t.TempDir()
	t.Cleanup(func() {
		_, _ = config.Update(func(c *config.Config) error {
			c.Strm = saved.Strm
			c.AppURL = saved.AppURL
			return nil
		})
		config.SetConfigPath(savedPath)
	})
	if _, err := config.Update(func(c *config.Config) error {
		c.AppURL = "http://media.local:8282"
		c.Strm.Enabled = true
		c.Strm.Path = strmPath
		noSidecars := false
		c.Strm.DownloadSidecars = &noSidecars
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		infohash string
		protocol config.Protocol
	}{
		{"7d1f0c52-9a3b-4e6d-8c21-5b4a9f0e1d37", config.ProtocolNZB},
		{"aabbccddeeff00112233445566778899aabbccdd", config.ProtocolTorrent},
	} {
		entry := &storage.Entry{
			InfoHash:   c.infohash,
			Protocol:   c.protocol,
			Name:       "Old.Name." + string(c.protocol),
			IsComplete: true,
			Files: map[string]*storage.File{
				"Movie.2020.mkv": {Name: "Movie.2020.mkv", Size: 100, InfoHash: c.infohash, AddedOn: time.Now()},
			},
		}
		if err := m.AddOrUpdate(entry, nil); err != nil {
			t.Fatal(err)
		}
		oldDir := filepath.Join(strmPath, "Old.Name."+string(c.protocol))
		if !waitForPath(filepath.Join(oldDir, "Movie.2020.strm"), true) {
			t.Fatalf("%s: no .strm written in %s", c.protocol, oldDir)
		}

		stored, err := m.GetEntry(c.infohash)
		if err != nil {
			t.Fatal(err)
		}
		stored.Name = "New.Name." + string(c.protocol)
		if err := m.AddOrUpdate(stored, nil); err != nil {
			t.Fatal(err)
		}
		if !waitForPath(filepath.Join(strmPath, "New.Name."+string(c.protocol), "Movie.2020.strm"), true) {
			t.Fatalf("%s: the renamed entry got no .strm in its new folder", c.protocol)
		}
		if !waitForPath(oldDir, false) {
			t.Errorf("%s: the old folder %s is still there after the rename", c.protocol, oldDir)
		}
	}
}

func waitForPath(path string, present bool) bool {
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := os.Stat(path)
		if (err == nil) == present {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}
