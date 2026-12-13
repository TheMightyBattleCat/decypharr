package storage

import (
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// A folder name must be one name the mount and WebDAV can list and open.
// An empty or dot name listed as "." or ".." (hrefs "/__all__/" and "//"),
// and a name holding '/' (stored before names were cleaned) as a folder
// that does not exist (T-107, T-125): those use the infohash.
func TestGetTorrentFolderIsOneListableName(t *testing.T) {
	long := strings.Repeat("y", 300)
	for _, c := range []struct {
		name string
		mode config.WebDavFolderNaming
		want string
	}{
		{"", config.WebDavUseFileName, "h1"},
		{".", config.WebDavUseFileName, "h1"},
		{"..", config.WebDavUseFileName, "h1"},
		{"./", config.WebDavUseFileName, "h1"},
		{"AC/DC.Live.2011.1080p", config.WebDavUseFileName, "h1"},
		{"../x", config.WebDavUseFileNameNoExt, "h1"},
		{"..", config.WebDavUseOriginalName, "h1"},
		{"Plain.Release", config.WebDavUseFileName, "Plain.Release"},
		{"Movie.mkv", config.WebDavUseFileNameNoExt, "Movie"},
		{"..x", config.WebDavUseFileName, "..x"},
		{long, config.WebDavUseFileName, long}, // unchanged: existing items are keyed by it
		{"Anything", config.WebdavUseHash, "h1"},
	} {
		e := &Entry{InfoHash: "h1", Name: c.name, OriginalFilename: c.name}
		if got := GetTorrentFolder(c.mode, e); got != c.want {
			t.Errorf("GetTorrentFolder(%s, %q) = %.40q, want %.40q", c.mode, c.name, got, c.want)
		}
	}
}
