package manager

import (
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The Arr queue clean-up asks ownsDownload whether a queue item's
// downloadId is decypharr's: a stored entry or a queued download, matched
// case-insensitively (Sonarr reports qBittorrent hashes in upper case).
// Another client's download, or an empty ID, is not.
func TestOwnsDownloadAnswersFromStorage(t *testing.T) {
	m, strg := newTestManagerForReapVerdict(t)
	stored := "0123456789abcdef0123456789abcdef01234567"
	if err := strg.AddOrUpdate(&storage.Entry{InfoHash: stored, Name: "Show.S01", Files: map[string]*storage.File{}}); err != nil {
		t.Fatal(err)
	}
	queued := "nzb-queued-1"
	if err := strg.AddQueue(&storage.Entry{InfoHash: queued, Name: "Show.S02"}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		id   string
		want bool
	}{
		{stored, true},
		{strings.ToUpper(stored), true},
		{queued, true},
		{strings.ToUpper(queued), true},
		{"fedcba9876543210fedcba9876543210fedcba98", false},
		{"SABnzbd_nzo_other", false},
		{"", false},
	} {
		if got := m.ownsDownload(tc.id); got != tc.want {
			t.Errorf("ownsDownload(%q) = %v, want %v", tc.id, got, tc.want)
		}
	}

	var nilStore Manager
	if nilStore.ownsDownload(stored) {
		t.Error("a manager with no storage owns a download")
	}
}
