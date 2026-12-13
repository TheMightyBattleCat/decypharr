package link

import (
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type providerOnlyClient struct {
	debrid.Client
	provider string
}

func (c providerOnlyClient) Config() config.Debrid { return config.Debrid{Name: "d", Provider: c.provider} }

func placementEntry(link string) *storage.Entry {
	return &storage.Entry{
		InfoHash: "abc", Name: "release", ActiveProvider: "d",
		Files: map[string]*storage.File{"file.mkv": {Name: "file.mkv", Size: 5}},
		Providers: map[string]*storage.ProviderEntry{"d": {Provider: "d", ID: "t1",
			Files: map[string]*storage.ProviderFile{"file.mkv": {Id: "1", Link: link}}}},
	}
}

// A file stored with an ID but no link (an uncached torrent stored before
// it finished) is refreshed before a provider that unrestricts links is
// asked for it; a provider that resolves files by ID is asked as it is.
func TestPlacementFileWithoutALinkIsRefreshed(t *testing.T) {
	const link = "https://real-debrid.com/d/ABCDEFGHIJKLM"
	for _, tc := range []struct {
		provider string
		stored   string
		refresh  bool
	}{
		{"realdebrid", "", true},
		{"alldebrid", "", true},
		{"debridlink", "", true},
		{"realdebrid", link, false},
		{"torbox", "", false},
		{"premiumize", "", false},
	} {
		t.Run(tc.provider+"/link="+map[bool]string{true: "set", false: "empty"}[tc.stored != ""], func(t *testing.T) {
			clients := xsync.NewMap[string, debrid.Client]()
			clients.Store("d", providerOnlyClient{provider: tc.provider})
			refreshes := 0
			s := &Service{
				clients: clients,
				entryRefresher: func(string) (*storage.Entry, error) {
					refreshes++
					return placementEntry(link), nil
				},
				logger: zerolog.Nop(),
			}
			entry := placementEntry(tc.stored)
			file, err := s.getPlacementFile(entry, "file.mkv")
			if err != nil {
				t.Fatalf("getPlacementFile: %v", err)
			}
			if got := refreshes == 1; got != tc.refresh {
				t.Fatalf("refreshes = %d, want refresh %v", refreshes, tc.refresh)
			}
			want := tc.stored
			if tc.refresh {
				want = link
			}
			if file.Link != want {
				t.Fatalf("link = %q, want %q", file.Link, want)
			}
			if tc.refresh && entry.Providers["d"].Files["file.mkv"].Link != link {
				t.Fatal("entry not updated with the refreshed link")
			}
		})
	}
}
