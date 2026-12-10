package manager

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// listOnlyClient answers GetTorrents with a fixed list and error.
type listOnlyClient struct {
	debrid.Client
	list []*types.Torrent
	err  error
}

func (c listOnlyClient) GetTorrents() ([]*types.Torrent, error) { return c.list, c.err }

func refreshTestTorrent(i int) *types.Torrent {
	name := fmt.Sprintf("Refresh.Show.S01E0%d.mkv", i+1)
	return &types.Torrent{
		Id: fmt.Sprintf("rd-%d", i), Debrid: "rd", InfoHash: fmt.Sprintf("%040d", i), Name: name,
		Status: types.TorrentStatusDownloaded, Progress: 100,
		Files: map[string]types.File{name: {Name: name, Id: "1", Size: 8 << 10, Link: "https://rd.example/d/" + name}},
	}
}

// newRefreshTestManager stores six entries placed on "rd" (the last one also
// on "tb") and returns the manager and the six torrents as the provider
// holds them.
func newRefreshTestManager(t *testing.T) (*Manager, []*types.Torrent) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	store, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	m := &Manager{storage: store, config: config.Get(), logger: zerolog.Nop(), clients: xsync.NewMap[string, debrid.Client]()}
	var held []*types.Torrent
	for i := range 6 {
		tr := refreshTestTorrent(i)
		held = append(held, tr)
		e := &storage.Entry{
			Protocol: config.ProtocolTorrent, InfoHash: tr.InfoHash, Name: tr.Name, IsComplete: true,
			Providers: map[string]*storage.ProviderEntry{}, Files: map[string]*storage.File{},
		}
		for name, f := range tr.Files {
			e.Files[name] = &storage.File{Name: name, Size: f.Size, InfoHash: tr.InfoHash}
		}
		e.AddTorrentProvider(tr)
		_ = e.ActivatePlacement("rd")
		if i == 5 {
			other := refreshTestTorrent(i)
			other.Id, other.Debrid = "tb-5", "tb"
			e.AddTorrentProvider(other)
		}
		if err := store.AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
	}
	return m, held
}

// A list the provider reports incomplete removes nothing from the library:
// no entry is deleted and no placement dropped, while the torrents it does
// list are still added. A short list fails the refresh; the list the
// debrid's limit setting cuts does not.
func TestRefreshOnAnIncompleteListRemovesNothing(t *testing.T) {
	shortErr := fmt.Errorf("realdebrid: short torrent list: 3 of 6: %w", types.ErrTorrentListIncomplete)
	cases := []struct {
		name    string
		err     error
		wantErr bool
	}{
		{"short list", shortErr, true},
		{"limit setting", types.ErrTorrentListLimited, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, held := newRefreshTestManager(t)
			added := refreshTestTorrent(7) // on the provider, not yet in the library
			list := append([]*types.Torrent{held[0], held[1], held[2]}, added)
			client := listOnlyClient{list: list, err: c.err}
			m.clients.Store("rd", client)

			err := m.doRefreshTorrents(t.Context(), "rd", client)
			if c.wantErr != (err != nil) {
				t.Fatalf("refresh err = %v, want error: %v", err, c.wantErr)
			}
			if err != nil && !errors.Is(err, types.ErrTorrentListIncomplete) {
				t.Fatalf("refresh err = %v, want the list's error", err)
			}
			for _, tr := range held {
				e, err := m.storage.Get(tr.InfoHash)
				if err != nil {
					t.Fatalf("%s deleted from the library on an incomplete list: %v", tr.Name, err)
				}
				if _, ok := e.Providers["rd"]; !ok {
					t.Errorf("%s lost its rd placement on an incomplete list: %v", tr.Name, e.Providers)
				}
			}
			if _, err := m.storage.Get(added.InfoHash); err != nil {
				t.Errorf("a torrent on the incomplete list was not added: %v", err)
			}
		})
	}
}

// A complete list still removes what the provider no longer holds: entries
// with no other placement are deleted, the others lose the rd placement.
func TestRefreshOnACompleteListRemovesWhatIsGone(t *testing.T) {
	m, held := newRefreshTestManager(t)
	client := listOnlyClient{list: held[:3]}
	m.clients.Store("rd", client)
	if err := m.doRefreshTorrents(t.Context(), "rd", client); err != nil {
		t.Fatal(err)
	}
	for i, tr := range held {
		e, err := m.storage.Get(tr.InfoHash)
		switch {
		case i < 3 && err != nil:
			t.Errorf("%s on the list was deleted: %v", tr.Name, err)
		case i == 3 || i == 4:
			if err == nil {
				t.Errorf("%s is gone from the provider but kept", tr.Name)
			}
		case i == 5:
			if err != nil {
				t.Fatalf("%s still on tb was deleted: %v", tr.Name, err)
			}
			if _, ok := e.Providers["rd"]; ok {
				t.Errorf("%s kept its rd placement", tr.Name)
			}
		}
	}
}

// notReadyClient lists torrents that still have no files when read again.
type notReadyClient struct{ listOnlyClient }

func (notReadyClient) UpdateTorrent(*types.Torrent) error { return nil }

func notReady(i int) *types.Torrent {
	tr := refreshTestTorrent(i)
	tr.Status, tr.Files = types.TorrentStatusDownloading, map[string]types.File{}
	return tr
}

// A torrent the provider lists as downloading with no files yet keeps its
// entry and placement, and does not hide a ready copy of the same release.
func TestRefreshKeepsATorrentThatIsNotReady(t *testing.T) {
	m, held := newRefreshTestManager(t)
	ready := refreshTestTorrent(7) // on the provider, not yet in the library
	newer := notReady(7)
	newer.Id, newer.Added = "rd-newer", ready.Added.Add(time.Hour)
	list := append([]*types.Torrent{notReady(0), ready, newer}, held[1:]...)
	client := notReadyClient{listOnlyClient{list: list}}
	m.clients.Store("rd", debrid.Client(client))

	if err := m.doRefreshTorrents(t.Context(), "rd", client); err != nil {
		t.Fatal(err)
	}
	e, err := m.storage.Get(held[0].InfoHash)
	if err != nil {
		t.Fatalf("the torrent that is not ready was deleted: %v", err)
	}
	p := e.Providers["rd"]
	if p == nil || p.Status != types.TorrentStatusDownloaded || len(p.Files) != 1 {
		t.Errorf("rd placement = %+v, want it unchanged", p)
	}
	if _, err := m.storage.Get(ready.InfoHash); err != nil {
		t.Errorf("the ready copy was not added: %v", err)
	}
}
