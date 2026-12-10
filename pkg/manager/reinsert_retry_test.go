package manager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/backup"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// reinsertProvider answers a re-insert with submitErr or statusErr, or
// with a placement holding one file with a link.
type reinsertProvider struct {
	debrid.Client
	submitErr error
	statusErr error
	submits   atomic.Int32
}

func (c *reinsertProvider) Config() config.Debrid {
	return config.Debrid{Name: "rd", Provider: "realdebrid"}
}
func (c *reinsertProvider) SubmitMagnet(t *types.Torrent) (*types.Torrent, error) {
	c.submits.Add(1)
	if c.submitErr != nil {
		return nil, c.submitErr
	}
	t.Id = "new-rd"
	t.Debrid = "rd"
	return t, nil
}
func (c *reinsertProvider) CheckStatus(_ context.Context, t *types.Torrent) (*types.Torrent, error) {
	if c.statusErr != nil {
		return t, c.statusErr
	}
	t.Status = types.TorrentStatusDownloaded
	t.Files = map[string]types.File{"release.mkv": {Name: "release.mkv", Id: "1", Link: "https://rd/1", Size: 10}}
	return t, nil
}
func (c *reinsertProvider) DeleteTorrent(string) error { return nil }

// newReinsertManager is a manager with one debrid ("rd"), a fixer and a
// repair service, and n torrent entries on rd (hash i = reinsertHash(i)).
func newReinsertManager(t *testing.T, p *reinsertProvider, n int, bad bool) (*Manager, *Repair) {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	store, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	m := &Manager{storage: store, clients: xsync.NewMap[string, debrid.Client](), config: config.Get(), logger: zerolog.Nop()}
	m.entry = NewEntryCache(m)
	m.fixer = NewFixer(m)
	m.fixer.providerOrder = []string{"rd"}
	m.clients.Store("rd", p)
	m.repair = &Repair{
		manager:     m,
		logger:      logger.New("test-repair"),
		handlers:    newRepairHandlerRegistry(defaultRepairHandlerTTL),
		regrabGuard: newRegrabGuard(),
	}
	for i := range n {
		entry := &storage.Entry{
			InfoHash: reinsertHash(i), Name: fmt.Sprintf("release-%d", i), Bad: bad,
			Protocol: config.ProtocolTorrent, ActiveProvider: "rd",
			Providers: map[string]*storage.ProviderEntry{
				"rd": {Provider: "rd", ID: "old", Status: types.TorrentStatusDownloaded},
			},
		}
		if err := store.AddOrUpdate(entry); err != nil {
			t.Fatal(err)
		}
	}
	return m, m.repair
}

func reinsertHash(i int) string { return fmt.Sprintf("%040d", i) }

// A sweep whose re-insert of a broken torrent file gets no answer from the
// provider (an outage, full download slots) records no verdict: the entry
// is not broken, nothing is handed to the Arr re-grab, and it is marked
// dirty so the next sweep tries again. A complete answer (not cached)
// still leaves it broken and healed through the Arr as before.
func TestSweepReinsertOutageLeavesTheFileForTheNextSweep(t *testing.T) {
	for _, tc := range []struct {
		name       string
		submitErr  error
		statusErr  error
		wantBroken bool
	}{
		{"submit 503", errors.New("realdebrid API error: Status: 503"), nil, false},
		{"slots full", customerror.TooManyActiveDownloadsError, nil, false},
		{"status poll 503", nil, customerror.NewProviderTransientError(errors.New("Status: 503")), false},
		{"not cached", nil, customerror.TorrentNotCachedError, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &reinsertProvider{submitErr: tc.submitErr, statusErr: tc.statusErr}
			m, repair := newReinsertManager(t, p, 1, false)
			const name = "release-0"
			file := name + ".mkv"
			hash := reinsertHash(0)
			if err := m.storage.SaveEntryHealth(&storage.EntryHealth{EntryName: name, Status: storage.HealthHealthy}); err != nil {
				t.Fatal(err)
			}
			repair.probeFileFn = func(_ context.Context, _ *candidate, n string, _ RepairRunOptions, _ bool) fileResult {
				return fileResult{name: n, infoHash: hash, protocol: config.ProtocolTorrent, broken: true, reason: "hoster_unavailable"}
			}
			candidates := map[string]*candidate{name: {name: name, item: &storage.EntryItem{
				Name:  name,
				Files: map[string]*storage.File{file: {Name: file, InfoHash: hash}},
			}}}
			run := &storage.RepairRun{ID: "outage-run"}
			if err := repair.probeAndHealCandidates(context.Background(), run, candidates, []string{name}, newHealCache(), RepairRunOptions{}, true, &supersessionContext{}); err != nil {
				t.Fatalf("probeAndHealCandidates: %v", err)
			}
			if p.submits.Load() != 1 {
				t.Fatalf("re-insert submits = %d, want 1", p.submits.Load())
			}
			h, _ := m.storage.GetEntryHealth(name)
			if h == nil {
				t.Fatal("no health saved")
			}
			if tc.wantBroken {
				if h.Status != storage.HealthBroken || !run.WasHealed(name) {
					t.Errorf("control: status %s healed %v, want broken and handed to the heal", h.Status, run.WasHealed(name))
				}
				return
			}
			if h.Status == storage.HealthBroken || len(h.BrokenFiles) != 0 {
				t.Errorf("status %s with %d broken files, want no broken verdict", h.Status, len(h.BrokenFiles))
			}
			if run.WasHealed(name) || run.Stats.Broken != 0 {
				t.Errorf("handed to the Arr heal (healed %v, broken %d)", run.WasHealed(name), run.Stats.Broken)
			}
			if !h.Dirty || h.DirtyReason != "the provider did not answer the re-insert" {
				t.Errorf("dirty = %v (%q), want dirty for the next sweep", h.Dirty, h.DirtyReason)
			}
			if !h.NextCheckDueAt.Equal(h.LastCheckedAt) {
				t.Errorf("next check %v, want due at once (%v)", h.NextCheckDueAt, h.LastCheckedAt)
			}
			if e, _ := m.storage.Get(hash); e == nil || e.Bad {
				t.Error("entry marked bad by an outage")
			}
		})
	}
}

// The daily retry re-inserts a Bad entry once: a success clears Bad, even
// though the attempts that made it Bad left a failure mark for the debrid;
// a failure, complete or not, leaves it Bad.
func TestRetryBadEntriesClearsBadOnlyOnSuccess(t *testing.T) {
	for _, tc := range []struct {
		name      string
		submitErr error
		statusErr error
		wantBad   bool
	}{
		{"re-inserted", nil, nil, false},
		{"not cached", nil, customerror.TorrentNotCachedError, true},
		{"outage", errors.New("realdebrid API error: Status: 503"), nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &reinsertProvider{submitErr: tc.submitErr, statusErr: tc.statusErr}
			m, _ := newReinsertManager(t, p, 1, true)
			hash := reinsertHash(0)
			m.fixer.failedToReinsert.Store(hash, struct{}{})
			m.fixer.failedToReinsert.Store(hash+":rd", struct{}{})

			cleared := m.retryBadEntries(t.Context(), badEntryRetryLimit)
			if p.submits.Load() != 1 {
				t.Errorf("submits = %d, want 1", p.submits.Load())
			}
			e, err := m.storage.Get(hash)
			if err != nil {
				t.Fatal(err)
			}
			if e.Bad != tc.wantBad {
				t.Errorf("saved Bad = %v, want %v", e.Bad, tc.wantBad)
			}
			if want := map[bool]int{false: 1, true: 0}[tc.wantBad]; cleared != want {
				t.Errorf("cleared = %d, want %d", cleared, want)
			}
		})
	}
}

// One run tries at most limit entries, and none during the post-restore
// hold.
func TestRetryBadEntriesBoundedAndHeld(t *testing.T) {
	p := &reinsertProvider{statusErr: customerror.TorrentNotCachedError}
	m, _ := newReinsertManager(t, p, 5, true)
	if got := m.retryBadEntries(t.Context(), 2); got != 0 || p.submits.Load() != 2 {
		t.Errorf("cleared %d with %d submits, want 0 with 2", got, p.submits.Load())
	}

	hold := filepath.Join(config.GetMainPath(), backup.PostRestoreHoldFile)
	if err := os.WriteFile(hold, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	p.statusErr = nil
	p.submits.Store(0)
	if got := m.retryBadEntries(t.Context(), 2); got != 0 || p.submits.Load() != 0 {
		t.Errorf("under the hold: cleared %d with %d submits, want none", got, p.submits.Load())
	}
}
