package manager

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// answerProvider answers a re-insert with the errors it is given.
type answerProvider struct {
	debrid.Client
	name      string
	submitErr error
	statusErr error
	deletes   int
}

func (c *answerProvider) Config() config.Debrid {
	return config.Debrid{Name: c.name, Provider: "realdebrid"}
}
func (c *answerProvider) SubmitMagnet(t *types.Torrent) (*types.Torrent, error) {
	if c.submitErr != nil {
		return nil, c.submitErr
	}
	t.Id = "new-" + c.name
	t.Debrid = c.name
	return t, nil
}
func (c *answerProvider) CheckStatus(_ context.Context, t *types.Torrent) (*types.Torrent, error) {
	return t, c.statusErr
}
func (c *answerProvider) DeleteTorrent(string) error { c.deletes++; return nil }

const outageHash = "0123456789012345678901234567890123456789"

func newOutageFixer(t *testing.T, providers ...*answerProvider) (*Fixer, *storage.Storage, *storage.Entry) {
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
	fixer := NewFixer(m)
	fixer.providerOrder = nil
	for _, p := range providers {
		m.clients.Store(p.name, p)
		fixer.providerOrder = append(fixer.providerOrder, p.name)
	}
	first := providers[0].name
	entry := &storage.Entry{
		InfoHash: outageHash, Name: "release",
		Protocol: config.ProtocolTorrent, ActiveProvider: first,
		Providers: map[string]*storage.ProviderEntry{
			first: {Provider: first, ID: "old", Status: types.TorrentStatusDownloaded},
		},
	}
	if err := store.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	return fixer, store, entry
}

// A provider that cannot answer while the entry is re-added (an outage, a
// rate or slot limit) leaves the entry as it was: not bad, no failure mark,
// and a transient error so the next read tries again. Only a complete
// answer (not cached, blocked) marks a debrid as failed.
func TestFixTorrentOutageNeverMarksTheEntryBad(t *testing.T) {
	outage := errors.New("realdebrid API error: Status: 503")
	for _, tc := range []struct {
		name      string
		submitErr error
		statusErr error
	}{
		{"submit 503", outage, nil},
		{"submit transport error", fmt.Errorf("Post \"https://api\": %w", context.DeadlineExceeded), nil},
		{"submit slots full", customerror.TooManyActiveDownloadsError, nil},
		{"status poll 503", nil, customerror.NewProviderTransientError(outage)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &answerProvider{name: "rd", submitErr: tc.submitErr, statusErr: tc.statusErr}
			fixer, store, entry := newOutageFixer(t, p)
			result, err := fixer.FixTorrent(t.Context(), entry, false)
			if err == nil || result == nil || result.Success {
				t.Fatalf("repair = %#v, error = %v; want a failed repair", result, err)
			}
			if !transientForTest(err) {
				t.Errorf("error %v is not transient", err)
			}
			if entry.Bad {
				t.Error("entry marked bad by an outage")
			}
			if loaded, err := store.Get(outageHash); err != nil || loaded.Bad {
				t.Errorf("saved entry bad = %v (error %v)", loaded != nil && loaded.Bad, err)
			}
			if fixer.IsFailedToReinsert(outageHash, "rd") {
				t.Error("failure mark stored for rd")
			}
			if _, ok := fixer.failedToReinsert.Load(outageHash); ok {
				t.Error("all-failed mark stored")
			}
			if entry.Providers["rd"].ID != "old" {
				t.Error("old placement replaced")
			}
		})
	}
}

// One debrid down and another with a complete "not cached" answer: only
// the second is marked, and the entry is not bad since the first may
// still have it.
func TestFixTorrentMixedOutageAndNotCached(t *testing.T) {
	down := &answerProvider{name: "rd", submitErr: errors.New("realdebrid API error: Status: 502")}
	notCached := &answerProvider{name: "tb", statusErr: customerror.TorrentNotCachedError}
	fixer, _, entry := newOutageFixer(t, down, notCached)
	if _, err := fixer.FixTorrent(t.Context(), entry, false); err == nil || !transientForTest(err) {
		t.Fatalf("error = %v, want transient", err)
	}
	if entry.Bad {
		t.Error("entry marked bad while one debrid was down")
	}
	if fixer.IsFailedToReinsert(outageHash, "rd") {
		t.Error("the debrid that was down is marked failed")
	}
	if !fixer.IsFailedToReinsert(outageHash, "tb") {
		t.Error("the debrid that answered not cached is not marked failed")
	}
	if notCached.deletes != 1 {
		t.Errorf("not-cached copy deletes = %d, want 1", notCached.deletes)
	}
}

// Complete negative answers still fail the entry for good.
func TestFixTorrentCompleteAnswerMarksTheEntryBad(t *testing.T) {
	for _, tc := range []struct {
		name      string
		submitErr error
		statusErr error
	}{
		{"not cached", nil, customerror.TorrentNotCachedError},
		{"blocked", customerror.TorrentBlockedError, nil},
		{"no files", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &answerProvider{name: "rd", submitErr: tc.submitErr, statusErr: tc.statusErr}
			fixer, store, entry := newOutageFixer(t, p)
			if _, err := fixer.FixTorrent(t.Context(), entry, false); err == nil {
				t.Fatal("repair succeeded")
			}
			if loaded, err := store.Get(outageHash); err != nil || !loaded.Bad {
				t.Errorf("saved entry not bad (error %v)", err)
			}
			if !fixer.IsFailedToReinsert(outageHash, "rd") {
				t.Error("no failure mark for rd")
			}
		})
	}
}

func TestResetFailureStateClearsEveryDebridMark(t *testing.T) {
	fixer := &Fixer{failedToReinsert: xsync.NewMap[string, struct{}]()}
	other := "9999999999999999999999999999999999999999"
	for _, k := range []string{outageHash, outageHash + ":rd", outageHash + ":tb", other + ":rd"} {
		fixer.failedToReinsert.Store(k, struct{}{})
	}
	fixer.ResetFailureState(outageHash)
	for _, d := range []string{"rd", "tb"} {
		if fixer.IsFailedToReinsert(outageHash, d) {
			t.Errorf("mark for %s kept", d)
		}
	}
	if _, ok := fixer.failedToReinsert.Load(outageHash); ok {
		t.Error("all-failed mark kept")
	}
	if !fixer.IsFailedToReinsert(other, "rd") {
		t.Error("another torrent's mark cleared")
	}
}

// transientForTest is isTransientReinsertError spelled out, so these tests
// also build against code without it.
func transientForTest(err error) bool {
	return errors.Is(err, customerror.ProviderTransientError) ||
		errors.Is(err, customerror.TooManyActiveDownloadsError) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}
