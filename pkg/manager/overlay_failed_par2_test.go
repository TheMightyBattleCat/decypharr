package manager

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// failedNotices collects the overlay-failed notifications a callback URL
// receives.
type failedNotices struct {
	mu   sync.Mutex
	msgs []string
}

// waitFor returns the first message naming id, waiting up to 5 s.
func (f *failedNotices) waitFor(t *testing.T, id string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		for _, m := range f.msgs {
			if strings.Contains(m, `"`+id+`"`) {
				f.mu.Unlock()
				return m
			}
		}
		f.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no overlay-failed notification for %s", id)
	return ""
}

// A file whose damage goes past the pad caps (a dead article in its header
// region fails the read rather than padding it) only reaches repair through
// the overlay's failed callback. With repair_on_playback_failure off - the
// default - that route used to stop at the setting, so a PAR2-protected
// release was never repaired until a sweep found it, though a padded read of
// the same article queues a pass at once. The setting gates only the
// re-grab: the release with PAR2 gets its pass under par2_repair_mode, the
// release without PAR2 and the manual mode get none, and nothing calls an
// Arr. The notification says which.
func TestOverlayFailedFileQueuesPar2WithPlaybackFailureSettingOff(t *testing.T) {
	p, repair := newTestPar2Repair(t)
	m := p.manager

	cfg := config.Get()
	old := cfg.Repair
	t.Cleanup(func() { cfg.Repair = old })
	enabled := true
	cfg.Repair.Enabled = true
	cfg.Repair.AutoRepair = true
	cfg.Repair.RepairOnPlaybackFailure = false
	cfg.Repair.Par2Repair = &enabled
	cfg.Repair.Par2RepairMode = config.Par2RepairModeAutoAll

	got := &failedNotices{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var pl notifications.CallbackPayload
		_ = json.NewDecoder(r.Body).Decode(&pl)
		if pl.Event == string(config.EventOverlayFileFailed) {
			got.mu.Lock()
			got.msgs = append(got.msgs, pl.Message)
			got.mu.Unlock()
		}
	}))
	t.Cleanup(srv.Close)
	m.Notifications = notifications.New(&config.Notifications{Enabled: true, CallbackURL: srv.URL}, repair.logger)

	addBackfillableNZBs(t, p, "withpar2", "manualmode")
	u := withNZBStorage(t, p)
	if err := u.AddNZBForTest(&storage.NZB{
		ID: "nopar2", Name: "nopar2",
		Par2Source: []storage.PostedFileRef{{Name: "e.mkv", Size: 1 << 20}},
	}); err != nil {
		t.Fatalf("AddNZBForTest: %v", err)
	}
	// No stream is tracked: repairStreamedFailure returns before it reads the
	// config this test changes, and the pass must not depend on one (a
	// failed background read gets it too, as a padded one does). Each
	// notification is sent once the PAR2 decision is made, so waiting for it
	// orders the checks below.

	m.notifyOverlayFileFailed("withpar2", "e.mkv")
	msg := got.waitFor(t, "withpar2")
	if !p.handledByUrgent("withpar2") {
		t.Error("a failed file in a release with PAR2 queued no PAR2 pass with repair_on_playback_failure off")
	}
	if !strings.Contains(msg, "PAR2 repair is queued") || strings.Contains(msg, "re-grab") {
		t.Errorf("notification for the PAR2 release = %q, want it to say a PAR2 repair is queued", msg)
	}

	m.notifyOverlayFileFailed("nopar2", "e.mkv")
	msg = got.waitFor(t, "nopar2")
	if p.handledByUrgent("nopar2") {
		t.Error("a release without PAR2 data got a PAR2 pass")
	}
	if _, _, exists := repair.handlers.State("nopar2"); exists {
		t.Error("a release without PAR2 data was claimed in the handler registry")
	}
	if !strings.Contains(msg, "needs re-grab") {
		t.Errorf("notification for the release without PAR2 = %q, want it to say it needs a re-grab", msg)
	}

	cfg.Repair.Par2RepairMode = config.Par2RepairModeManual
	m.notifyOverlayFileFailed("manualmode", "e.mkv")
	msg = got.waitFor(t, "manualmode")
	if p.handledByUrgent("manualmode") {
		t.Error("par2_repair_mode manual queued an automatic PAR2 pass")
	}
	if !strings.Contains(msg, "needs re-grab") {
		t.Errorf("notification in manual mode = %q, want it to say it needs a re-grab", msg)
	}
}
