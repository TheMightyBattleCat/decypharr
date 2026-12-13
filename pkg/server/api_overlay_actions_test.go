package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/backup/backuptest"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// "Clear history" on the PAR2 repair page deletes every stored repair
// attempt and nothing else; when the safety snapshot refuses, it answers 409
// and every attempt is still there.
func TestClearPar2RepairHistory(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused=%v", refused), func(t *testing.T) {
			config.Reset()
			config.SetConfigPath(t.TempDir())
			t.Cleanup(config.Reset)
			mgr := newTestManager(t)
			fake := backuptest.NewService()
			if refused {
				fake.PreActionFn = func(context.Context, string) (string, error) {
					return "", fmt.Errorf("%w: disk full", backup.ErrPreActionRefused)
				}
			}
			mgr.SetBackup(fake)
			st := mgr.Storage()
			for i, id := range []string{"attempt-1", "attempt-2"} {
				if err := st.SavePar2RepairAttempt(&storage.Par2RepairAttempt{
					ID: id, EntryName: "Some.Release", NzbID: "nzb-" + id,
					StartedAt: time.Now().Add(-time.Duration(i) * time.Minute),
					Outcome:   storage.Par2RepairOutcomeFailed,
				}); err != nil {
					t.Fatal(err)
				}
			}
			// Records the clear must leave alone: a sweep run and a health row.
			if err := st.SaveRepairRun(&storage.RepairRun{ID: "run-1", StartedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
			if err := st.SaveEntryHealth(&storage.EntryHealth{EntryName: "Other.Release", Status: storage.HealthBroken, BrokenFiles: []storage.BrokenFile{{}}}); err != nil {
				t.Fatal(err)
			}

			rec := httptest.NewRecorder()
			(&Server{manager: mgr}).handleClearPar2RepairHistory(rec, httptest.NewRequest(http.MethodDelete, "/api/overlay/repair-history", nil))

			if got := fake.PreActions(); !slices.Equal(got, []string{backup.ActionClearPar2History}) {
				t.Errorf("pre-actions = %v, want [%s]", got, backup.ActionClearPar2History)
			}
			attempts, err := st.ListPar2RepairAttempts()
			if err != nil {
				t.Fatal(err)
			}
			if refused {
				if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "safety snapshot") {
					t.Errorf("refused = %d %q, want 409 naming the safety snapshot", rec.Code, rec.Body.String())
				}
				if len(attempts) != 2 {
					t.Errorf("refused clear left %d attempts, want 2", len(attempts))
				}
			} else {
				if rec.Code != http.StatusOK {
					t.Errorf("clear = %d %q, want 200", rec.Code, rec.Body.String())
				}
				if len(attempts) != 0 {
					t.Errorf("clear left %d attempts, want 0", len(attempts))
				}
			}
			if runs, err := st.ListRepairRuns(); err != nil || len(runs) != 1 {
				t.Errorf("repair runs after the clear: %d, %v; want the one run kept", len(runs), err)
			}
			if h, err := st.GetEntryHealth("Other.Release"); err != nil || h == nil || h.Status != storage.HealthBroken {
				t.Errorf("health row after the clear: %+v, %v; want it kept", h, err)
			}
		})
	}
}

// repairNowRelease stores one NZB entry whose record keeps its PAR2 refs,
// so a manual pass is structurally possible; dead adds one recorded-dead
// segment to its file.
func repairNowRelease(t *testing.T, mgr *manager.Manager, id string, dead bool) (name, file string) {
	t.Helper()
	name, file = "Repair.Now."+id, "Repair.Now."+id+".mkv"
	seg := storage.Par2SegmentRef{MessageID: id + "-seg@test", Bytes: 1000}
	nzb := &storage.NZB{
		ID: id, Name: name, TotalSize: 1000,
		Files: []storage.NZBFile{{NzbID: id, Name: file, Size: 1000, Segments: []storage.NZBSegment{
			{Number: 1, MessageID: seg.MessageID, Bytes: 1000, EndOffset: 1000},
		}}},
		Par2Source: []storage.PostedFileRef{{Name: file, Size: 1000, Segments: []storage.Par2SegmentRef{seg}}},
		Par2Files: []storage.Par2FileRef{{Name: name + ".par2", Size: 100, Segments: []storage.Par2SegmentRef{
			{MessageID: id + "-par2@test", Bytes: 100},
		}}},
	}
	if err := mgr.Usenet().AddNZBForTest(nzb); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Storage().AddOrUpdate(&storage.Entry{
		InfoHash: id, Name: name, Protocol: config.ProtocolNZB, CreatedAt: time.Now(),
		Files:     map[string]*storage.File{file: {Name: file, Size: 1000, InfoHash: id, AddedOn: time.Now()}},
		Providers: map[string]*storage.ProviderEntry{},
	}); err != nil {
		t.Fatal(err)
	}
	if dead {
		if err := mgr.Usenet().RecordOverlayDead(id, file, 0, seg.MessageID, seg.Bytes); err != nil {
			t.Fatal(err)
		}
	}
	return name, file
}

// "Repair now" on a damaged file's row starts a PAR2 pass for that entry
// alone; a row with no recorded damage is answered "unavailable" and starts
// nothing; an unknown row is a 404.
func TestOverlayRepairNow(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	// A provider nobody answers on: the pass fails at its first fetch.
	config.Get().Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1, Priority: 1}},
		MaxConnections: 1,
	}
	mgr := newTestManager(t)
	if mgr.Usenet() == nil || mgr.Par2Repair() == nil {
		t.Fatal("setup: no usenet client or PAR2 worker")
	}
	p := mgr.Par2Repair()
	damagedName, damagedFile := repairNowRelease(t, mgr, "rn-damaged", true)
	cleanName, cleanFile := repairNowRelease(t, mgr, "rn-clean", false)
	otherName, otherFile := repairNowRelease(t, mgr, "rn-other", true)

	s := &Server{manager: mgr}
	post := func(entry, file, nzbID string) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(map[string]string{"entry": entry, "file": file, "nzb_id": nzbID})
		rec := httptest.NewRecorder()
		s.handleOverlayRepairNow(rec, httptest.NewRequest(http.MethodPost, "/api/overlay/repair-now", bytes.NewReader(raw)))
		return rec
	}
	settled := func(id string) bool { return !p.IsRunning(id) && !p.IsQueued(id) }
	waitSettled := func(id string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for !settled(id) {
			if time.Now().After(deadline) {
				t.Fatalf("pass for %s did not end", id)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	attemptsFor := func(id string) int {
		t.Helper()
		all, err := mgr.Storage().ListPar2RepairAttempts()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, a := range all {
			if a.NzbID == id {
				n++
			}
		}
		return n
	}

	// Refusals first, so nothing a pass does can be mistaken for theirs.
	if rec := post("No.Such.Release", "x.mkv", ""); rec.Code != http.StatusNotFound {
		t.Errorf("unknown row = %d %q, want 404", rec.Code, rec.Body.String())
	}
	rec := post(cleanName, cleanFile, "rn-clean")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"unavailable"`) || !strings.Contains(rec.Body.String(), "no damage pending repair") {
		t.Errorf("undamaged row = %d %q, want 200 unavailable naming no damage", rec.Code, rec.Body.String())
	}
	if !settled("rn-clean") || attemptsFor("rn-clean") != 0 {
		t.Errorf("undamaged row started a pass: running=%v queued=%v attempts=%d", p.IsRunning("rn-clean"), p.IsQueued("rn-clean"), attemptsFor("rn-clean"))
	}

	rec = post(damagedName, damagedFile, "rn-damaged")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"queued"`) {
		t.Fatalf("damaged row = %d %q, want 200 queued", rec.Code, rec.Body.String())
	}
	waitSettled("rn-damaged")
	if n := attemptsFor("rn-damaged"); n != 1 {
		t.Errorf("damaged row: %d repair attempts recorded, want the one pass", n)
	}
	// The pass touched only its own entry.
	if !settled("rn-other") || attemptsFor("rn-other") != 0 {
		t.Errorf("another damaged entry got a pass: attempts=%d", attemptsFor("rn-other"))
	}
	pending, err := mgr.Usenet().OverlayPendingRepair("rn-other")
	if err != nil || len(pending[otherFile]) != 1 {
		t.Errorf("other entry's recorded damage after the pass: %v, %v; want its one dead segment", pending, err)
	}
	if _, err := mgr.GetEntryByName(otherName, otherFile); err != nil {
		t.Errorf("other entry gone after the pass: %v", err)
	}
}
