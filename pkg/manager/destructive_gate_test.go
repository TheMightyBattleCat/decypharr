package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// gateLogs sends m's log to a buffer, trace level and up.
func gateLogs(m *Manager) *bytes.Buffer {
	var buf bytes.Buffer
	m.logger = zerolog.New(&buf).Level(zerolog.TraceLevel)
	return &buf
}

// gateLine returns the gate's log line for action, or nil.
func gateLine(t *testing.T, buf *bytes.Buffer, action string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if rec["action"] == action && strings.HasPrefix(rec["message"].(string), "Destructive action held back") {
			return rec
		}
	}
	return nil
}

// The checks run hold, then check-only, then the regrab guard: a refusal by
// the first two never records a re-grab attempt, and check-only holds back
// only an action that asks for it.
func TestDestructiveGateOrder(t *testing.T) {
	m := &Manager{}
	g := newRegrabGuard()
	regrab := &regrabRequest{guard: g, identity: "arr:radarr:7:0"} // no release name: every call counts
	recorded := func() int {
		if rec := g.records[regrab.identity]; rec != nil {
			return len(rec.attempts)
		}
		return 0
	}

	holdOn(t, true)
	v := m.destructiveGate(destructiveRequest{action: "a", checkOnly: true, autoRepair: false, regrab: regrab})
	if v.refusedBy != gateRefusedHold || recorded() != 0 {
		t.Fatalf("hold on: refused by %q, %d attempt(s) recorded", v.refusedBy, recorded())
	}

	holdOn(t, false)
	v = m.destructiveGate(destructiveRequest{action: "a", checkOnly: true, autoRepair: false, regrab: regrab})
	if v.refusedBy != gateRefusedCheckOnly || recorded() != 0 {
		t.Fatalf("check-only: refused by %q, %d attempt(s) recorded", v.refusedBy, recorded())
	}
	if v := m.destructiveGate(destructiveRequest{action: "a", autoRepair: false}); !v.allowed() {
		t.Fatalf("an action that does not follow check-only was refused by %q", v.refusedBy)
	}

	for i := 0; i < regrabGuardMaxAttempts; i++ {
		if v := m.destructiveGate(destructiveRequest{action: "a", checkOnly: true, autoRepair: true, regrab: regrab}); !v.allowed() {
			t.Fatalf("attempt %d refused by %q", i+1, v.refusedBy)
		}
	}
	v = m.destructiveGate(destructiveRequest{action: "a", checkOnly: true, autoRepair: true, regrab: regrab})
	if v.refusedBy != gateRefusedRegrab || !v.firstTrip || v.reason == "" {
		t.Fatalf("guard: %+v", v)
	}
	v = m.destructiveGate(destructiveRequest{action: "a", regrab: regrab})
	if v.refusedBy != gateRefusedRegrab || v.firstTrip {
		t.Fatalf("guard after the trip: %+v", v)
	}
}

// Every wired path refuses under the post-restore hold through the gate, so
// each one logs the same line naming itself and the check that held it.
func TestDestructivePathsUnderTheHoldLogTheGate(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		action string
		run    func(m *Manager, r *Repair) bool // true when the path held back
	}{
		{"webhook teardown", func(m *Manager, _ *Repair) bool {
			action, _, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: "abc", FileName: "x.mkv"})
			return action == "held"
		}},
		{"stale NZB cleanup", func(_ *Manager, r *Repair) bool {
			_, err := r.CleanupStaleNZBs(ctx, []string{"e1"}, nil)
			return err != nil && strings.Contains(err.Error(), "post-restore hold")
		}},
		{"overlay reap", func(m *Manager, _ *Repair) bool {
			res, err := m.ReapOverlay("gone-hash", "f.mkv", true)
			return err == nil && res.Mode == ReapModeHeld
		}},
		{"automatic repair", func(_ *Manager, r *Repair) bool {
			out, err := r.handleAutoDamage(ctx, RepairSourcePlayback, "e", "f.mkv", 0)
			return err == nil && !out.acted && out.reason == "post-restore hold"
		}},
		{"sweep heal", func(_ *Manager, r *Repair) bool {
			return !r.autoRepairStillOn(ctx, true)
		}},
		{"deferred delete", func(m *Manager, r *Repair) bool {
			if err := m.storage.SavePendingDelete(&storage.PendingDelete{InfoHash: "old", Name: "E", Since: time.Now()}); err != nil {
				t.Fatal(err)
			}
			r.resumeIdleDeletes()
			n := 0
			_ = m.storage.ForEachPendingDelete(func(*storage.PendingDelete) { n++ })
			return n == 1
		}},
	}
	for _, tc := range cases {
		t.Run(tc.action, func(t *testing.T) {
			m, _ := newTestManagerForReapVerdict(t)
			holdOn(t, true) // after the helper, which moves the config path
			m.activeStreams = xsync.NewMap[string, *ActiveStream]()
			buf := gateLogs(m)
			r := &Repair{manager: m, logger: zerolog.Nop(), parentCtx: ctx}
			if !tc.run(m, r) {
				t.Fatal("the path acted under the hold")
			}
			rec := gateLine(t, buf, tc.action)
			if rec == nil {
				t.Fatalf("no gate log line for %q; log:\n%s", tc.action, buf)
			}
			if rec["refused_by"] != gateRefusedHold {
				t.Fatalf("refused_by %v, want %q", rec["refused_by"], gateRefusedHold)
			}
		})
	}
}

// The scheduled sweep's heal consults the regrab guard through the gate: a
// trip is logged by the gate and still marks the entry for manual action.
func TestSweepHealRegrabTripGoesThroughTheGate(t *testing.T) {
	const name = "Film.2021.1080p.WEB.H264-GRP"
	m, _ := newTestManagerForReap(t)
	r := NewRepair(m)
	identity := regrabIdentityKey("radarr", 7, 0, name)
	for i := 0; i < regrabGuardMaxAttempts; i++ {
		if ok, _, _ := r.regrabGuard.checkAndRecord(identity, ""); !ok {
			t.Fatalf("attempt %d refused", i+1)
		}
	}
	buf := gateLogs(m)
	bf := storage.BrokenFile{FileName: "film.mkv", Reason: "missing segments", ArrName: "radarr", MediaID: 7, InfoHash: "nzb-1"}
	h := &storage.EntryHealth{EntryName: name, Status: storage.HealthBroken, FileCount: 1, BrokenFiles: []storage.BrokenFile{bf}}
	r.healBrokenEntryGuarded(context.Background(), &storage.RepairRun{}, &sync.Mutex{}, name, h, false)

	rec := gateLine(t, buf, "sweep heal")
	if rec == nil {
		t.Fatalf("no gate log line for the trip; log:\n%s", buf)
	}
	if rec["refused_by"] != gateRefusedRegrab || rec["level"] != "warn" || rec["file"] != "film.mkv" {
		t.Fatalf("gate line %v", rec)
	}
	saved, err := m.storage.GetEntryHealth(name)
	if err != nil || saved == nil {
		t.Fatalf("trip not recorded on the entry: %v", err)
	}
}
