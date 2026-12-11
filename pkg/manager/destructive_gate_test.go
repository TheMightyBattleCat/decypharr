package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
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

// gateMode puts m under one leg of the site table: the post-restore hold on
// or off, and Auto-repair on or off (check-only). Call it after any helper
// that moves the config path. It returns m's log.
func gateMode(t *testing.T, m *Manager, hold, autoRepair bool) *bytes.Buffer {
	t.Helper()
	holdOn(t, hold)
	cfg := config.Get()
	old := cfg.Repair.AutoRepair
	cfg.Repair.AutoRepair = autoRepair
	t.Cleanup(func() { cfg.Repair.AutoRepair = old })
	if m.PostRestoreHold() != hold || config.Get().Repair.AutoRepair != autoRepair {
		t.Fatalf("setup: hold %v auto-repair %v, want %v %v", m.PostRestoreHold(), config.Get().Repair.AutoRepair, hold, autoRepair)
	}
	return gateLogs(m)
}

// repairEnabled turns the repair service on for one test: the automatic
// repair reads it with Auto-repair (gateMode sets only the latter).
func repairEnabled(t *testing.T) {
	t.Helper()
	cfg := config.Get()
	old := cfg.Repair.Enabled
	cfg.Repair.Enabled = true
	t.Cleanup(func() { cfg.Repair.Enabled = old })
}

// gateSiteLine is gateLine narrowed to one file: both sweep heal sites log
// as "sweep heal", and only the regrab check names the file.
func gateSiteLine(t *testing.T, buf *bytes.Buffer, action, file string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		got, _ := rec["file"].(string)
		if rec["action"] == action && got == file && strings.HasPrefix(rec["message"].(string), "Destructive action held back") {
			return rec
		}
	}
	return nil
}

// regrabAttempts counts the attempts g recorded for identity.
func regrabAttempts(g *regrabGuard, identity string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if rec := g.records[identity]; rec != nil {
		return len(rec.attempts)
	}
	return 0
}

// Every site wired to the gate, under three legs. Under the post-restore
// hold each one holds back and the gate logs the line naming it. With
// Auto-repair off (check-only), the sweep heal's own check and the
// automatic repair (playback and pre-cache damage) hold back: a user's
// press, the mirror of an Arr's delete, the clean-ups and the playback
// repair its callers have already settled all get past the gate. With Auto-repair on and no hold, every site gets past
// the gate too; webhook teardown, stale NZB cleanup and automatic repair
// only as far as their fixtures allow (no match, an empty request, no
// entry), the others act. The sweep heal's regrab check records no attempt
// under the hold.
func TestDestructiveGateSites(t *testing.T) {
	ctx := context.Background()
	const healName = "Film.2021.1080p.WEB.H264-GRP"

	sites := []struct {
		name   string
		action string // the gate line's action
		file   string // the gate line's file, "" when the site names none
		// followsCheckOnly: the site holds back when Auto-repair is off.
		followsCheckOnly bool
		// run builds the site's fixture, calls mode on its Manager before
		// acting, runs the path once and reports whether it held back.
		run func(t *testing.T, mode func(*Manager)) bool
	}{
		{name: "webhook teardown", action: "webhook teardown", file: "x.mkv",
			run: func(t *testing.T, mode func(*Manager)) bool {
				m, _ := newTestManagerForReapVerdict(t)
				mode(m)
				action, _, _ := m.HandleArrWebhookCleanup(ArrWebhookEvent{DownloadID: "abc", FileName: "x.mkv"})
				return action == "held"
			}},
		{name: "stale NZB cleanup", action: "stale NZB cleanup",
			run: func(t *testing.T, mode func(*Manager)) bool {
				m, _ := newTestManagerForReapVerdict(t)
				mode(m)
				r := &Repair{manager: m, logger: zerolog.Nop(), parentCtx: ctx}
				// No ids: past the gate it fails on the empty request.
				_, err := r.CleanupStaleNZBs(ctx, nil, nil)
				if err == nil {
					t.Fatal("an empty clean-up request returned no error")
				}
				return strings.Contains(err.Error(), "post-restore hold")
			}},
		{name: "overlay reap", action: "overlay reap", file: "f.mkv",
			run: func(t *testing.T, mode func(*Manager)) bool {
				m, _ := newTestManagerForReap(t)
				mode(m)
				res, err := m.ReapOverlay("gone-hash", "f.mkv", true)
				if err != nil {
					t.Fatalf("ReapOverlay: %v", err)
				}
				return res.Mode == ReapModeHeld
			}},
		{name: "Plex reap", action: "Plex reap",
			run: func(t *testing.T, mode func(*Manager)) bool {
				config.SetConfigPath(t.TempDir())
				m, err := New()
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				t.Cleanup(func() { _ = m.Stop() })
				mode(m)
				if m.plexReaper == nil || m.plexReaper.hold == nil {
					t.Fatal("the Plex reaper has no hold hook")
				}
				return m.plexReaper.hold()
			}},
		{name: "deferred delete", action: "deferred delete", file: "",
			run: func(t *testing.T, mode func(*Manager)) bool {
				m, strg := newTestManagerForReapVerdict(t)
				m.activeStreams = xsync.NewMap[string, *ActiveStream]()
				mode(m)
				e := &storage.Entry{InfoHash: "old", Name: "Show.S01E01", Protocol: config.ProtocolTorrent,
					Files: map[string]*storage.File{"e.mkv": {Name: "e.mkv", InfoHash: "old", Size: 1, AddedOn: time.Now()}}}
				if err := strg.AddOrUpdate(e); err != nil {
					t.Fatal(err)
				}
				if err := strg.SavePendingDelete(&storage.PendingDelete{InfoHash: "old", Name: e.Name, Since: time.Now()}); err != nil {
					t.Fatal(err)
				}
				deleted := false
				r := &Repair{manager: m, logger: zerolog.Nop(), parentCtx: ctx,
					deleteEntryFn: func(string) error { deleted = true; return nil }}
				r.resumeIdleDeletes()
				return !deleted
			}},
		{name: "superseded delete in Fix", action: "superseded delete",
			run: func(t *testing.T, mode func(*Manager)) bool {
				l := newSupersededLib(t, true)
				mode(l.repair.manager)
				if _, err := l.repair.FixBroken(ctx, []string{l.super.GetFolder()}); err != nil {
					t.Fatalf("FixBroken: %v", err)
				}
				return l.superPresent(t)
			}},
		{name: "superseded delete in Clear replaced", action: "superseded delete",
			run: func(t *testing.T, mode func(*Manager)) bool {
				l := newSupersededLib(t, true)
				mode(l.repair.manager)
				if _, err := l.repair.ClearSuperseded(ctx); err != nil {
					t.Fatalf("ClearSuperseded: %v", err)
				}
				return l.superPresent(t)
			}},
		{name: "superseded delete in Recheck with fix", action: "superseded delete", file: "",
			run: func(t *testing.T, mode func(*Manager)) bool {
				l := newSupersededLib(t, true)
				mode(l.repair.manager)
				if _, err := l.repair.RecheckEntry(ctx, l.super.GetFolder(), true); err != nil {
					t.Fatalf("RecheckEntry: %v", err)
				}
				return l.superPresent(t)
			}},
		{name: "sweep heal", action: "sweep heal", followsCheckOnly: true,
			run: func(t *testing.T, mode func(*Manager)) bool {
				m, _ := newTestManagerForReapVerdict(t)
				mode(m)
				r := &Repair{manager: m, logger: zerolog.Nop(), parentCtx: ctx}
				// A scheduled sweep: Auto-repair on when it started, and it
				// follows the setting.
				follows := context.WithValue(ctx, autoRepairFollowsConfigKey{}, true)
				return !r.autoRepairStillOn(follows, true)
			}},
		{name: "sweep heal regrab check", action: "sweep heal", file: "film.mkv",
			run: func(t *testing.T, mode func(*Manager)) bool {
				fake := &fakeRadarr{byDownload: map[string][]arr.HistoryRecord{"nzb-1": {{ID: 5, DownloadID: "nzb-1", MovieID: 7}}}}
				srv := httptest.NewServer(fake)
				t.Cleanup(srv.Close)
				r := newTestRepairWithRealDebrid(t)
				r.manager.arr.AddOrUpdate(arr.New("radarr", srv.URL, "token", false, nil, "", ""))
				mode(r.manager)
				bf := storage.BrokenFile{FileName: "film.mkv", Reason: "usenet_segment_missing", ArrName: "radarr", MediaID: 7, ArrFileID: 101, InfoHash: "nzb-1"}
				h := &storage.EntryHealth{EntryName: healName, Status: storage.HealthBroken, FileCount: 2, BrokenCount: 1, BrokenFiles: []storage.BrokenFile{bf}}
				r.healBrokenEntryGuarded(ctx, &storage.RepairRun{}, &sync.Mutex{}, healName, h, false)
				fake.mu.Lock()
				var writes []string
				for _, c := range fake.calls {
					if !strings.HasPrefix(c, "GET ") {
						writes = append(writes, c)
					}
				}
				fake.mu.Unlock()
				// An attempt counts exactly when the heal goes on to the Arr.
				// Its callers settle check-only before they call it, so it
				// acts in that leg too.
				attempts := regrabAttempts(r.regrabGuard, regrabIdentityKey("radarr", 7, 0, healName))
				if (attempts == 0) != (len(writes) == 0) {
					t.Fatalf("%d attempt(s) recorded, Arr writes %v", attempts, writes)
				}
				return attempts == 0
			}},
		{name: "automatic repair", action: "automatic repair", file: "f.mkv", followsCheckOnly: true,
			run: func(t *testing.T, mode func(*Manager)) bool {
				r := newTestRepairWithRealDebrid(t)
				repairEnabled(t)
				mode(r.manager)
				out, _ := r.handleAutoDamage(ctx, RepairSourcePlayback, "e", "f.mkv", 0)
				return out.reason == gateRefusedHold || out.reason == gateRefusedCheckOnly
			}},
		// Damage a next-episode pre-cache burst found, with no usable PAR2:
		// past the gate it deletes, blocklists and re-searches. Nothing
		// before it reads Auto-repair, so the gate settles check-only.
		{name: "pre-cache repair", action: "automatic repair", file: "Next.Movie.2026.mkv", followsCheckOnly: true,
			run: func(t *testing.T, mode func(*Manager)) bool {
				const file = "Next.Movie.2026.mkv"
				r := newTestRepairWithRealDebrid(t)
				e := torrentEntry("hash-next", "Next.Movie.2026", "torbox", "torbox")
				addEntries(t, r, e)
				rad, url := newRecordingRadarr(t, e, file)
				r.manager.arr.AddOrUpdate(arr.New("radarr", url, "key", false, nil, "", ""))
				repairEnabled(t)
				mode(r.manager)
				out, err := r.HandlePrecacheDamage(ctx, e.GetFolder(), file)
				if err != nil {
					t.Fatalf("HandlePrecacheDamage: %v", err)
				}
				var writes []string
				for _, c := range rad.seen() {
					if !strings.HasPrefix(c, "GET ") {
						writes = append(writes, c)
					}
				}
				attempts := regrabAttempts(r.regrabGuard, regrabIdentityKey("radarr", 1, 0, e.GetFolder()))
				if out.acted != (len(writes) > 0) || out.acted != (attempts == 1) {
					t.Fatalf("outcome %+v, %d attempt(s) recorded, Arr writes %v", out, attempts, writes)
				}
				if !out.acted && out.reason != gateRefusedHold && out.reason != gateRefusedCheckOnly {
					t.Fatalf("held back by %q, want the hold or check-only", out.reason)
				}
				return !out.acted
			}},
		// The automatic re-grab every caller ends in, the PAR2 terminal
		// re-grab included (it is not gated before it gets here). Its
		// callers settle Auto-repair themselves, so it acts in check-only.
		{name: "playback repair", action: "playback repair", file: "Gone.Movie.2026.mkv",
			run: func(t *testing.T, mode func(*Manager)) bool {
				const file = "Gone.Movie.2026.mkv"
				r := newTestRepairWithRealDebrid(t)
				e := torrentEntry("hash-gone", "Gone.Movie.2026", "torbox", "torbox")
				addEntries(t, r, e)
				rad, url := newRecordingRadarr(t, e, file)
				r.manager.arr.AddOrUpdate(arr.New("radarr", url, "key", false, nil, "", ""))
				mode(r.manager)
				acted, reason, err := r.repairPlaybackFileNow(ctx, e.GetFolder(), file, true, false)
				if err != nil {
					t.Fatalf("repairPlaybackFileNow: %v", err)
				}
				var writes []string
				for _, c := range rad.seen() {
					if !strings.HasPrefix(c, "GET ") {
						writes = append(writes, c)
					}
				}
				attempts := regrabAttempts(r.regrabGuard, regrabIdentityKey("radarr", 1, 0, e.GetFolder()))
				if acted != (len(writes) > 0) || acted != (attempts == 1) {
					t.Fatalf("acted=%v reason=%q, %d attempt(s) recorded, Arr writes %v", acted, reason, attempts, writes)
				}
				if !acted && reason != gateRefusedHold {
					t.Fatalf("held back by %q, want %q", reason, gateRefusedHold)
				}
				return !acted
			}},
	}

	legs := []struct {
		name             string
		hold, autoRepair bool
	}{
		{"hold", true, true},
		{"check-only", false, false},
		{"control", false, true},
	}
	for _, site := range sites {
		for _, leg := range legs {
			t.Run(site.name+"/"+leg.name, func(t *testing.T) {
				var buf *bytes.Buffer
				held := site.run(t, func(m *Manager) { buf = gateMode(t, m, leg.hold, leg.autoRepair) })
				if buf == nil {
					t.Fatal("the site never set its mode")
				}
				want := leg.hold || (!leg.autoRepair && site.followsCheckOnly)
				if held != want {
					t.Fatalf("held back = %v, want %v; log:\n%s", held, want, buf)
				}
				rec := gateSiteLine(t, buf, site.action, site.file)
				switch {
				case leg.hold && rec == nil:
					t.Fatalf("no gate line for %q; log:\n%s", site.action, buf)
				case leg.hold && rec["refused_by"] != gateRefusedHold:
					t.Fatalf("refused_by %v, want %q", rec["refused_by"], gateRefusedHold)
				case !leg.hold && rec != nil:
					// Check-only is not logged; the guard has room left.
					t.Fatalf("gate line without the hold: %v", rec)
				}
			})
		}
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
