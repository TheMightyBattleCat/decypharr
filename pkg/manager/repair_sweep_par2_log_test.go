package manager

// The sweep's heal says which PAR2 pass resolved an entry: the cache-only
// warm one, or the cold one that fetched from the news server.

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

const (
	warmResolvedMsg = "Repair: resolved via warm PAR2 pass (cache-only)"
	coldResolvedMsg = "Repair: resolved via cold PAR2 pass (fetched recovery volumes)"
)

// healAndCheckPassLogged runs the sweep's heal on the harness's two damaged
// files and asserts the one "resolved via" line it logs is want.
func healAndCheckPassLogged(t *testing.T, h *p2eHarness, want string) {
	t.Helper()
	h.repair.logger = h.p.logger // the line is the Repair's, not the pass's
	claimAsSweep(t, h)
	health := &storage.EntryHealth{EntryName: "Entry", Status: storage.HealthBroken, FileCount: 3}
	for _, f := range h.fx.posted[:2] {
		health.BrokenFiles = append(health.BrokenFiles, storage.BrokenFile{InfoHash: h.nzbID, FileName: f.name, Reason: "usenet_segment_missing"})
	}
	health.BrokenCount = len(health.BrokenFiles)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var mu sync.Mutex
	h.repair.healBrokenEntry(ctx, &storage.RepairRun{}, &mu, "Entry", health, false)
	h.p.wg.Wait()

	if health.Status != storage.HealthHealthy {
		t.Fatalf("status = %v, broken %v: want the PAR2 pass to have resolved the entry", health.Status, health.BrokenFiles)
	}
	var got []string
	for _, ln := range h.logs.lines() {
		if m, _ := ln["message"].(string); strings.HasPrefix(m, "Repair: resolved via") {
			got = append(got, m)
			if ln["files_fixed"] != float64(2) {
				t.Errorf("files_fixed = %v, want 2", ln["files_fixed"])
			}
		}
	}
	if len(got) != 1 || got[0] != want {
		t.Errorf("resolved lines = %q, want only %q", got, want)
	}
}

func TestSweepHealLogsWarmPar2Pass(t *testing.T) {
	servers, fx := newP2eEnv(t, 1)
	h, _ := warmHarness(t, servers[0], fx, "p2e-log-warm", nil)
	healAndCheckPassLogged(t, h, warmResolvedMsg)
}

// No mount cache, so the warm pass declines and the cold pass repairs.
func TestSweepHealLogsColdPar2Pass(t *testing.T) {
	servers, fx := newP2eEnv(t, 1)
	h := newP2eHarness(t, servers[0], fx, "p2e-log-cold")
	h.recordDead(p2eSeg{fx.posted[0], 1}, p2eSeg{fx.posted[1], 3})
	for _, s := range h.dead {
		h.srv.set(s.file.ids[s.idx], p2eNotFound)
	}
	h.warmup()

	cfg := config.Get()
	oldRepair, oldMode, oldOnSweep := cfg.Repair.Par2Repair, cfg.Repair.Par2RepairMode, cfg.Repair.Par2RepairOnSweep
	t.Cleanup(func() {
		cfg.Repair.Par2Repair, cfg.Repair.Par2RepairMode, cfg.Repair.Par2RepairOnSweep = oldRepair, oldMode, oldOnSweep
	})
	on := true
	cfg.Repair.Par2Repair = &on
	cfg.Repair.Par2RepairMode = config.Par2RepairModeAutoAll
	cfg.Repair.Par2RepairOnSweep = true

	healAndCheckPassLogged(t, h, coldResolvedMsg)
	if !h.logged("par2 warm sweep pass declined; the sweep re-grabs") {
		t.Errorf("the warm pass did not decline: this did not exercise the cold path")
	}
}

// The warm check got through, but a pass that fetched from the news server
// was already running: the heal waits for it, and the line must not say the
// resolution was cache-only.
func TestSweepHealLabelsAJoinedFetchingPassCold(t *testing.T) {
	servers, fx := newP2eEnv(t, 1)
	h, _ := warmHarness(t, servers[0], fx, "p2e-log-joined", nil)

	// A running pass, as the other session's cold pass would leave it.
	h.p.runningMu.Lock()
	h.p.running[h.nzbID] = &runningJob{done: make(chan struct{})}
	h.p.runningMu.Unlock()
	st := h.p.progress.Start(h.nzbID, "Entry")
	st.AddUsenetBytes(1 << 20)
	st.AddPostedFetchBytes(1 << 20)
	st.SetPhase(Par2PhaseCompleted)

	go func() {
		time.Sleep(300 * time.Millisecond)
		for _, s := range h.dead {
			if err := h.u.OverlayWritePatch(h.nzbID, s.file.name, s.idx, s.file.payloads[s.idx]); err != nil {
				t.Errorf("OverlayWritePatch: %v", err)
			}
		}
		h.p.runningMu.Lock()
		delete(h.p.running, h.nzbID)
		h.p.runningMu.Unlock()
	}()

	healAndCheckPassLogged(t, h, coldResolvedMsg)
}

// A merged candidate spans two releases: one repaired by the warm pass, one
// by the cold pass. Each kind logs its own line with its own file count.
func TestApplySweepPar2ResultLogsMergedCandidateWarmAndCold(t *testing.T) {
	const warmHash, coldHash = "nzb-warm", "nzb-cold"
	repair := newTestRepairForFix(t)
	logs := &p2eLogBuf{}
	repair.logger = zerolog.New(logs)

	h := &storage.EntryHealth{
		EntryName: "Merged",
		Status:    storage.HealthBroken,
		FileCount: 5,
		BrokenFiles: []storage.BrokenFile{
			{FileName: "W1.mkv", Reason: "usenet_segment_missing", InfoHash: warmHash},
			{FileName: "C1.mkv", Reason: "usenet_segment_missing", InfoHash: coldHash},
			{FileName: "C2.mkv", Reason: "usenet_segment_missing", InfoHash: coldHash},
		},
	}
	h.BrokenCount = len(h.BrokenFiles)
	pendingAfter := func(string) (map[string][]overlay.DeadSegment, error) {
		return map[string][]overlay.DeadSegment{}, nil
	}
	var mu sync.Mutex
	run := &storage.RepairRun{}
	credited, resolved := repair.applySweepPar2Result(run, &mu, "Merged", h,
		map[string]struct{}{warmHash: {}}, map[string]struct{}{coldHash: {}}, pendingAfter)
	if !credited || !resolved {
		t.Fatalf("credited=%v resolved=%v, want both true", credited, resolved)
	}
	if run.Stats.Repaired != 1 {
		t.Errorf("Stats.Repaired = %d, want 1: one entry, however many passes", run.Stats.Repaired)
	}
	got := map[string]float64{}
	for _, ln := range logs.lines() {
		if m, _ := ln["message"].(string); strings.HasPrefix(m, "Repair: resolved via") {
			if _, dup := got[m]; dup {
				t.Errorf("line %q logged twice", m)
			}
			n, _ := ln["files_fixed"].(float64)
			got[m] = n
		}
	}
	if len(got) != 2 || got[warmResolvedMsg] != 1 || got[coldResolvedMsg] != 2 {
		t.Errorf("resolved lines = %v, want warm 1 and cold 2", got)
	}
}
