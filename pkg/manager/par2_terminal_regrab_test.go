package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// An urgent pass over a two-file release: part 1's only recorded dead
// article is alive on the second provider, so the pass patches it; part 2 has
// more dead articles than the recovery set can rebuild, so the pass ends
// terminal. The immediate re-grab must cover part 2 only: part 1 was repaired
// by this same pass and keeps its import.
func TestPar2TerminalRegrabSkipsFilesThePassPatched(t *testing.T) {
	servers, fx := newP2eEnv(t, 2)
	h := newP2eHarness(t, servers[0], fx, "p2e-terminal-regrab")
	// The Arr below answers 404, so the re-grab leaves a retry waiting.
	h.p.ctx, h.p.cancel = context.WithCancel(context.Background())
	t.Cleanup(h.p.Stop)
	f1, f2 := fx.posted[0], fx.posted[1]
	// The immediate re-grab of a pass playback asked for needs every
	// automatic repair setting on.
	cfg := config.Get()
	old := cfg.Repair
	t.Cleanup(func() { cfg.Repair = old })
	cfg.Repair.Enabled, cfg.Repair.AutoRepair, cfg.Repair.RepairOnPlaybackFailure = true, true, true

	// An Arr for the entry's category, so regrabOnTerminal reaches its
	// per-file loop. Every call is answered 404: the re-grab itself stops in
	// repairPlaybackFileNow, after the file has reached it.
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.NotFound(w, nil)
	}))
	t.Cleanup(arrSrv.Close)
	h.p.manager.arr.AddOrUpdate(arr.New("p2e", arrSrv.URL, "token", false, nil, "", ""))

	h.recordDead(p2eSeg{f1, 1}, p2eSeg{f2, 1})
	servers[1].set(f1.ids[1], p2eNotFound) // recorded dead: gone on one provider, alive on the other
	for _, srv := range servers {
		for _, id := range f2.ids[1:4] { // three articles: more slices than the recovery set holds
			srv.set(id, p2eNotFound)
		}
	}

	o := h.run(nil)
	h.report(o)

	if o.LogMsg != "par2 repair unavailable" || o.Class != "terminal" {
		t.Fatalf("pass ended %q class=%q err=%q, want unavailable and terminal", o.LogMsg, o.Class, o.Err)
	}
	pend, err := h.u.OverlayPendingRepair(h.nzbID)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	if len(pend[f1.name]) != 0 || len(pend[f2.name]) == 0 {
		t.Fatalf("pending after the pass = %+v, want %s healed and %s still damaged", pend, f1.name, f2.name)
	}

	// Each file regrabOnTerminal hands to repairPlaybackFileNow logs one
	// "initiating" line before the call and one outcome line after it.
	var initiated, reached []string
	for _, ln := range h.logs.lines() {
		file, _ := ln["file"].(string)
		switch ln["message"] {
		case "par2 repair: terminal verdict on urgent lane; initiating immediate regrab":
			initiated = append(initiated, file)
		case "par2 repair: immediate regrab did not proceed", "par2 repair: immediate regrab skipped":
			reached = append(reached, file)
		}
	}
	sort.Strings(initiated)
	sort.Strings(reached)
	want := []string{f2.name}
	if strings.Join(initiated, ",") != strings.Join(want, ",") || strings.Join(reached, ",") != strings.Join(want, ",") {
		t.Fatalf("re-grab initiated for %v, reached repairPlaybackFileNow for %v; want only %v (the file the pass could not repair)", initiated, reached, want)
	}
}

// A release protected by PAR2 whose urgent pass, asked for by playback,
// ends terminal, with repair_on_playback_failure off: nothing found during
// playback deletes or re-grabs the file. It stays padded for the sweep, and
// the Arr hears nothing.
func TestPar2TerminalPlaybackPassWithoutPlaybackRepairRegrabsNothing(t *testing.T) {
	servers, fx := newP2eEnv(t, 2)
	h := newP2eHarness(t, servers[0], fx, "p2e-terminal-no-playback-repair")
	f2 := fx.posted[1]
	cfg := config.Get()
	old := cfg.Repair
	t.Cleanup(func() { cfg.Repair = old })
	cfg.Repair.Enabled, cfg.Repair.AutoRepair, cfg.Repair.RepairOnPlaybackFailure = true, true, false

	var arrCalls atomic.Int32
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/health" {
			arrCalls.Add(1)
		}
		http.NotFound(w, nil)
	}))
	t.Cleanup(arrSrv.Close)
	h.p.manager.arr.AddOrUpdate(arr.New("p2e", arrSrv.URL, "token", false, nil, "", ""))

	h.recordDead(p2eSeg{f2, 1})
	for _, srv := range servers {
		for _, id := range f2.ids[1:4] { // three articles: more slices than the recovery set holds
			srv.set(id, p2eNotFound)
		}
	}

	o := h.run(nil)
	h.report(o)

	if o.LogMsg != "par2 repair unavailable" || o.Class != "terminal" {
		t.Fatalf("pass ended %q class=%q err=%q, want unavailable and terminal", o.LogMsg, o.Class, o.Err)
	}
	for _, ln := range h.logs.lines() {
		if ln["message"] == "par2 repair: terminal verdict on urgent lane; initiating immediate regrab" {
			t.Fatalf("re-grab initiated for %v with repair on playback failure off, want none", ln["file"])
		}
	}
	if n := arrCalls.Load(); n != 0 {
		t.Fatalf("%d Arr calls, want none", n)
	}
	if e, err := h.p.manager.storage.Get(h.nzbID); err != nil || e == nil {
		t.Fatalf("entry gone after the pass (err %v), want it kept", err)
	}
	pend, err := h.u.OverlayPendingRepair(h.nzbID)
	if err != nil || len(pend[f2.name]) == 0 {
		t.Fatalf("pending after the pass = %+v (err %v), want %s still padded", pend, err, f2.name)
	}
}

// When the pass patched every recorded dead segment before ending terminal,
// the re-read finds nothing pending and nothing is re-grabbed: the entry's
// name is not used in place of a file.
func TestPar2TerminalRegrabWithNothingPendingRegrabsNothing(t *testing.T) {
	p, _ := newTestPar2Repair(t)
	logs := &p2eLogBuf{}
	p.logger = zerolog.New(logs).Level(zerolog.DebugLevel)
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.NotFound(w, nil)
	}))
	t.Cleanup(arrSrv.Close)
	p.manager.arr = arr.NewStorage()
	p.manager.arr.AddOrUpdate(arr.New("p2e", arrSrv.URL, "token", false, nil, "", ""))

	p.regrabOnTerminal(&storage.Entry{InfoHash: "nzb-all-patched", Name: p2eRelease, Category: "p2e"}, p2eRelease, nil)

	for _, ln := range logs.lines() {
		if ln["message"] == "par2 repair: terminal verdict on urgent lane; initiating immediate regrab" {
			t.Fatalf("re-grab initiated for %v with nothing pending, want none", ln["file"])
		}
	}
}

// A pass that ends terminal still clears the failed verdict of a file it
// left with every recorded segment patched. Part 1's only dead article is
// healed from the second provider; part 2 is beyond the recovery set. Part 1
// kept verdict failed when only a successful pass cleared it, so a later dead
// article in it failed the read instead of padding, and the GUI listed it
// among the failed files. Part 2 still has dead segments and stays failed.
func TestPar2TerminalPassUnfailsTheFileItHealed(t *testing.T) {
	servers, fx := newP2eEnv(t, 2)
	h := newP2eHarness(t, servers[0], fx, "p2e-terminal-unfail")
	f1, f2 := fx.posted[0], fx.posted[1]

	h.recordDead(p2eSeg{f1, 1}, p2eSeg{f2, 1})
	servers[1].set(f1.ids[1], p2eNotFound) // recorded dead: gone on one provider, alive on the other
	for _, srv := range servers {
		for _, id := range f2.ids[1:4] { // three articles: more slices than the recovery set holds
			srv.set(id, p2eNotFound)
		}
	}
	if v1, v2 := h.u.OverlayVerdict(h.nzbID, f1.name), h.u.OverlayVerdict(h.nzbID, f2.name); v1 != overlay.VerdictFailed || v2 != overlay.VerdictFailed {
		t.Fatalf("before the pass: verdicts %s=%q %s=%q, want both failed", f1.name, v1, f2.name, v2)
	}

	o := h.run(nil)
	h.report(o)

	if o.LogMsg != "par2 repair unavailable" || o.Class != "terminal" {
		t.Fatalf("pass ended %q class=%q err=%q, want unavailable and terminal", o.LogMsg, o.Class, o.Err)
	}
	pend, err := h.u.OverlayPendingRepair(h.nzbID)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	if len(pend[f1.name]) != 0 || len(pend[f2.name]) == 0 {
		t.Fatalf("pending after the pass = %+v, want %s healed and %s still damaged", pend, f1.name, f2.name)
	}
	if v := h.u.OverlayVerdict(h.nzbID, f1.name); v != overlay.VerdictClean {
		t.Errorf("%s verdict after the pass = %q, want %q (every recorded segment is patched)", f1.name, v, overlay.VerdictClean)
	}
	if v := h.u.OverlayVerdict(h.nzbID, f2.name); v != overlay.VerdictFailed {
		t.Errorf("%s verdict after the pass = %q, want %q (dead segments remain)", f2.name, v, overlay.VerdictFailed)
	}
}
