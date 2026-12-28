package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

const terminalRegrabInitiated = "par2 repair: terminal verdict on urgent lane; initiating immediate regrab"

// withNZBStorage gives p a usenet client that holds NZB records (and an
// overlay), for tests that need par2Usable to read a record.
func withNZBStorage(t *testing.T, p *Par2Repair) *usenet.Usenet {
	t.Helper()
	if p.manager.usenet != nil {
		return p.manager.usenet
	}
	st, err := overlay.NewStore(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatalf("overlay.NewStore: %v", err)
	}
	u, err := usenet.NewWithNZBStorageForTest(st)
	if err != nil {
		t.Fatalf("NewWithNZBStorageForTest: %v", err)
	}
	p.manager.usenet = u
	return u
}

// addBackfillableNZBs stores a record for each id that keeps no PAR2 lists
// but whose source .nzb is still on disk: par2Usable counts it usable (the
// pass backfills the PAR2 references), so AutoEnqueue queues it.
func addBackfillableNZBs(t *testing.T, p *Par2Repair, ids ...string) {
	t.Helper()
	u := withNZBStorage(t, p)
	for _, id := range ids {
		path := filepath.Join(t.TempDir(), id+".nzb")
		if err := os.WriteFile(path, []byte("<nzb/>"), 0o644); err != nil {
			t.Fatalf("write nzb: %v", err)
		}
		if err := u.AddNZBForTest(&storage.NZB{ID: id, Name: id, Path: path}); err != nil {
			t.Fatalf("AddNZBForTest(%s): %v", id, err)
		}
	}
	if usable, reason := p.par2Usable(ids[0]); !usable {
		t.Fatalf("setup: %s not usable for PAR2 (%s)", ids[0], reason)
	}
}

// A release posted without PAR2 files: its record keeps the posted files'
// references and no PAR2 files. A padded article in it queues no PAR2 pass
// (which could only end "no PAR2 data available", terminal, and re-grab the
// file at once); the pad stays and the refusal is logged once.
func TestPar2AutoEnqueueSkipsReleaseWithoutPar2(t *testing.T) {
	p, repair := newTestPar2Repair(t)
	logs := &p2eLogBuf{}
	p.logger = zerolog.New(logs).Level(zerolog.DebugLevel)
	cfg := config.Get()
	old := cfg.Repair
	t.Cleanup(func() { cfg.Repair = old })
	enabled := true
	cfg.Repair.Par2Repair = &enabled
	cfg.Repair.Par2RepairMode = config.Par2RepairModeAutoAll

	u := withNZBStorage(t, p)
	if err := u.AddNZBForTest(&storage.NZB{
		ID: "nopar2", Name: "No.Par2.2021.1080p",
		Par2Source: []storage.PostedFileRef{{Name: "No.Par2.2021.1080p.mkv", Size: 1 << 20}},
	}); err != nil {
		t.Fatalf("AddNZBForTest: %v", err)
	}

	p.AutoEnqueue("nopar2", 1)
	p.AutoEnqueue("nopar2", 2)

	if p.handledByUrgent("nopar2") {
		t.Fatal("AutoEnqueue queued an urgent PAR2 pass for a release without PAR2 data, want none")
	}
	if _, _, exists := repair.handlers.State("nopar2"); exists {
		t.Fatal("AutoEnqueue claimed the handler registry for a release without PAR2 data")
	}
	refused := 0
	for _, ln := range logs.lines() {
		if ln["message"] == "par2 repair not queued: no usable PAR2 data for this release; left padded" {
			refused++
		}
	}
	if refused != 1 {
		t.Fatalf("refusal logged %d times for two pads, want once", refused)
	}

	// Control: a release whose PAR2 data is usable is still queued.
	addBackfillableNZBs(t, p, "withpar2")
	p.AutoEnqueue("withpar2", 1)
	if !p.handledByUrgent("withpar2") {
		t.Fatal("AutoEnqueue did not queue a release with usable PAR2 data")
	}
}

// terminalRegrabFixture is a Par2Repair with an Arr for category "p2e" that counts
// every call it receives, and a stored entry for the release.
type terminalRegrabFixture struct {
	p        *Par2Repair
	logs     *p2eLogBuf
	arrCalls *atomic.Int32
	entry    *storage.Entry
}

func newTerminalRegrabFixture(t *testing.T) *terminalRegrabFixture {
	t.Helper()
	p, _ := newTestPar2Repair(t)
	// The Arr below answers 404, so a re-grab leaves a retry waiting.
	p.ctx, p.cancel = context.WithCancel(context.Background())
	t.Cleanup(p.Stop)
	logs := &p2eLogBuf{}
	p.logger = zerolog.New(logs).Level(zerolog.DebugLevel)
	calls := &atomic.Int32{}
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/health" {
			calls.Add(1)
		}
		http.NotFound(w, nil)
	}))
	t.Cleanup(arrSrv.Close)
	p.manager.arr = arr.NewStorage()
	p.manager.arr.AddOrUpdate(arr.New("p2e", arrSrv.URL, "token", false, nil, "", ""))
	entry := &storage.Entry{InfoHash: "nzb-terminal", Name: p2eRelease, Protocol: config.ProtocolNZB, Category: "p2e"}
	if err := p.manager.storage.AddOrUpdate(entry); err != nil {
		t.Fatalf("store entry: %v", err)
	}
	return &terminalRegrabFixture{p: p, logs: logs, arrCalls: calls, entry: entry}
}

func (f *terminalRegrabFixture) initiated() int {
	n := 0
	for _, ln := range f.logs.lines() {
		if ln["message"] == terminalRegrabInitiated {
			n++
		}
	}
	return n
}

// The urgent lane's immediate re-grab after a terminal PAR2 verdict obeys
// the repair settings: nothing with the repair service or auto_repair off,
// and for a pass playback asked for, nothing with repair_on_playback_failure
// off. A pass a pre-cache burst alone asked for still re-grabs without that
// setting (the pre-cache policy re-grabs what PAR2 cannot fix).
func TestPar2TerminalRegrabFollowsRepairSettings(t *testing.T) {
	pending := map[string][]overlay.DeadSegment{p2eRelease + ".mkv": {{Index: 50}}}
	cases := []struct {
		name                        string
		enabled, auto, onPlayback   bool
		precacheOnly, wantInitiated bool
	}{
		{"repair disabled", false, false, true, false, false},
		{"auto repair off", true, false, true, false, false},
		{"playback pass, repair on playback failure off", true, true, false, false, false},
		{"playback pass, every setting on (control)", true, true, true, false, true},
		{"pre-cache pass, repair on playback failure off", true, true, false, true, true},
		{"pre-cache pass, auto repair off", true, false, false, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newTerminalRegrabFixture(t)
			cfg := config.Get()
			old := cfg.Repair
			t.Cleanup(func() { cfg.Repair = old })
			cfg.Repair.Enabled, cfg.Repair.AutoRepair, cfg.Repair.RepairOnPlaybackFailure = c.enabled, c.auto, c.onPlayback
			if c.precacheOnly {
				f.p.precacheOnly.Store(f.entry.InfoHash, struct{}{})
			}

			f.p.regrabOnTerminal(f.entry, p2eRelease, pending)

			got := f.initiated()
			if c.wantInitiated && got != 1 {
				t.Fatalf("re-grab initiated %d times, want once", got)
			}
			if !c.wantInitiated && (got != 0 || f.arrCalls.Load() != 0) {
				t.Fatalf("re-grab initiated %d times with %d Arr calls, want none", got, f.arrCalls.Load())
			}
		})
	}
}

// Only a pass a pre-cache burst alone asked for is marked: a playback
// request for the same entry, queued or merged into the running pass,
// clears the mark.
func TestPar2UrgentPrecacheOnlyMark(t *testing.T) {
	p, _ := newTestPar2Repair(t)
	cfg := config.Get()
	old := cfg.Repair
	t.Cleanup(func() { cfg.Repair = old })
	enabled := true
	cfg.Repair.Par2Repair = &enabled

	marked := func(id string) bool { _, ok := p.precacheOnly.Load(id); return ok }

	if got := p.enqueueUrgentFrom("a", 0, RepairSourcePrecache); got != urgentQueued || !marked("a") {
		t.Fatalf("pre-cache request: result %v, marked %v; want queued and marked", got, marked("a"))
	}
	if p.enqueueUrgentFrom("a", 0, RepairSourcePrecache); !marked("a") {
		t.Fatal("a second pre-cache request cleared the mark")
	}
	if p.enqueueUrgent("a", 0); marked("a") {
		t.Fatal("a playback request for a queued pre-cache pass left it marked")
	}
	if p.enqueueUrgentFrom("a", 0, RepairSourcePrecache); marked("a") {
		t.Fatal("a pre-cache request re-marked a pass playback asked for")
	}

	if p.enqueueUrgent("b", 0); marked("b") {
		t.Fatal("a playback request was marked pre-cache only")
	}

	// A running urgent pass a pre-cache burst asked for: a playback
	// request merged into it clears the mark, a pre-cache one keeps it.
	p.running["c"] = &runningJob{lane: laneUrgent, done: make(chan struct{})}
	p.precacheOnly.Store("c", struct{}{})
	if got := p.enqueueUrgentFrom("c", 0, RepairSourcePrecache); got != urgentMerged || !marked("c") {
		t.Fatalf("pre-cache request into a running pre-cache pass: result %v, marked %v; want merged and marked", got, marked("c"))
	}
	if got := p.enqueueUrgent("c", 0); got != urgentMerged || marked("c") {
		t.Fatalf("playback request into a running pre-cache pass: result %v, marked %v; want merged and unmarked", got, marked("c"))
	}
}
