package manager

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// Every way decodeWindows ends without a verdict records why, and a verdict
// records nothing.
func TestDecodeWindows_RecordsWhyNoVerdict(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name     string
		ctx      context.Context
		size     int64
		spent    bool
		outcomes map[string]probeOutcome
		want     string
	}{
		{"clean spread", context.Background(), testBigFile, false, nil, ""},
		{"decode error is a verdict", context.Background(), testBigFile, false,
			map[string]probeOutcome{decodePhaseDetect: {ok: false, reason: ffprobeReasonDecodeError, conclusive: true}}, ""},
		{"detect timed out", context.Background(), testBigFile, false,
			map[string]probeOutcome{decodePhaseDetect: {ok: true, conclusive: false}}, unverifiedTimeout},
		{"detect decoded through errors", context.Background(), testBigFile, false,
			map[string]probeOutcome{decodePhaseDetect: {ok: true, reason: ffprobeReasonDecodedThrough, conclusive: false}}, unverifiedDecodeErrors},
		{"head scan cut", context.Background(), testBigFile, false,
			map[string]probeOutcome{decodePhaseDetect: unseekable, decodePhaseHead: {ok: true, conclusive: false, cut: true}}, unverifiedNoSeekIndex},
		{"head scan timed out", context.Background(), testBigFile, false,
			map[string]probeOutcome{decodePhaseDetect: unseekable, decodePhaseHead: {ok: true, conclusive: false}}, unverifiedNoSeekIndex},
		{"head scan decoded through errors", context.Background(), testBigFile, false,
			map[string]probeOutcome{decodePhaseDetect: unseekable, decodePhaseHead: {ok: true, reason: ffprobeReasonDecodedThrough, conclusive: false}}, unverifiedDecodeErrors},
		{"head scan stopped with the run", cancelled, testBigFile, false,
			map[string]probeOutcome{decodePhaseDetect: unseekable, decodePhaseHead: {ok: true, conclusive: false, cut: true}}, unverifiedCancelled},
		{"spread decoded through errors", context.Background(), testSmall, false,
			map[string]probeOutcome{decodePhaseSpread: {ok: true, reason: ffprobeReasonDecodedThrough, conclusive: false}}, unverifiedDecodeErrors},
		{"verification already spent", context.Background(), testBigFile, true, nil, unverifiedReadBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := verifyBudgetFor(tc.size)
			if tc.spent {
				parent.Exhaust()
			}
			f, _ := newTreeChecker(parent, tc.outcomes)
			cause := &unverifiedCause{}
			ok, _, conclusive, _ := f.decodeWindows(contextWithUnverifiedCause(tc.ctx, cause), "E", "f.mkv", testDuration, tc.size, parent)
			if tc.want == "" {
				if cause.reason != "" {
					t.Fatalf("recorded %q for a verdict (ok=%v conclusive=%v)", cause.reason, ok, conclusive)
				}
				return
			}
			if !ok || conclusive {
				t.Fatalf("got ok=%v conclusive=%v, want no verdict", ok, conclusive)
			}
			if cause.reason != tc.want {
				t.Fatalf("recorded %q, want %q", cause.reason, tc.want)
			}
		})
	}
}

func TestUnverifiedCause(t *testing.T) {
	var none *unverifiedCause
	if got := none.get(); got != unverifiedInconclusive {
		t.Fatalf("nil cause = %q, want %q", got, unverifiedInconclusive)
	}
	if got := (&unverifiedCause{}).get(); got != unverifiedInconclusive {
		t.Fatalf("unrecorded cause = %q, want %q", got, unverifiedInconclusive)
	}
	noteUnverified(context.Background(), unverifiedTimeout) // no holder: must not panic

	if got := timeoutCause(context.Background()); got != unverifiedTimeout {
		t.Fatalf("live parent = %q, want %q", got, unverifiedTimeout)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if got := timeoutCause(cancelled); got != unverifiedCancelled {
		t.Fatalf("cancelled parent = %q, want %q", got, unverifiedCancelled)
	}
}

func TestUnverifiedFiles(t *testing.T) {
	c := &candidate{item: &storage.EntryItem{Files: map[string]*storage.File{
		"b.mkv": {Name: "b.mkv", Size: 2000},
		"a.mkv": {Name: "a.mkv", Size: 1000},
	}}}
	results := []fileResult{
		{name: "b.mkv", infoHash: "h", healthy: true, unverifiedReason: unverifiedNoSeekIndex},
		{name: "a.mkv", infoHash: "h", healthy: true, unverifiedReason: reasonTailTruncated, shortBytes: 15208},
		{name: "verified.mkv", healthy: true},
		{name: "stopped.mkv", healthy: true, unverifiedReason: unverifiedCancelled},
		{name: "broken.mkv", broken: true, unverifiedReason: unverifiedTimeout},
	}
	got := unverifiedFiles(c, results)
	want := []storage.UnverifiedFile{
		{FileName: "a.mkv", InfoHash: "h", Reason: reasonTailTruncated, Size: 1000, ShortBytes: 15208},
		{FileName: "b.mkv", InfoHash: "h", Reason: unverifiedNoSeekIndex, Size: 2000},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}

func TestEntryHealthIsUnverified(t *testing.T) {
	files := []storage.UnverifiedFile{{FileName: "a.mkv", Reason: reasonTailTruncated}}
	for _, tc := range []struct {
		name string
		h    *storage.EntryHealth
		want bool
	}{
		{"healthy with a file", &storage.EntryHealth{Status: storage.HealthHealthy, UnverifiedFiles: files}, true},
		{"healthy, all verified", &storage.EntryHealth{Status: storage.HealthHealthy}, false},
		{"gone broken since", &storage.EntryHealth{Status: storage.HealthBroken, UnverifiedFiles: files}, false},
		{"nil", nil, false},
	} {
		if got := tc.h.IsUnverified(); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

// saveUnverified stores an entry named name and a healthy record listing its
// files unverified for the given reasons, in file order.
func saveUnverified(t *testing.T, repair *Repair, hash, name string, reasons ...string) {
	t.Helper()
	e := torrentEntry(hash, name, "realdebrid", "realdebrid")
	h := &storage.EntryHealth{EntryName: name, Status: storage.HealthHealthy, FileCount: len(reasons)}
	for i, reason := range reasons {
		file := name + ".mkv"
		if i > 0 {
			file = name + ".extra" + string(rune('0'+i)) + ".mkv"
			e.Files[file] = &storage.File{Name: file, Size: 1000, InfoHash: hash}
		}
		h.UnverifiedFiles = append(h.UnverifiedFiles, storage.UnverifiedFile{FileName: file, InfoHash: hash, Reason: reason, Size: 1000})
	}
	if err := repair.manager.storage.AddOrUpdate(e); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}
	if err := repair.manager.storage.SaveEntryHealth(h); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}
}

func health(t *testing.T, repair *Repair, name string) *storage.EntryHealth {
	t.Helper()
	h, err := repair.manager.storage.GetEntryHealth(name)
	if err != nil || h == nil {
		t.Fatalf("%s: no health (%v)", name, err)
	}
	return h
}

func TestListUnverified(t *testing.T) {
	repair := newTestRepairForFix(t)
	saveUnverified(t, repair, "h2", "Zed", unverifiedTimeout)
	saveUnverified(t, repair, "h1", "Alpha", reasonTailTruncated)
	// A record whose entry was deleted must not be listed.
	if err := repair.manager.storage.SaveEntryHealth(&storage.EntryHealth{
		EntryName: "Gone", Status: storage.HealthHealthy,
		UnverifiedFiles: []storage.UnverifiedFile{{FileName: "Gone.mkv", Reason: reasonTailTruncated}},
	}); err != nil {
		t.Fatal(err)
	}
	list, err := repair.ListUnverified()
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, h := range list {
		names = append(names, h.EntryName)
	}
	if !slices.Equal(names, []string{"Alpha", "Zed"}) {
		t.Fatalf("listed %v, want [Alpha Zed]", names)
	}
	if _, _, unverified := repair.manager.storage.CountDecodeVerified(repair.manager.EntryNameHasBackingEntry); unverified != 2 {
		t.Fatalf("status count %d, want 2, matching the list", unverified)
	}
}

// markReplaceableBroken marks only the replaceable files broken, under
// their own keep-release reason; other unverified files stay listed.
func TestMarkReplaceableBroken(t *testing.T) {
	for _, reason := range []string{reasonTailTruncated, reasonVolumeOrder} {
		h := &storage.EntryHealth{EntryName: "Movie", Status: storage.HealthHealthy, FileCount: 2, UnverifiedFiles: []storage.UnverifiedFile{
			{FileName: "Movie.mkv", InfoHash: "h1", Reason: reason, Size: 1000},
			{FileName: "Movie.extra1.mkv", InfoHash: "h1", Reason: unverifiedNoSeekIndex, Size: 1000},
		}}
		markReplaceableBroken(h, time.Now())
		if h.Status != storage.HealthBroken || h.FailureReason != reason || len(h.BrokenFiles) != 1 ||
			h.BrokenFiles[0].FileName != "Movie.mkv" || h.BrokenFiles[0].Reason != reason || h.BrokenFiles[0].InfoHash != "h1" {
			t.Fatalf("%s: health %+v, want the replaceable file broken", reason, h)
		}
		if !keepReleaseReason(h.BrokenFiles[0].Reason) {
			t.Fatalf("%s: a replaced file would blocklist its release", reason)
		}
		if len(h.UnverifiedFiles) != 1 || h.UnverifiedFiles[0].Reason != unverifiedNoSeekIndex {
			t.Fatalf("%s: unverified files %+v, want the no-seek-index file kept", reason, h.UnverifiedFiles)
		}
	}
}

// assertReplaceRestored fails unless name's record is back as Replace found
// it: healthy, its unverified files as listed, nothing broken.
func assertReplaceRestored(t *testing.T, repair *Repair, name string, reasons ...string) {
	t.Helper()
	h := health(t, repair, name)
	var got []string
	for _, uf := range h.UnverifiedFiles {
		got = append(got, uf.Reason)
	}
	if h.Status != storage.HealthHealthy || len(h.BrokenFiles) != 0 || !slices.Equal(got, reasons) {
		t.Fatalf("%s: status %q broken %+v unverified %v, want healthy with %v unverified", name, h.Status, h.BrokenFiles, got, reasons)
	}
}

// assertRunSaysUnowned fails unless the run finished naming name as an entry
// no Arr owns.
func assertRunSaysUnowned(t *testing.T, repair *Repair, run *storage.RepairRun, name string) {
	t.Helper()
	got, err := repair.manager.storage.GetRepairRun(run.ID)
	if err != nil || got == nil {
		t.Fatalf("GetRepairRun: %v", err)
	}
	if got.Status != storage.RepairRunCompleted || !strings.Contains(got.Error, name) || !strings.Contains(got.Error, "no Arr owns") {
		t.Fatalf("run %q error %q, want it to name %s as owned by no Arr", got.Status, got.Error, name)
	}
}

// Replace hands only replaceable files to Fix; other unverified files stay
// listed. With no Arr owning the file, the run acts on nothing, so the
// record is put back as it was and the next press is not refused.
func TestReplaceUnverified(t *testing.T) {
	repair := newTestRepairForFix(t)
	saveUnverified(t, repair, "h1", "Movie", reasonTailTruncated, unverifiedNoSeekIndex)
	saveUnverified(t, repair, "h2", "Slow", unverifiedTimeout)

	res, err := repair.ReplaceUnverified(context.Background(), nil, 0, false)
	if err != nil {
		t.Fatalf("ReplaceUnverified: %v", err)
	}
	repair.runWG.Wait()
	if res.Eligible != 1 || !slices.Equal(res.Queued, []string{"Movie"}) || res.Remaining != 0 || res.Run == nil || len(res.Deferred) != 0 {
		t.Fatalf("result %+v, want Movie queued with a run", res)
	}
	assertRunSaysUnowned(t, repair, res.Run, "Movie")
	assertReplaceRestored(t, repair, "Movie", reasonTailTruncated, unverifiedNoSeekIndex)
	assertReplaceRestored(t, repair, "Slow", unverifiedTimeout)

	res, err = repair.ReplaceUnverified(context.Background(), nil, 0, false)
	if err != nil || !slices.Equal(res.Queued, []string{"Movie"}) {
		t.Fatalf("second Replace: %+v, %v; want Movie queued again", res, err)
	}
	repair.runWG.Wait()
}

func TestReplaceUnverifiedBatchesAndNames(t *testing.T) {
	repair := newTestRepairForFix(t)
	for _, name := range []string{"C", "A", "B"} {
		saveUnverified(t, repair, "h-"+name, name, reasonTailTruncated)
	}

	res, err := repair.ReplaceUnverified(context.Background(), []string{"B", "C"}, 1, false)
	if err != nil {
		t.Fatalf("ReplaceUnverified: %v", err)
	}
	repair.runWG.Wait()
	if res.Eligible != 2 || !slices.Equal(res.Queued, []string{"B"}) || res.Remaining != 1 {
		t.Fatalf("result %+v, want B queued and C remaining", res)
	}
	got, err := repair.manager.storage.GetRepairRun(res.Run.ID)
	if err != nil || got == nil || got.Stats.Candidates != 1 || !strings.Contains(got.Error, "B") {
		t.Fatalf("run %+v (%v), want B alone handed to Fix", got, err)
	}
	for _, name := range []string{"A", "B", "C"} {
		assertReplaceRestored(t, repair, name, reasonTailTruncated)
	}
}

// A file stored out of volume order is replaced like a tail-truncated one,
// under its own reason, keeping the release and the entry.
func TestReplaceUnverifiedVolumeOrder(t *testing.T) {
	repair := newTestRepairForFix(t)
	saveUnverified(t, repair, "h1", "Kivi", reasonVolumeOrder)
	saveUnverified(t, repair, "h2", "Halvard", unverifiedDecodeErrors)

	res, err := repair.ReplaceUnverified(context.Background(), nil, 0, false)
	if err != nil {
		t.Fatalf("ReplaceUnverified: %v", err)
	}
	repair.runWG.Wait()
	if res.Eligible != 1 || !slices.Equal(res.Queued, []string{"Kivi"}) {
		t.Fatalf("result %+v, want Kivi queued", res)
	}
	assertRunSaysUnowned(t, repair, res.Run, "Kivi")
	assertReplaceRestored(t, repair, "Kivi", reasonVolumeOrder)
	assertReplaceRestored(t, repair, "Halvard", unverifiedDecodeErrors)

	e := torrentEntry("h3", "Lamplight", "realdebrid", "realdebrid")
	if err := repair.manager.storage.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
	broken := &storage.EntryHealth{
		EntryName: "Lamplight", Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
		BrokenFiles: []storage.BrokenFile{{EntryName: "Lamplight", FileName: "Lamplight.mkv", InfoHash: "h3", Reason: reasonVolumeOrder, ArrName: "radarr", MediaID: 1, ArrFileID: 101}},
	}
	repair.finalizeEntryRepair("Lamplight", broken, map[string]struct{}{"radarr": {}})
	if got, err := repair.manager.storage.Get("h3"); err != nil || got == nil {
		t.Fatalf("entry deleted after replacing a misordered file (%v)", err)
	}
}

// A Replace whose release another handler holds leaves the playable file
// unverified, says why and starts no run; once the claim ends, it is
// replaced. A PAR2 pass's stored final verdict is no hold: Fix reclaims it.
func TestReplaceUnverifiedDefersAClaimedRelease(t *testing.T) {
	repair := newTestRepairForFix(t)
	saveUnverified(t, repair, "h1", "Movie", reasonTailTruncated)
	if !repair.handlers.TryAcquire("h1", handlerRegrab) {
		t.Fatal("setup: claim refused")
	}

	res, err := repair.ReplaceUnverified(context.Background(), nil, 0, false)
	if err != nil {
		t.Fatalf("ReplaceUnverified: %v", err)
	}
	repair.runWG.Wait()
	want := []ReplaceDeferred{{Name: "Movie", Reason: "being handled by a re-grab"}}
	if len(res.Queued) != 0 || res.Run != nil || !slices.Equal(res.Deferred, want) {
		t.Fatalf("result %+v, want Movie deferred to the re-grab and no run", res)
	}
	assertReplaceRestored(t, repair, "Movie", reasonTailTruncated)

	// A terminal mark in memory with no stored PAR2 verdict behind it is
	// still a hold: Fix would not take it over either.
	repair.handlers.ReleaseRegrab("h1")
	repair.handlers.MarkTerminal("h1")
	res, err = repair.ReplaceUnverified(context.Background(), nil, 0, false)
	if err != nil || len(res.Queued) != 0 || len(res.Deferred) != 1 {
		t.Fatalf("terminal mark without a stored verdict: %+v, %v; want Movie deferred", res, err)
	}
	if err := repair.manager.storage.SavePar2RepairState(&storage.Par2RepairState{NzbID: "h1", Terminal: true}); err != nil {
		t.Fatalf("SavePar2RepairState: %v", err)
	}
	res, err = repair.ReplaceUnverified(context.Background(), nil, 0, false)
	if err != nil || !slices.Equal(res.Queued, []string{"Movie"}) || len(res.Deferred) != 0 || res.Run == nil {
		t.Fatalf("after the claim ended: %+v, %v; want Movie queued", res, err)
	}
	repair.runWG.Wait()
}

// The run's end puts back only entries it did not act on, still as Replace
// marked them, and still among its candidates.
func TestRestoreUnactedReplaces(t *testing.T) {
	repair := newTestRepairForFix(t)
	marked := time.Now()
	healths := xsync.NewMap[string, *storage.EntryHealth]()
	restore := make(map[string]replaceRestore)
	for _, name := range []string{"Acted", "Rewritten", "Superseded", "Unacted"} {
		saveUnverified(t, repair, "h-"+name, name, reasonTailTruncated)
		h := health(t, repair, name)
		restore[name] = replaceRestore{orig: *h, markedAt: marked}
		markReplaceableBroken(h, marked)
		if name == "Rewritten" {
			h.LastFailedAt = marked.Add(time.Minute) // a later broken verdict
		}
		repair.saveHealth(h)
		if name != "Superseded" {
			healths.Store(name, h)
		}
	}

	repair.restoreUnactedReplaces(healths, map[string]bool{"Acted": true}, restore)

	assertReplaceRestored(t, repair, "Unacted", reasonTailTruncated)
	for _, name := range []string{"Acted", "Rewritten", "Superseded"} {
		if h := health(t, repair, name); h.Status != storage.HealthBroken {
			t.Errorf("%s: status %q, want it left broken", name, h.Status)
		}
	}
}

// While a run is active Replace changes nothing.
func TestReplaceUnverifiedDuringARun(t *testing.T) {
	repair := newTestRepairForFix(t)
	saveUnverified(t, repair, "h1", "Movie", reasonTailTruncated)
	repair.activeRunID = "sweep-1"

	if _, err := repair.ReplaceUnverified(context.Background(), nil, 0, false); err == nil {
		t.Fatal("Replace ran during another run")
	}
	if h := health(t, repair, "Movie"); !h.IsUnverified() || len(h.BrokenFiles) != 0 {
		t.Fatalf("record changed during a run: %+v", h)
	}
}

// An entry whose broken files all have import-fault reasons (the release is
// kept) survives the re-search; one broken in the posting is deleted, and so
// is an entry mixing the two.
func TestKeepEntryForReGrab(t *testing.T) {
	for _, tc := range []struct {
		reasons []string
		keep    bool
	}{
		{[]string{reasonMissingVolume}, true},
		{[]string{reasonSplicedVolumes}, true},
		{[]string{reasonTailTruncated}, true},
		{[]string{reasonVolumeOrder}, true},
		{[]string{reasonMissingVolume, reasonSplicedVolumes}, true},
		{[]string{"usenet_segment_missing"}, false},
		{[]string{reasonMissingVolume, "usenet_segment_missing"}, false},
		{nil, false},
	} {
		var files []storage.BrokenFile
		for i, reason := range tc.reasons {
			files = append(files, storage.BrokenFile{FileName: fmt.Sprintf("E%02d.mkv", i+1), Reason: reason})
		}
		if got := keepEntryForReGrab(files); got != tc.keep {
			t.Errorf("reasons %v: keep=%v, want %v", tc.reasons, got, tc.keep)
		}
	}
}

// A file missing a volume at import (Tide on Sark on a production install) is re-grabbed
// keeping its release; its entry stays until the re-import supersedes it.
func TestFinalizeEntryRepairKeepsMissingVolumeEntry(t *testing.T) {
	repair := newTestRepairForFix(t)
	e := torrentEntry("h1", "Show", "")
	if err := repair.manager.storage.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
	h := &storage.EntryHealth{EntryName: "Show", Status: storage.HealthBroken, FileCount: 1, BrokenCount: 1,
		BrokenFiles: []storage.BrokenFile{{EntryName: "Show", FileName: "Show.mkv", InfoHash: "h1", Reason: reasonMissingVolume,
			ArrName: "sonarr", MediaID: 1, ArrFileID: 101}}}
	repair.finalizeEntryRepair("Show", h, map[string]struct{}{"sonarr": {}})
	if got, err := repair.manager.storage.Get("h1"); err != nil || got == nil {
		t.Fatalf("entry deleted after re-grabbing a file missing a volume at import (%v)", err)
	}
}

// A replaced tail-truncated file still played, so the entry is kept after the
// re-search: a re-grab that never lands leaves a copy to import by hand.
func TestFinalizeEntryRepairKeepsTailTruncatedEntry(t *testing.T) {
	repair := newTestRepairForFix(t)
	e := torrentEntry("h1", "Movie", "realdebrid", "realdebrid")
	if err := repair.manager.storage.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
	h := &storage.EntryHealth{
		EntryName: "Movie",
		Status:    storage.HealthBroken,
		FileCount: 1,
		BrokenFiles: []storage.BrokenFile{{
			EntryName: "Movie", FileName: "Movie.mkv", InfoHash: "h1", Reason: reasonTailTruncated,
			ArrName: "radarr", MediaID: 1, ArrFileID: 101,
		}},
		BrokenCount: 1,
	}
	repair.finalizeEntryRepair("Movie", h, map[string]struct{}{"radarr": {}})

	if got, err := repair.manager.storage.Get("h1"); err != nil || got == nil {
		t.Fatalf("entry deleted after replacing a tail-truncated file (%v)", err)
	}
	if got := health(t, repair, "Movie"); got.LastRepairAt.IsZero() {
		t.Fatalf("repair not stamped: %+v", got)
	}
}

// With an Arr owning the file, the run acts on the entry: the Arr is asked to
// delete and search, and the record is not put back to unverified.
func TestReplaceUnverifiedOwnedEntryIsNotRestored(t *testing.T) {
	repair := newTestRepairForFix(t)
	saveUnverified(t, repair, "h1", "Owned.Movie.2026", reasonTailTruncated)
	e, err := repair.manager.storage.Get("h1")
	if err != nil || e == nil {
		t.Fatalf("Get: %v", err)
	}
	libDir, mountDir := t.TempDir(), t.TempDir()
	link := filepath.Join(libDir, e.GetFolder()+".mkv")
	if err := os.Symlink(filepath.Join(mountDir, e.GetFolder(), "Owned.Movie.2026.mkv"), link); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id": 1, "title": e.Name, "movieFile": map[string]any{"id": 11, "path": link},
			}})
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte("[]"))
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	t.Cleanup(srv.Close)
	repair.manager.arr.AddOrUpdate(arr.New("radarr", srv.URL, "key", false, nil, "", ""))

	res, err := repair.ReplaceUnverified(context.Background(), nil, 0, false)
	if err != nil || !slices.Equal(res.Queued, []string{"Owned.Movie.2026"}) {
		t.Fatalf("ReplaceUnverified: %+v, %v; want the entry queued", res, err)
	}
	repair.runWG.Wait()
	mu.Lock()
	deleted := slices.ContainsFunc(calls, func(c string) bool { return strings.HasPrefix(c, "DELETE ") })
	mu.Unlock()
	if !deleted {
		t.Fatalf("the owned file was not deleted through its Arr (calls %v)", calls)
	}
	h, err := repair.manager.storage.GetEntryHealth("Owned.Movie.2026")
	if err == nil && h != nil && h.IsUnverified() {
		t.Fatalf("an entry the run re-grabbed was put back to unverified: %+v", h)
	}
}

// A Replace re-grab keeps the release, so the Arr may bring the very same
// posting back, still assembled wrong. The next press leaves it unverified,
// lists it as deferred (forceable) and calls no Arr; a press with force
// re-grabs it anyway. The first press records the re-grab under the Arr's
// identity too, so the automatic heal sees the repeat.
func TestReplaceUnverifiedSamePostingBack(t *testing.T) {
	const name = "Same.Movie.2026"
	repair := newTestRepairForFix(t)
	repair.postingID = func(nzb string) string {
		if nzb == "h1" || nzb == "h2" {
			return "posting:same"
		}
		return ""
	}
	saveUnverified(t, repair, "h1", name, reasonTailTruncated)
	e, err := repair.manager.storage.Get("h1")
	if err != nil || e == nil {
		t.Fatalf("Get: %v", err)
	}
	libDir, mountDir := t.TempDir(), t.TempDir()
	link := filepath.Join(libDir, e.GetFolder()+".mkv")
	if err := os.Symlink(filepath.Join(mountDir, e.GetFolder(), name+".mkv"), link); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var deletes, searches int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		switch {
		case r.Method == http.MethodDelete:
			deletes++
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/command":
			searches++
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/movie":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id": 1, "title": name, "movieFile": map[string]any{"id": 11, "path": link},
			}})
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte("[]"))
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	t.Cleanup(srv.Close)
	repair.manager.arr.AddOrUpdate(arr.New("radarr", srv.URL, "key", false, nil, "", ""))
	press := func(force bool) (ReplaceUnverifiedResult, int, int) {
		t.Helper()
		mu.Lock()
		d0, s0 := deletes, searches
		mu.Unlock()
		res, err := repair.ReplaceUnverified(context.Background(), nil, 0, force)
		if err != nil {
			t.Fatalf("ReplaceUnverified(force=%v): %v", force, err)
		}
		repair.runWG.Wait()
		mu.Lock()
		defer mu.Unlock()
		return res, deletes - d0, searches - s0
	}

	res, d, s := press(false)
	if !slices.Equal(res.Queued, []string{name}) || d != 1 || s != 1 {
		t.Fatalf("press 1: %+v, deletes %d searches %d; want a re-grab", res, d, s)
	}
	if !repair.regrabGuard.keepReleaseRepeated(regrabIdentityKey("radarr", 1, 0, name), "posting:same", "h2") {
		t.Fatal("press 1 recorded no keep-release re-grab under the Arr identity; the automatic heal would re-grab the same posting")
	}

	// The Arr's search lands the same posting again: a new import of it
	// under the same name, listed tail truncated by the next sweep.
	saveUnverified(t, repair, "h2", name, reasonTailTruncated)
	item, err := repair.manager.storage.GetEntryItem(name)
	if err != nil || item == nil || item.Files[name+".mkv"] == nil {
		t.Fatalf("GetEntryItem: %+v, %v", item, err)
	}
	item.Files[name+".mkv"].InfoHash = "h2"
	if err := repair.manager.storage.UpdateItem(item); err != nil {
		t.Fatalf("UpdateItem: %v", err)
	}
	// The heal removed the library link; the re-import puts it back.
	if err := os.Symlink(filepath.Join(mountDir, e.GetFolder(), name+".mkv"), link); err != nil && !os.IsExist(err) {
		t.Fatal(err)
	}
	res, d, s = press(false)
	want := []ReplaceDeferred{{Name: name, Reason: replaceSamePostingReason, Forceable: true}}
	if len(res.Queued) != 0 || res.Run != nil || !slices.Equal(res.Deferred, want) || d != 0 || s != 0 {
		t.Fatalf("press 2 (same posting back): %+v, deletes %d searches %d; want it deferred and no Arr call", res, d, s)
	}
	assertReplaceRestored(t, repair, name, reasonTailTruncated)

	res, d, s = press(true)
	if !slices.Equal(res.Queued, []string{name}) || len(res.Deferred) != 0 || d != 1 || s != 1 {
		t.Fatalf("press 3 (force): %+v, deletes %d searches %d; want a re-grab", res, d, s)
	}
}
