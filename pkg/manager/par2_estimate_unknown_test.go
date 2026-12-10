package manager

import (
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// Sizes for a posting of one index and volumes of 280 slices of 16 KiB, as
// par2cmdline -n makes them (about 4.6 MB each).
const (
	estIndex = 2560
	estSlice = 16384
	estHeld  = 280
)

var estVolSize = int64(estIndex*8 + estHeld*(estSlice+par2RecoveryPacketOverhead))

// The checks before a pass count an obfuscated posting's equal-size volumes
// at one slice each. With more dead segments than volumes, Availability
// refused "only 2 recovery slices retained" and par2RecoveryCapacity gave 2,
// so the sticky-failed sweep re-grabbed when extrapolated damage was over 2:
// the posting never reached the pass, whose gates count the
// volumes from the parsed slice size. Equal-size volumes are now "unknown":
// coverage passes and the capacity is -1 (sticky_failed.go re-grabs only
// on a capacity >= 0). A doubling posting keeps its count and its refusal.
func TestPrePassChecksTakeEqualSizeEstimatedVolumesAsUnknown(t *testing.T) {
	p, _ := newTestPar2Repair(t)
	cfg := config.Get()
	prev := cfg.Repair.Par2Repair
	on := true
	cfg.Repair.Par2Repair = &on
	t.Cleanup(func() { cfg.Repair.Par2Repair = prev })

	store, err := overlay.NewStore(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatalf("overlay.NewStore: %v", err)
	}
	u, err := usenet.NewWithNZBStorageForTest(store)
	if err != nil {
		t.Fatalf("NewWithNZBStorageForTest: %v", err)
	}
	p.manager.usenet = u

	const step = 1 << 20 // one doubling-posting slice plus its packet
	cases := []struct {
		id          string
		files       []storage.Par2FileRef
		dead        int
		wantOK      bool
		wantCap     int
		wantReasonH string
	}{
		{
			id: "obfuscated-equal",
			files: []storage.Par2FileRef{
				{Name: "5eed0000c0ffee.par2", Size: estIndex},
				{Name: "5eed1eefc1a5e7.par2", Size: estVolSize},
				{Name: "5eed3dde0d1c0ab.par2", Size: estVolSize},
			},
			dead: 5, wantOK: true, wantCap: -1,
		},
		{
			// Under par2UnnamedVolumeFloor the census keeps them as index
			// files, but the estimate still counts them one slice each.
			id: "obfuscated-equal-small",
			files: []storage.Par2FileRef{
				{Name: "a1.par2", Size: 40_000},
				{Name: "b2.par2", Size: 400_000},
				{Name: "c3.par2", Size: 400_000},
				{Name: "d4.par2", Size: 400_000},
			},
			dead: 5, wantOK: true, wantCap: -1,
		},
		{
			id: "numbered-equal",
			files: []storage.Par2FileRef{
				{Name: "rel.par2", Size: estIndex},
				{Name: "rel.vol-01.par2", Size: estVolSize},
				{Name: "rel.vol-02.par2", Size: estVolSize},
			},
			dead: 5, wantOK: true, wantCap: -1,
		},
		{
			// Control: 1, 2 and 4 steps give 7 slices, a count, and more
			// dead segments than that are still refused.
			id: "obfuscated-doubling",
			files: []storage.Par2FileRef{
				{Name: "x0.par2", Size: 40_000},
				{Name: "x1.par2", Size: 40_000 + step},
				{Name: "x2.par2", Size: 40_000 + 2*step},
				{Name: "x3.par2", Size: 40_000 + 4*step},
			},
			dead: 9, wantOK: false, wantCap: 7, wantReasonH: "only 7 recovery slices retained, need at least 9",
		},
		{
			// Control: North Glen's doubling numbered set counts 1, 3 and 5
			// (see TestCensusPar2VolumesNumberedWithoutRange).
			id: "numbered-doubling",
			files: []storage.Par2FileRef{
				{Name: "SP.vol-01.par2", Size: 37396},
				{Name: "SP.vol-02.par2", Size: 806026},
				{Name: "SP.vol-03.par2", Size: 1611406},
				{Name: "SP.vol-04.par2", Size: 3184808},
			},
			dead: 10, wantOK: false, wantCap: 9, wantReasonH: "only 9 recovery slices retained, need at least 10",
		},
		{
			// Control: a season pack's equal-size index files are not volumes.
			// Two volumes of 2 and 4 steps count 1 and 2 slices (a lone
			// volume would make the estimate unknown).
			id: "season-pack-index-files",
			files: []storage.Par2FileRef{
				{Name: "e1.par2", Size: 40_000},
				{Name: "e2.par2", Size: 40_000},
				{Name: "e3.par2", Size: 40_000 + 2*step},
				{Name: "e4.par2", Size: 40_000 + 4*step},
			},
			dead: 4, wantOK: false, wantCap: 3, wantReasonH: "only 3 recovery slices retained, need at least 4",
		},
		{
			// Equal volumes as the parser stores them: estimated from the
			// last article's wire bytes, tens of bytes apart (three
			// 204,640-byte volumes of 10 slices).
			id: "numbered-equal-estimated",
			files: []storage.Par2FileRef{
				{Name: "rel.par2", Size: 6_200},
				{Name: "rel.vol-01.par2", Size: 204_714},
				{Name: "rel.vol-02.par2", Size: 204_713},
				{Name: "rel.vol-03.par2", Size: 204_721},
			},
			dead: 7, wantOK: true, wantCap: -1,
		},
		{
			id: "obfuscated-equal-estimated",
			files: []storage.Par2FileRef{
				{Name: "7e570000feed.par2", Size: 6_200},
				{Name: "7e571eef1a5e.par2", Size: 204_717},
				{Name: "7e573dde0d1c.par2", Size: 204_715},
				{Name: "7e575ccd8c3a.par2", Size: 204_724},
			},
			dead: 7, wantOK: true, wantCap: -1,
		},
		{
			// One volume is its own size step: one slice, whatever it holds.
			id: "numbered-single",
			files: []storage.Par2FileRef{
				{Name: "rel.par2", Size: estIndex},
				{Name: "rel.vol-01.par2", Size: estVolSize},
			},
			dead: 5, wantOK: true, wantCap: -1,
		},
		{
			id: "obfuscated-single",
			files: []storage.Par2FileRef{
				{Name: "5eed0000c0ffee.par2", Size: estIndex},
				{Name: "5eed1eefc1a5e7.par2", Size: estVolSize},
			},
			dead: 5, wantOK: true, wantCap: -1,
		},
		{
			// No index file in the record: no file is twice the smallest.
			id: "obfuscated-no-index",
			files: []storage.Par2FileRef{
				{Name: "5eed1eefc1a5e7.par2", Size: estVolSize},
				{Name: "5eed3dde0d1c0ab.par2", Size: estVolSize},
				{Name: "5eed5ccd8c3a17.par2", Size: estVolSize},
			},
			dead: 5, wantOK: true, wantCap: -1,
		},
		{
			// Control: a lone named volume is exact.
			id: "named-single",
			files: []storage.Par2FileRef{
				{Name: "rel.par2", Size: estIndex},
				{Name: "rel.vol00+10.par2", Size: estVolSize},
			},
			dead: 11, wantOK: false, wantCap: 10, wantReasonH: "only 10 recovery slices retained, need at least 11",
		},
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) {
			if err := u.AddNZBForTest(&storage.NZB{
				ID: c.id, Name: c.id,
				Par2Source: []storage.PostedFileRef{{Name: "movie.mkv"}},
				Par2Files:  c.files,
			}); err != nil {
				t.Fatalf("AddNZBForTest: %v", err)
			}
			for i := 0; i < c.dead; i++ {
				if err := store.RecordDead(c.id, "movie.mkv", i*3, fmt.Sprintf("<%s-%d@test>", c.id, i), 700_000); err != nil {
					t.Fatalf("RecordDead: %v", err)
				}
			}
			ok, reason := p.Availability(c.id)
			if ok != c.wantOK {
				t.Errorf("Availability = %v (%q), want %v", ok, reason, c.wantOK)
			}
			if c.wantReasonH != "" && !strings.Contains(reason, c.wantReasonH) {
				t.Errorf("Availability reason %q, want it to contain %q", reason, c.wantReasonH)
			}
			if got := p.par2RecoveryCapacity(c.id); got != c.wantCap {
				t.Errorf("par2RecoveryCapacity = %d, want %d", got, c.wantCap)
			}
		})
	}
}

// Numbered volumes of one size ("rel.vol-01.par2", "rel.vol-02.par2") are
// one size step each, so the census counts one slice per volume, and
// recountSizedVolumes skipped them (they were not marked sized): the early
// gate after the index parse declined on the census. Marked sized, they are
// recounted from the slice size. A doubling numbered set (North Glen's, see
// TestCensusPar2VolumesNumberedWithoutRange) is not marked.
func TestCensusNumberedEqualSizeVolumesAreRecounted(t *testing.T) {
	files := []storage.Par2FileRef{
		{Name: "rel.par2", Size: estIndex},
		{Name: "rel.vol-01.par2", Size: estVolSize},
		{Name: "rel.vol-02.par2", Size: estVolSize},
	}
	vols, idx := censusPar2Volumes(files)
	if len(vols) != 2 || len(idx) != 1 || vols[0].count != 1 || vols[1].count != 1 {
		t.Fatalf("census: vols %+v, index %+v; want two volumes of 1 slice and rel.par2", vols, idx)
	}
	out := recountSizedVolumes(vols, files, estSlice)
	for _, v := range out {
		if v.count < estHeld || v.count > estHeld+1 {
			t.Errorf("%s recounted at %d slices, want %d (at most one over)", v.ref.Name, v.count, estHeld)
		}
	}

	doubling := []storage.Par2FileRef{
		{Name: "SP.vol-01.par2", Size: 37396},
		{Name: "SP.vol-02.par2", Size: 806026},
		{Name: "SP.vol-03.par2", Size: 1611406},
		{Name: "SP.vol-04.par2", Size: 3184808},
	}
	dvols, _ := censusPar2Volumes(doubling)
	for _, v := range dvols {
		if v.sized {
			t.Errorf("%s marked sized in a doubling numbered set", v.ref.Name)
		}
	}

	// Equal volumes with the parser's estimated sizes (tens of bytes
	// apart), and a lone volume, are recounted too.
	estSize := estVolSize
	for name, files := range map[string][]storage.Par2FileRef{
		"estimated": {
			{Name: "rel.par2", Size: estIndex},
			{Name: "rel.vol-01.par2", Size: estSize + 74},
			{Name: "rel.vol-02.par2", Size: estSize + 73},
			{Name: "rel.vol-03.par2", Size: estSize + 81},
		},
		"single": {
			{Name: "rel.par2", Size: estIndex},
			{Name: "rel.vol-01.par2", Size: estSize},
		},
	} {
		vols, _ := censusPar2Volumes(files)
		if len(vols) != len(files)-1 {
			t.Fatalf("%s: census vols %+v, want %d", name, vols, len(files)-1)
		}
		for _, v := range recountSizedVolumes(vols, files, estSlice) {
			if !v.sized || v.count < estHeld || v.count > estHeld+1 {
				t.Errorf("%s: %s sized=%v recounted at %d slices, want sized and %d (at most one over)", name, v.ref.Name, v.sized, v.count, estHeld)
			}
		}
	}
}

// The census on a record stored the way an import stores it: the real
// parser estimates every PAR2 file's size from its last article's wire
// bytes, so equal-size volumes come out tens of bytes apart, and the same
// posting with exact sizes (fx.nzb) as the control. Three posted files of
// unique lengths with 16 KiB articles; the PAR2 articles are 16 KiB too, so
// the parser takes them for the posting's article size and estimates.
var censusPosted = []struct {
	name string
	size int
}{
	{p2eRelease + ".alpha.mkv", 3 << 20},
	{p2eRelease + ".bravo.mkv", 3<<20 + 200<<10},
	{p2eRelease + ".charlie.mkv", 1 << 20},
}

const censusArticle = 16384

// buildCensusFixture writes censusPosted, runs par2cmdline with args over
// all three, renames PAR2 file i (the index first, then volumes by name)
// with rename (nil keeps par2cmdline's names) before the articles are cut,
// so the NZB, the yEnc headers and the parsed record agree, and serves the
// result on one fake server. Skips without par2cmdline.
func buildCensusFixture(t *testing.T, rename func(i int) string, args ...string) (*p2eServer, *p2eFixture) {
	t.Helper()
	bin, err := exec.LookPath("par2")
	if err != nil {
		t.Skip("par2 (par2cmdline) not installed")
	}
	dir := t.TempDir()
	fx := &p2eFixture{dir: dir, all: map[string]*p2eArticle{}}
	cmdArgs := append(append([]string{"create", "-q", "-q"}, args...), p2eRelease+".par2")
	rng := rand.New(rand.NewSource(20261123))
	for _, p := range censusPosted {
		d := make([]byte, p.size)
		rng.Read(d)
		if err := os.WriteFile(filepath.Join(dir, p.name), d, 0o644); err != nil {
			t.Fatal(err)
		}
		fx.posted = append(fx.posted, &p2eFile{name: p.name, data: d})
		cmdArgs = append(cmdArgs, p.name)
	}
	cmd := exec.Command(bin, cmdArgs...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("par2 create: %v: %s", err, out)
	}
	names, err := filepath.Glob(filepath.Join(dir, "*.par2"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(names, func(i, j int) bool {
		vi, vj := strings.Contains(names[i], ".vol"), strings.Contains(names[j], ".vol")
		if vi != vj {
			return !vi
		}
		return names[i] < names[j]
	})
	for i, path := range names {
		d, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		name := filepath.Base(path)
		if rename != nil {
			name = rename(i)
		}
		fx.par2 = append(fx.par2, &p2eFile{name: name, data: d, isPar2: true})
	}
	for _, f := range append(append([]*p2eFile(nil), fx.posted...), fx.par2...) {
		f.cutSized(fx.all, censusArticle)
	}
	p2eStartClock(t)
	return p2eServeFixture(t, 1, fx)[0], fx
}

// censusObfuscated gives PAR2 file i a random-looking hex name.
func censusObfuscated(i int) string {
	return fmt.Sprintf("%08x%08x.par2", 0x7e570000+i*7919, 0xfeed^(i*104729))
}

// censusNumbered names PAR2 file 0 "p2e.par2" and file i "p2e.vol-NN.par2"
// (no slice range in the name).
func censusNumbered(i int) string {
	if i == 0 {
		return "p2e.par2"
	}
	return fmt.Sprintf("p2e.vol-%02d.par2", i)
}

// censusArr is a fake Arr that answers 404 and counts requests: a re-grab
// looks the release up there.
type censusArr struct {
	mu   sync.Mutex
	reqs []string
}

func (a *censusArr) requests() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.reqs...)
}

// censusRun is one urgent pass over seven dead articles, one slice each,
// recorded dead and gone (430) on the server, so only parity rebuilds them.
// It returns the pre-pass checks, the outcome, the early-gate decline lines
// and the fake Arr's requests.
func censusRun(t *testing.T, srv *p2eServer, fx *p2eFixture, nzb *storage.NZB) (avail bool, reason string, capacity int, o p2eOutcome, early int, reqs []string) {
	t.Helper()
	avail, reason, capacity, o, early, reqs, _ = censusRunHarness(t, srv, fx, nzb, nil)
	return avail, reason, capacity, o, early, reqs
}

// censusRunHarness is censusRun, also returning the harness (for its logs).
// setup, when set, runs after the harness has reset the server's behaviour
// and before the pass.
func censusRunHarness(t *testing.T, srv *p2eServer, fx *p2eFixture, nzb *storage.NZB, setup func()) (avail bool, reason string, capacity int, o p2eOutcome, early int, reqs []string, h *p2eHarness) {
	t.Helper()
	h = newP2eHarnessNZB(t, srv, fx, nzb)
	if setup != nil {
		setup()
	}
	a := &censusArr{}
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		a.reqs = append(a.reqs, r.Method+" "+r.URL.Path)
		a.mu.Unlock()
		http.NotFound(w, r)
	}))
	t.Cleanup(arrSrv.Close)
	h.p.manager.arr.AddOrUpdate(arr.New("p2e", arrSrv.URL, "token", false, nil, "", ""))

	for _, p := range fx.posted {
		found := false
		for _, f := range nzb.Files {
			found = found || f.Name == p.name
		}
		if !found {
			t.Fatalf("posted %s is not a file of the record", p.name)
		}
	}
	x, y, z := fx.posted[0], fx.posted[1], fx.posted[2]
	dead := []p2eSeg{{x, 20}, {x, 40}, {x, 60}, {y, 20}, {y, 40}, {y, 60}, {z, 20}}
	h.recordDead(dead...)
	for _, s := range dead {
		srv.set(s.file.ids[s.idx], p2eNotFound)
	}
	if n, _ := h.p.pendingDeadSegments(nzb.ID); n != len(dead) {
		t.Fatalf("%d dead segments recorded, want %d: %v", n, len(dead), h.notes)
	}
	avail, reason = h.p.Availability(nzb.ID)
	capacity = h.p.par2RecoveryCapacity(nzb.ID)
	o = h.run(nil)
	for _, ln := range h.logs.lines() {
		if m, _ := ln["message"].(string); strings.Contains(m, "early arithmetic check") {
			early++
		}
	}
	var sizes []string
	for _, f := range nzb.Par2Files {
		sizes = append(sizes, fmt.Sprintf("%s=%d", f.Name, f.Size))
	}
	t.Logf("par2 sizes %s; Availability=%v %q capacity=%d; pass msg=%q class=%s err=%q patched=%d mismatch=%d",
		strings.Join(sizes, " "), avail, reason, capacity, o.LogMsg, o.Class, o.Err, o.Patched, o.Mismatch)
	return avail, reason, capacity, o, early, a.requests(), h
}

// wantCensusRepaired fails unless the pass rebuilt all seven dead articles
// byte-exact without declining at the early gate or calling the Arr.
func wantCensusRepaired(t *testing.T, o p2eOutcome, early int, reqs []string) {
	t.Helper()
	if o.LogMsg != "par2 repair completed" || o.Mismatch != 0 || o.Patched != 7 {
		t.Errorf("pass did not repair the 7 dead segments: msg=%q class=%s err=%q patched=%d mismatch=%d", o.LogMsg, o.Class, o.Err, o.Patched, o.Mismatch)
	}
	if early != 0 {
		t.Errorf("early arithmetic check declined %d time(s)", early)
	}
	if len(reqs) > 0 {
		t.Errorf("Arr called (a re-grab): %v", reqs)
	}
}

// Three equal volumes of 10 slices (par2 -c30 -n3 -u), 30 slices for seven
// dead articles. On the parsed record the volumes' estimated sizes differ by
// a few bytes: numbered ones were not recounted and the early gate ended a
// repairable pass terminal (an urgent re-grab), and the checks before a pass
// counted 3-5 slices (Availability false, the sticky-failed sampler
// re-grabbing). Now they count as one size: unknown before the pass,
// recounted inside it. Named volumes are exact either way.
func TestEqualSizeVolumesWithEstimatedSizes(t *testing.T) {
	for _, c := range []struct {
		name    string
		rename  func(int) string
		wantCap int
	}{{"named", nil, 30}, {"numbered", censusNumbered, -1}, {"obfuscated", censusObfuscated, -1}} {
		for _, parsed := range []bool{false, true} {
			kind := map[bool]string{false: "exact", true: "parsed"}[parsed]
			t.Run(c.name+"/"+kind, func(t *testing.T) {
				srv, fx := buildCensusFixture(t, c.rename, "-s16384", "-c30", "-n3", "-u")
				nzbID := "census-equal-" + c.name + "-" + kind
				nzb := fx.nzb(nzbID)
				if parsed {
					nzb = parseThroughServer(t, fx, nzbID)
				}
				if len(nzb.Par2Files) != 4 {
					t.Fatalf("record has %d PAR2 files, want 4", len(nzb.Par2Files))
				}
				avail, reason, capacity, o, early, reqs := censusRun(t, srv, fx, nzb)
				if !avail {
					t.Errorf("Availability refuses 30 recovery slices for 7 dead: %q", reason)
				}
				if capacity != c.wantCap {
					t.Errorf("par2RecoveryCapacity = %d, want %d", capacity, c.wantCap)
				}
				wantCensusRepaired(t, o, early, reqs)
			})
		}
	}
}

// One recovery volume of 10 slices (par2 -c10 -n1) on the parsed record:
// numbered or obfuscated, its own size was the size step and it counted one
// slice, so a numbered one ended the pass terminal at the early gate and
// both were "not repairable" before the pass. Now the estimate is unknown
// and the pass counts the volume from the parsed slice size. A named volume
// is exact (10).
func TestSingleRecoveryVolumeIsCountedFromTheSliceSize(t *testing.T) {
	for _, c := range []struct {
		name    string
		rename  func(int) string
		wantCap int
	}{{"named", nil, 10}, {"numbered", censusNumbered, -1}, {"obfuscated", censusObfuscated, -1}} {
		t.Run(c.name, func(t *testing.T) {
			srv, fx := buildCensusFixture(t, c.rename, "-s16384", "-c10", "-n1")
			nzb := parseThroughServer(t, fx, "census-single-"+c.name)
			if len(nzb.Par2Files) != 2 {
				t.Fatalf("record has %d PAR2 files, want 2", len(nzb.Par2Files))
			}
			avail, reason, capacity, o, early, reqs := censusRun(t, srv, fx, nzb)
			if !avail {
				t.Errorf("Availability refuses a 10-slice volume for 7 dead: %q", reason)
			}
			if capacity != c.wantCap {
				t.Errorf("par2RecoveryCapacity = %d, want %d", capacity, c.wantCap)
			}
			wantCensusRepaired(t, o, early, reqs)
		})
	}
}

// An obfuscated posting whose record lacks the index file: three equal
// volumes, none twice the smallest, so the estimate found no step and
// counted 0 slices (Availability false, capacity 0: any damage re-grabbed).
// Now it is unknown; the pass parses the volumes and repairs.
func TestObfuscatedPostingWithoutIndexIsUnknown(t *testing.T) {
	srv, fx := buildCensusFixture(t, censusObfuscated, "-s16384", "-c30", "-n3", "-u")
	nzb := parseThroughServer(t, fx, "census-noindex")
	index := fx.par2[0].name
	kept := nzb.Par2Files[:0]
	for _, f := range nzb.Par2Files {
		if f.Name != index {
			kept = append(kept, f)
		}
	}
	if len(kept) != 3 {
		t.Fatalf("record keeps %d PAR2 files without the index, want 3", len(kept))
	}
	nzb.Par2Files = kept
	avail, reason, capacity, o, early, reqs := censusRun(t, srv, fx, nzb)
	if !avail {
		t.Errorf("Availability refuses 30 recovery slices for 7 dead: %q", reason)
	}
	if capacity != -1 {
		t.Errorf("par2RecoveryCapacity = %d, want -1", capacity)
	}
	wantCensusRepaired(t, o, early, reqs)
}
