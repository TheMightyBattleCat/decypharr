package manager

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/usenet/par2"
)

// A batch of recovery volumes is the smallest run that covers the
// shortfall, often one volume. When it is gone (STAT says present, BODY
// 430s, so the STAT check keeps it in the list) the fetch adds nothing, and
// the search used to end there: the first fetch went to the "no recovery"
// gate and a top-up stopped, both terminal with live volumes never asked.
// The search must go on to the next batch until the damage is covered,
// every volume was asked, or three volumes in a row were gone. Once a
// volume is gone, the next batch takes spare volumes, so the wave that
// would make the run three also asks one live candidate past it.

func TestFetchMoreVolumes_GoneBatchGoesOnToTheNextBatch(t *testing.T) {
	// Five volumes of 10 slices, 7 needed, v0 and v1 gone: the first batch
	// is v0 alone; after it, the next is v1 plus two spares (v2, v3).
	vols := []par2Volume{
		makeTestVol("v0.par2", 10, "a@news"),
		makeTestVol("v1.par2", 10, "b@news"),
		makeTestVol("v2.par2", 10, "c@news"),
		makeTestVol("v3.par2", 10, "d@news"),
		makeTestVol("v4.par2", 10, "e@news"),
	}
	fetch := mockVolumeFetch(
		map[string][]byte{"c@news": []byte("d2"), "d@news": []byte("d3"), "e@news": []byte("d4")},
		map[string]bool{"a@news": true, "b@news": true},
	)
	for _, c := range []struct {
		maxConc  int
		wantNext int
		want     []string
	}{
		{1, 3, []string{"v2.par2"}},            // one per wave: v2 covers the 7
		{2, 3, []string{"v2.par2"}},            // wave v1 v2: v2 covers the 7
		{3, 4, []string{"v2.par2", "v3.par2"}}, // the second batch's one wave
	} {
		next, fetched, sources, added, run, err := fetchVolumeBatch(
			context.Background(), parallelFetchNopLogger, fetch, vols, 0, 7, 0, nil, "test-entry", c.maxConc)
		if err != nil {
			t.Fatalf("maxConc %d: %v", c.maxConc, err)
		}
		got := sourceNames(sources)
		if added != len(c.want) || next != c.wantNext || fetched != uint32(10*len(c.want)) || run != 0 ||
			strings.Join(got, ",") != strings.Join(c.want, ",") {
			t.Errorf("maxConc %d: next=%d fetched=%d added=%d run=%d sources=%v, want next=%d sources=%v run=0",
				c.maxConc, next, fetched, added, run, got, c.wantNext, c.want)
		}
	}
}

func TestFetchMoreVolumes_ThreeGoneAcrossBatchesStops(t *testing.T) {
	// The run of gone volumes is carried from one batch to the next: v0
	// (the first batch), v1 and v2 make three in a row, so v3 and v4 are
	// not asked when they come one per wave.
	vols := []par2Volume{
		makeTestVol("v0.par2", 10, "a@news"),
		makeTestVol("v1.par2", 10, "b@news"),
		makeTestVol("v2.par2", 10, "c@news"),
		makeTestVol("v3.par2", 10, "d@news"),
		makeTestVol("v4.par2", 10, "e@news"),
	}
	fetch := mockVolumeFetch(
		map[string][]byte{"d@news": []byte("d3"), "e@news": []byte("d4")},
		map[string]bool{"a@news": true, "b@news": true, "c@news": true},
	)
	next, _, sources, added, run, err := fetchVolumeBatch(
		context.Background(), parallelFetchNopLogger, fetch, vols, 0, 7, 0, nil, "test-entry", 1)
	if err != nil {
		t.Fatal(err)
	}
	if next != 3 || added != 0 || len(sources) != 0 || run != par2RecoveryMaxConsecutiveNotFound {
		t.Errorf("next=%d added=%d sources=%v run=%d, want 3/0/[]/%d", next, added, sourceNames(sources), run, par2RecoveryMaxConsecutiveNotFound)
	}
}

func TestFetchMoreVolumes_ThreeGoneAtTheStartReachesALiveVolume(t *testing.T) {
	// v0 v1 v2 gone, 7 needed of five 10-slice volumes. The first batch is
	// v0 alone; once it is gone the next batch is v1 plus two spares, so
	// when those three land in one wave v3 is asked in the same wave that
	// makes the run three, and covers the 7. With two per wave the run
	// reaches three at the end of wave v1 v2 and the search stops.
	vols := []par2Volume{
		makeTestVol("v0.par2", 10, "a@news"),
		makeTestVol("v1.par2", 10, "b@news"),
		makeTestVol("v2.par2", 10, "c@news"),
		makeTestVol("v3.par2", 10, "d@news"),
		makeTestVol("v4.par2", 10, "e@news"),
	}
	fetch := mockVolumeFetch(
		map[string][]byte{"d@news": []byte("d3"), "e@news": []byte("d4")},
		map[string]bool{"a@news": true, "b@news": true, "c@news": true},
	)
	for _, c := range []struct {
		maxConc  int
		wantNext int
		wantRun  int
		want     []string
	}{
		{2, 3, par2RecoveryMaxConsecutiveNotFound, nil},
		{3, 4, 0, []string{"v3.par2"}},
		{8, 4, 0, []string{"v3.par2"}},
	} {
		next, fetched, sources, added, run, err := fetchVolumeBatch(
			context.Background(), parallelFetchNopLogger, fetch, vols, 0, 7, 0, nil, "test-entry", c.maxConc)
		if err != nil {
			t.Fatalf("maxConc %d: %v", c.maxConc, err)
		}
		got := sourceNames(sources)
		if added != len(c.want) || next != c.wantNext || fetched != uint32(10*len(c.want)) || run != c.wantRun ||
			strings.Join(got, ",") != strings.Join(c.want, ",") {
			t.Errorf("maxConc %d: next=%d fetched=%d added=%d run=%d sources=%v, want next=%d run=%d sources=%v",
				c.maxConc, next, fetched, added, run, got, c.wantNext, c.wantRun, c.want)
		}
	}
}

func TestTopUpParsedRecoveryGoesPastAGoneBatch(t *testing.T) {
	indexOnly := par2FixtureBytes(t, "fixture.par2")
	idx, err := par2.ParseIndex(context.Background(), []par2.Source{{Name: "fixture.par2", Data: indexOnly}})
	if err != nil {
		t.Fatalf("seed ParseIndex: %v", err)
	}
	// 3 slices wanted: the first batch is gone0, then gone1 plus two
	// spares; the three real volumes (1 + 2 + 2 slices) come after them.
	vols := []par2Volume{
		makeTestVol("gone0.par2", 3, "gone0@news"),
		makeTestVol("gone1.par2", 3, "gone1@news"),
		makeTestVol("real0.par2", 1, "real0@news"),
		makeTestVol("real1.par2", 2, "real1@news"),
		makeTestVol("real3.par2", 2, "real3@news"),
	}
	fetch := mockVolumeFetch(map[string][]byte{
		"real0@news": par2FixtureBytes(t, "fixture.vol0+1.par2"),
		"real1@news": par2FixtureBytes(t, "fixture.vol1+2.par2"),
		"real3@news": par2FixtureBytes(t, "fixture.vol3+2.par2"),
	}, map[string]bool{"gone0@news": true, "gone1@news": true})
	sources := []par2.Source{{Name: "fixture.par2", Data: indexOnly}}
	gotIdx, next, _, err := topUpParsedRecovery(
		context.Background(), parallelFetchNopLogger, fetch, nil, vols, 0, 3, idx, sources, "entry", 4, nil)
	if err != nil {
		t.Fatalf("topUpParsedRecovery: %v", err)
	}
	if len(gotIdx.Recovery) < 3 {
		t.Errorf("parsed recovery slices = %d after volume %d, want >= 3 (live volumes after a gone batch)", len(gotIdx.Recovery), next)
	}
}

// goneVolumeRun is one pass over dead, recorded dead and gone (430) on the
// server, with the PAR2 volumes at positions gone of the fetch order (the
// order censusPar2Volumes puts them in) answering STAT 223 and BODY 430,
// and found gone on the server but not recorded (the pass's own STAT sweep
// finds them). It fails if any volume is asked twice, and returns the
// outcome and the fake Arr's requests.
func goneVolumeRun(t *testing.T, args []string, indexGone bool, gone []int, dead, found func(fx *p2eFixture) []p2eSeg) (p2eOutcome, []string) {
	t.Helper()
	srv, fx := buildCensusFixture(t, nil, args...)
	nzb := fx.nzb("gone-vols-" + strings.ReplaceAll(t.Name(), "/", "-"))
	vols, _ := censusPar2Volumes(nzb.Par2Files)
	byName := map[string]*p2eFile{}
	for _, f := range fx.par2 {
		byName[f.name] = f
	}
	var order []*p2eFile
	var names []string
	for _, v := range vols {
		f := byName[v.ref.Name]
		if f == nil {
			t.Fatalf("volume %s is not a fixture file", v.ref.Name)
		}
		order = append(order, f)
		names = append(names, short(f.name))
	}
	t.Logf("fetch order %v, gone %v", names, gone)

	h := newP2eHarnessNZB(t, srv, fx, nzb) // resets the server's behaviour
	a := &censusArr{}
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		a.reqs = append(a.reqs, r.Method+" "+r.URL.Path)
		a.mu.Unlock()
		http.NotFound(w, r)
	}))
	t.Cleanup(arrSrv.Close)
	h.p.manager.arr.AddOrUpdate(arr.New("p2e", arrSrv.URL, "token", false, nil, "", ""))

	if indexGone {
		for _, id := range fx.par2[0].ids {
			srv.set(id, p2eNotFound)
		}
	}
	for _, i := range gone {
		for _, id := range order[i].ids {
			srv.set(id, p2eStatLie)
		}
	}
	d := dead(fx)
	h.recordDead(d...)
	for _, s := range d {
		srv.set(s.file.ids[s.idx], p2eNotFound)
	}
	if found != nil {
		for _, s := range found(fx) {
			srv.set(s.file.ids[s.idx], p2eNotFound)
		}
	}
	o := h.run(nil)
	var bodies []string
	for i, v := range order {
		n := srv.bodyCount(v.ids[0])
		bodies = append(bodies, fmt.Sprintf("v%d=%d", i, n))
		if n > 1 {
			t.Errorf("volume v%d (%s) asked %d times", i, short(v.name), n)
		}
	}
	for _, ln := range h.logs.lines() {
		if m, _ := ln["message"].(string); m == "par2: recovery volume fetch complete" {
			t.Logf("fetch: attempted=%v fetched=%v not_found=%v slices=%v needed=%v",
				ln["volumes_attempted"], ln["volumes_fetched"], ln["volumes_not_found"], ln["slices_fetched"], ln["needed"])
		}
	}
	t.Logf("volume BODY counts %s; pass msg=%q class=%s err=%q patched=%d mismatch=%d",
		strings.Join(bodies, " "), o.LogMsg, o.Class, o.Err, o.Patched, o.Mismatch)
	return o, a.requests()
}

func sevenDead(fx *p2eFixture) []p2eSeg {
	x, y, z := fx.posted[0], fx.posted[1], fx.posted[2]
	return []p2eSeg{{x, 20}, {x, 40}, {x, 60}, {y, 20}, {y, 40}, {y, 60}, {z, 20}}
}

func wantGoneVolumesRepaired(t *testing.T, o p2eOutcome, reqs []string, dead int) {
	t.Helper()
	if o.LogMsg != "par2 repair completed" || o.Mismatch != 0 || o.Patched != dead {
		t.Errorf("pass did not rebuild the %d dead segments: msg=%q class=%s err=%q patched=%d mismatch=%d",
			dead, o.LogMsg, o.Class, o.Err, o.Patched, o.Mismatch)
	}
	if len(reqs) > 0 {
		t.Errorf("Arr called (a re-grab): %v", reqs)
	}
}

// The first fetch of a pass: its batch, or the batch and the volume after
// it, gone. Equal volumes are 5 of 10 slices (par2 -c50 -n5 -u), the other
// set 1, 2, 4, 8 and 16 slices (par2 -c31). With the last three volumes of
// the exponential set gone, 3 live slices cannot cover 7, and with every
// volume gone nothing can: both stay terminal.
func TestPar2FirstFetchGoesPastGoneVolumes(t *testing.T) {
	equal := []string{"-s16384", "-c50", "-n5", "-u"}
	expo := []string{"-s16384", "-c31"}
	oneDead := func(fx *p2eFixture) []p2eSeg { return []p2eSeg{{fx.posted[0], 20}} }
	for _, c := range []struct {
		name      string
		args      []string
		indexGone bool
		gone      []int
		dead      func(fx *p2eFixture) []p2eSeg
		terminal  bool
	}{
		{"equal/start-2gone", equal, false, []int{0, 1}, sevenDead, false},
		{"equal/start-3gone", equal, false, []int{0, 1, 2}, sevenDead, false},
		{"equal/start-2gone-no-index", equal, true, []int{0, 1}, sevenDead, false},
		{"expo/start-2gone-1dead", expo, false, []int{0, 1}, oneDead, false},
		{"expo/end-3gone", expo, false, []int{2, 3, 4}, sevenDead, true},
		{"expo/all-gone", expo, false, []int{0, 1, 2, 3, 4}, sevenDead, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			o, reqs := goneVolumeRun(t, c.args, c.indexGone, c.gone, c.dead, nil)
			if c.terminal {
				if o.Class != "terminal" {
					t.Errorf("pass ended %q class %q (err %q), want terminal: the live volumes cannot cover the damage", o.LogMsg, o.Class, o.Err)
				}
				return
			}
			wantGoneVolumesRepaired(t, o, reqs, len(c.dead(fx0(c.dead))))
		})
	}
}

// fx0 counts a dead list's segments without a fixture: every list here
// names fixed positions, so a stand-in fixture with three posted files of
// enough articles gives the same length.
func fx0(dead func(fx *p2eFixture) []p2eSeg) *p2eFixture {
	fx := &p2eFixture{}
	for i := 0; i < 3; i++ {
		fx.posted = append(fx.posted, &p2eFile{})
	}
	return fx
}

// Mid-pass: three dead articles recorded and twenty more gone on the server
// and found by the pass's own STAT sweep, so k (23) outgrows the first fetch
// (v0 v1, 20 slices of 6 x 10, par2 -c60 -n6 -u) and the round tops it up.
// Its batch v2 v3 is gone; v4 and v5 hold the 20 slices still needed.
func TestPar2TopUpGoesPastGoneVolumes(t *testing.T) {
	args := []string{"-s16384", "-c60", "-n6", "-u"}
	dead := func(fx *p2eFixture) []p2eSeg {
		a := fx.posted[0]
		return []p2eSeg{{a, 20}, {a, 40}, {a, 60}}
	}
	found := func(fx *p2eFixture) []p2eSeg {
		var out []p2eSeg
		for i := 100; i < 120; i++ {
			out = append(out, p2eSeg{fx.posted[0], i})
		}
		return out
	}
	for _, c := range []struct {
		name string
		gone []int
	}{{"topup-2gone", []int{2, 3}}, {"none-gone", nil}} {
		t.Run(c.name, func(t *testing.T) {
			o, reqs := goneVolumeRun(t, args, false, c.gone, dead, found)
			wantGoneVolumesRepaired(t, o, reqs, 23)
		})
	}
}
