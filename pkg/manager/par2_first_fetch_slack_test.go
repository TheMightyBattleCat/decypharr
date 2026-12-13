package manager

import "testing"

// par2VolumesBodied lists the recovery volumes (fx.par2[1:]) of which the
// server answered at least one BODY during the pass.
func par2VolumesBodied(srv *p2eServer, fx *p2eFixture) []string {
	var got []string
	for _, f := range fx.par2[1:] {
		for _, id := range f.ids {
			if srv.bodyCount(id) > 0 {
				got = append(got, f.name)
				break
			}
		}
	}
	return got
}

// Three equal volumes of 10 slices (par2 -c30 -n3 -u) for seven dead
// articles: the first volume covers the repair, so the pass fetches it
// alone. The first fetch used to add a whole slack volume on top of the
// batch that covered the shortfall (two volumes where one did).
func TestPar2FirstFetchTakesNoSlackVolume(t *testing.T) {
	srv, fx := buildCensusFixture(t, nil, "-s16384", "-c30", "-n3", "-u")
	nzb := fx.nzb("first-fetch-no-slack")
	if len(fx.par2) != 4 {
		t.Fatalf("fixture has %d PAR2 files, want 4", len(fx.par2))
	}
	_, _, _, o, early, reqs := censusRun(t, srv, fx, nzb)
	wantCensusRepaired(t, o, early, reqs)
	if got := par2VolumesBodied(srv, fx); len(got) != 1 || got[0] != fx.par2[1].name {
		t.Errorf("recovery volumes fetched = %v, want only %s (it holds 10 slices for 7 dead)", got, fx.par2[1].name)
	}
}

// The same pass when the first volume parses short: several of its articles
// come back whole but half as long, so the recovery packets they carry are
// cut and the volume yields fewer than the seven slices the repair needs.
// With no slack volume in the first fetch, the parsed-slice top-up must
// fetch the next volume (a second fetch) and the pass still completes.
func TestPar2FirstFetchShortParseTopsUp(t *testing.T) {
	srv, fx := buildCensusFixture(t, nil, "-s16384", "-c30", "-n3", "-u")
	nzb := fx.nzb("first-fetch-short-parse")
	vol := fx.par2[1]
	if len(vol.ids) < 8 {
		t.Fatalf("first volume has %d articles, want at least 8", len(vol.ids))
	}
	_, _, _, o, early, reqs, h := censusRunHarness(t, srv, fx, nzb, func() {
		for _, i := range []int{1, 3, 5, 7} {
			srv.set(vol.ids[i], p2eTruncateShort)
		}
	})
	wantCensusRepaired(t, o, early, reqs)
	var fetches []map[string]any
	for _, ln := range h.logs.lines() {
		if m, _ := ln["message"].(string); m == "par2: recovery volume fetch complete" {
			fetches = append(fetches, ln)
			t.Logf("fetch: attempted=%v fetched=%v slices=%v needed=%v",
				ln["volumes_attempted"], ln["volumes_fetched"], ln["slices_fetched"], ln["needed"])
		}
	}
	if len(fetches) < 2 {
		t.Errorf("%d recovery volume fetch(es), want a second one topping up the short parse", len(fetches))
	}
	got := par2VolumesBodied(srv, fx)
	if len(got) < 2 || got[0] != fx.par2[1].name || got[1] != fx.par2[2].name {
		t.Errorf("recovery volumes fetched = %v, want %s topped up with %s", got, fx.par2[1].name, fx.par2[2].name)
	}
}
