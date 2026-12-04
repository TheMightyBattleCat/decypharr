package manager

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/usenet/par2"
)

// p2eSizedPosted is a posted file of the given size for newP2eSizedEnv.
type p2eSizedPosted struct {
	name string
	size int
}

// newP2eSizedEnv is newP2eEnvSets with the posted files given, so a set can
// protect enough data for volumes over par2UnnamedVolumeFloor; rename (nil
// keeps par2cmdline's names) renames PAR2 file i (index files first, then
// volumes by name) before the articles are cut, so the NZB, the yEnc
// headers and the parsed record agree. Skips without par2cmdline.
func newP2eSizedEnv(t *testing.T, posted []p2eSizedPosted, sets []p2eSet, rename func(i int) string) (*p2eServer, *p2eFixture) {
	t.Helper()
	bin, err := exec.LookPath("par2")
	if err != nil {
		t.Skip("par2 (par2cmdline) not installed")
	}
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(20261123))
	fx := &p2eFixture{dir: dir, all: map[string]*p2eArticle{}}
	for _, p := range posted {
		d := make([]byte, p.size)
		rng.Read(d)
		if err := os.WriteFile(filepath.Join(dir, p.name), d, 0o644); err != nil {
			t.Fatal(err)
		}
		fx.posted = append(fx.posted, &p2eFile{name: p.name, data: d})
	}
	for _, set := range sets {
		args := append(append([]string{"create", "-q", "-q"}, set.args...), set.base+".par2")
		for _, i := range set.files {
			args = append(args, fx.posted[i].name)
		}
		cmd := exec.Command(bin, args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("par2 create %s: %v: %s", set.base, err, out)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".par2") {
			names = append(names, e.Name())
		}
	}
	sort.Slice(names, func(i, j int) bool {
		vi, vj := strings.Contains(names[i], ".vol"), strings.Contains(names[j], ".vol")
		if vi != vj {
			return !vi
		}
		return names[i] < names[j]
	})
	for i, nm := range names {
		d, err := os.ReadFile(filepath.Join(dir, nm))
		if err != nil {
			t.Fatal(err)
		}
		name := nm
		if rename != nil {
			name = rename(i)
		}
		fx.par2 = append(fx.par2, &p2eFile{name: name, data: d, isPar2: true})
	}
	for _, f := range fx.posted {
		f.cutSized(fx.all, p2eArticleSize)
	}
	for _, f := range fx.par2 {
		f.cutSized(fx.all, 16384)
	}
	p2eStartClock(t)
	return p2eServeFixture(t, 1, fx)[0], fx
}

// p2eHexName names PAR2 file i with a random-looking hex name.
func p2eHexName(i int) string {
	return fmt.Sprintf("%08x%08x.par2", 0x7e570000+i*7919, 0xfeed^(i*104729))
}

// p2eIsOnlySetOf reports whether PAR2 file f, parsed, belongs to a set
// protecting fx's posted file i alone.
func p2eIsOnlySetOf(fx *p2eFixture, f *p2eFile, i int) bool {
	idx, err := par2.ParseIndex(context.Background(), []par2.Source{{Name: f.name, Data: f.data}})
	if err != nil || len(idx.Files) != 1 {
		return false
	}
	for _, fd := range idx.Files {
		return fd.Name == fx.posted[i].name
	}
	return false
}

// p2eUnseenSearchPass records three segments of posted file 1 dead and gone,
// runs setup (after the harness's reset) and one urgent pass, and returns the
// outcome, the BODY count of each census volume's first article in census
// order, and the requests a fake Arr got.
func p2eUnseenSearchPass(t *testing.T, srv *p2eServer, fx *p2eFixture, name string, setup func(vols []*p2eFile)) (p2eOutcome, []int64, []string) {
	t.Helper()
	nzb := fx.nzb(name)
	census, _ := censusPar2Volumes(nzb.Par2Files)
	var vols []*p2eFile
	for _, v := range census {
		for _, f := range fx.par2 {
			if f.name == v.ref.Name {
				vols = append(vols, f)
			}
		}
	}
	if len(vols) != len(census) {
		t.Fatalf("census volumes %d, fixture files found %d", len(census), len(vols))
	}
	h := newP2eHarnessNZB(t, srv, fx, nzb)
	setup(vols)
	a := &censusArr{}
	arrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		a.reqs = append(a.reqs, r.Method+" "+r.URL.Path)
		a.mu.Unlock()
		http.NotFound(w, r)
	}))
	t.Cleanup(arrSrv.Close)
	h.p.manager.arr.AddOrUpdate(arr.New("p2e", arrSrv.URL, "token", false, nil, "", ""))
	b := fx.posted[1]
	dead := []p2eSeg{{b, 20}, {b, 40}, {b, 60}}
	h.recordDead(dead...)
	for _, s := range dead {
		srv.set(s.file.ids[s.idx], p2eNotFound)
	}
	o := h.run(nil)
	h.report(o)
	asked := make([]int64, len(vols))
	for i, f := range vols {
		asked[i] = srv.bodyCount(f.ids[0])
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return o, asked, append([]string(nil), a.reqs...)
}

// p2eWantRepaired checks a pass completed with patched patches equal to the
// posted bytes and called no Arr.
func p2eWantRepaired(t *testing.T, o p2eOutcome, reqs []string, patched int) {
	t.Helper()
	if o.LogMsg != "par2 repair completed" || o.Mismatch != 0 || o.Patched != patched {
		t.Errorf("want completed with %d patches equal to the posted bytes: msg=%q class=%s err=%q overlay=%s",
			patched, o.LogMsg, o.Class, o.Err, o.Overlay)
	}
	if len(reqs) > 0 {
		t.Errorf("Arr called: %v", reqs)
	}
}

// Three sets, one per posted file, with volumes over par2UnnamedVolumeFloor:
// set A four equal-size volumes, set B one a little larger (so A's come
// first in the census), set C small, its index live (a set seen before the
// search). A's and B's index files are gone; the damage is in B's file.
//
// On an obfuscated posting every volume has its own name, so the search
// could not tell A's volumes from another set's: with A's gone it asked all
// four before B's, and with A's live it asked every one of them after the
// first had shown set A. Grouped by size, A is given up after three gone in
// a row, or seen after one fetched; a named posting is searched by name as
// before. The pass repairs in every case.
func TestPar2UnseenSetSearchGroupsObfuscatedVolumesBySize(t *testing.T) {
	posted := []p2eSizedPosted{
		{p2eRelease + ".alpha.mkv", 17 << 20},
		{p2eRelease + ".bravo.mkv", 6 << 20},
		{p2eRelease + ".charlie.mkv", 1 << 20},
	}
	sets := []p2eSet{
		{base: p2eRelease + ".A", files: []int{0}, args: []string{"-s16384", "-c1040", "-n4", "-u"}}, // 4 x 260 slices
		{base: p2eRelease + ".B", files: []int{1}, args: []string{"-s16384", "-c270", "-n1"}},        // 1 x 270
		{base: p2eRelease + ".C", files: []int{2}, args: []string{"-s16384", "-c4", "-n1"}},          // small, index live
	}
	for _, c := range []struct {
		name   string
		rename func(int) string
		aGone  bool
		wantA  int // of A's four volumes, how many are asked
	}{
		{"named/A-gone", nil, true, 3},
		{"obfuscated/A-gone", p2eHexName, true, 3},
		{"named/A-live", nil, false, 1},
		{"obfuscated/A-live", p2eHexName, false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, fx := newP2eSizedEnv(t, posted, sets, c.rename)
			o, asked, reqs := p2eUnseenSearchPass(t, srv, fx, "p2e-unseen-by-size-"+strings.ReplaceAll(c.name, "/", "-"), func(vols []*p2eFile) {
				// The named census lists C's small volume too, first.
				if len(vols) == 6 {
					vols = vols[1:]
				}
				if len(vols) != 5 {
					t.Fatalf("census found %d volumes over the floor, want 5", len(vols))
				}
				for _, f := range fx.par2 {
					if len(f.data) < 1<<20 && !p2eIsOnlySetOf(fx, f, 2) {
						for _, id := range f.ids {
							srv.set(id, p2eNotFound) // A's and B's index files
						}
					}
				}
				if c.aGone {
					for _, f := range vols[:4] {
						for _, id := range f.ids {
							srv.set(id, p2eStatLie)
						}
					}
				}
			})
			if len(asked) == 6 {
				asked = asked[1:]
			}
			t.Logf("BODY counts of the census volumes' first articles: %v", asked)
			nA := 0
			for i, n := range asked {
				if n > 1 {
					t.Errorf("volume %d asked %d times", i, n)
				}
				if i < 4 && n > 0 {
					nA++
				}
			}
			if nA != c.wantA {
				t.Errorf("asked %d of set A's 4 volumes, want %d", nA, c.wantA)
			}
			if asked[4] == 0 {
				t.Errorf("set B's volume was never asked")
			}
			p2eWantRepaired(t, o, reqs, 3)
		})
	}
}

// Two sets of the same volume size on an obfuscated posting share a size
// group: once set A's first volume is fetched the group is seen, and B's
// volume, last in the census, would be left out. The search takes the next
// untried volume anyway while the damage is unseen, so B's volume is
// fetched and the pass repairs.
func TestPar2UnseenSetSearchSameSizeSetsStillSearched(t *testing.T) {
	posted := []p2eSizedPosted{
		{p2eRelease + ".alpha.mkv", 6 << 20},
		{p2eRelease + ".bravo.mkv", 6 << 20},
		{p2eRelease + ".charlie.mkv", 1 << 20},
	}
	sets := []p2eSet{
		{base: p2eRelease + ".A", files: []int{0}, args: []string{"-s16384", "-c780", "-n3", "-u"}}, // 3 x 260 slices
		{base: p2eRelease + ".B", files: []int{1}, args: []string{"-s16384", "-c260", "-n1"}},       // 1 x 260, same size
		{base: p2eRelease + ".C", files: []int{2}, args: []string{"-s16384", "-c4", "-n1"}},
	}
	srv, fx := newP2eSizedEnv(t, posted, sets, p2eHexName)
	var bVol *p2eFile
	o, asked, reqs := p2eUnseenSearchPass(t, srv, fx, "p2e-unseen-same-size", func(vols []*p2eFile) {
		if len(vols) != 4 {
			t.Fatalf("census found %d volumes, want 4", len(vols))
		}
		for _, f := range vols[1:] {
			if len(f.data) != len(vols[0].data) {
				t.Fatalf("volume sizes differ (%d, %d): fixture is not one size", len(vols[0].data), len(f.data))
			}
		}
		if !p2eIsOnlySetOf(fx, vols[3], 1) {
			t.Fatalf("set B's volume is not last in the census")
		}
		bVol = vols[3]
		for _, f := range fx.par2 {
			if len(f.data) < 1<<20 && !p2eIsOnlySetOf(fx, f, 2) {
				for _, id := range f.ids {
					srv.set(id, p2eNotFound)
				}
			}
		}
	})
	t.Logf("BODY counts of the census volumes' first articles: %v", asked)
	if srv.bodyCount(bVol.ids[0]) == 0 {
		t.Errorf("set B's volume was never asked")
	}
	p2eWantRepaired(t, o, reqs, 3)
}
