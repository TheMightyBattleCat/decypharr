package manager

import (
	"context"
	"fmt"
	"net"
	"sort"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// p2eClosedPort returns a local port nothing listens on.
func p2eClosedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// p2ePartialCase is a PAR2 pass whose fetches get a 430 from the fake
// server. With a second provider that cannot be reached, each 430 is
// partial: that provider gave no answer and may hold the article.
type p2ePartialCase struct {
	name  string
	setup func(h *p2eHarness, fx *p2eFixture)
}

func p2ePartialCases() []p2ePartialCase {
	deadNotFound := func(h *p2eHarness) {
		for _, s := range h.dead {
			h.srv.set(s.file.ids[s.idx], p2eNotFound)
		}
	}
	return []p2ePartialCase{
		// Every recovery volume 430: the recovery data looks gone.
		{"recovery_gone", func(h *p2eHarness, fx *p2eFixture) {
			deadNotFound(h)
			for _, v := range fx.par2[1:] {
				for _, id := range v.ids {
					h.srv.set(id, p2eNotFound)
				}
			}
		}},
		// An intact article 430: the damage grows past the recovery budget.
		{"intact_gone", func(h *p2eHarness, fx *p2eFixture) {
			deadNotFound(h)
			h.srv.set(fx.posted[1].ids[2], p2eNotFound)
		}},
		{"intact_gone_twice", func(h *p2eHarness, fx *p2eFixture) {
			deadNotFound(h)
			h.srv.set(fx.posted[1].ids[1], p2eNotFound)
			h.srv.set(fx.posted[1].ids[4], p2eNotFound)
		}},
	}
}

func runP2ePartialCase(t *testing.T, srv *p2eServer, fx *p2eFixture, i int, c p2ePartialCase) (p2eOutcome, bool) {
	t.Helper()
	nzb := fx.nzb(fmt.Sprintf("p2e-pnf-%02d", i))
	nzb.ContentHash = fmt.Sprintf("p2e-pnf-hash-%02d", i)
	h := newP2eHarnessNZB(t, srv, fx, nzb)
	h.recordDead(p2eSeg{fx.posted[0], 1}, p2eSeg{fx.posted[0], 3})
	c.setup(h, fx)
	h.warmup()
	o := h.run(nil)
	return o, h.u.PostingDeadForTest(h.nzbID)
}

// A 430 while one provider gave no answer proves nothing against the
// posting: the pass must not end terminal, and the posting must not be
// recorded dead (which would refuse the next import of it).
func TestPar2PartialNotFoundPassIsNotTerminal(t *testing.T) {
	servers, fx := newP2eEnv(t, 1)
	cfg := config.Get()
	cfg.Usenet.Providers = append(cfg.Usenet.Providers,
		config.UsenetProvider{Host: "localhost", Port: p2eClosedPort(t), MaxConnections: 8, Priority: 2})

	for i, c := range p2ePartialCases() {
		t.Run(c.name, func(t *testing.T) {
			o, dead := runP2ePartialCase(t, servers[0], fx, i, c)
			if o.LogMsg != "par2 repair unavailable" {
				t.Fatalf("outcome %q (err %q), want the pass to fail this time", o.LogMsg, o.Err)
			}
			if o.Class == "terminal" || strings.Contains(o.State, "terminal=true") {
				t.Errorf("pass ended terminal with a provider unasked: class=%q state=%s err=%q", o.Class, o.State, o.Err)
			}
			if dead {
				t.Errorf("posting recorded dead with a provider unasked (err %q)", o.Err)
			}
		})
	}
}

// The same damage with every provider answering 430 is confirmed: the pass
// ends terminal and the posting is recorded dead, as before. The two intact
// articles answer STAT but not BODY, so the pass finds them gone while
// reading, as it does above with the unreachable provider (whose STAT
// sweep cannot settle them).
func TestPar2CompleteNotFoundStillMarksPostingDead(t *testing.T) {
	servers, fx := newP2eEnv(t, 1)
	c := p2ePartialCase{"intact_gone_twice", func(h *p2eHarness, fx *p2eFixture) {
		for _, s := range h.dead {
			h.srv.set(s.file.ids[s.idx], p2eNotFound)
		}
		h.srv.set(fx.posted[1].ids[1], p2eStatLie)
		h.srv.set(fx.posted[1].ids[4], p2eStatLie)
	}}
	o, dead := runP2ePartialCase(t, servers[0], fx, 0, c)
	if o.Class != "terminal" {
		t.Fatalf("confirmed missing damage: class=%q state=%s err=%q, want terminal", o.Class, o.State, o.Err)
	}
	if !dead {
		t.Fatalf("confirmed missing damage did not record the posting dead (err %q)", o.Err)
	}
}

func par2PartialNotFoundErr(err error) error {
	return &nntp.PartialNotFoundError{Err: err, Unasked: []string{"unreachable"}}
}

// The classifier calls a 430 terminal before it looks at any class tag. A
// partial one must not take that path, bare or under the geometry probe's
// transient-tagged "left unpatched" error.
func TestClassifyPar2FailurePartialNotFoundNotTerminal(t *testing.T) {
	geometry := func(cause error) error {
		return par2Failf(par2Transient, "2 dead segment(s) left unpatched: article boundaries of %q were not measured, so a patch cannot be placed: %w", "a.mkv", cause)
	}
	for name, err := range map[string]error{
		"bare":     par2PartialNotFoundErr(par2NotFoundErr()),
		"wrapped":  fmt.Errorf("fetch segment 3: %w", par2PartialNotFoundErr(par2NotFoundErr())),
		"geometry": geometry(par2PartialNotFoundErr(par2NotFoundErr())),
	} {
		if c := classifyPar2Failure(err); c.terminal {
			t.Errorf("%s: %q classified terminal (%s)", name, err, c.reason)
		}
	}
	if c := classifyPar2Failure(geometry(par2NotFoundErr())); !c.terminal {
		t.Errorf("geometry probe 430 on every provider: %+v, want terminal", c)
	}
}

// A sweep miss is confirmed only when its body is gone on every provider.
// A not-found while some provider gave no answer is left undecided, and
// not recorded as a bad article.
func TestConfirmStatMissesLeavesPartialNotFoundUndecided(t *testing.T) {
	fetchers, where, _ := confirmFixture(t, 4, map[string]error{
		"a0": par2NotFoundErr(),
		"a1": par2PartialNotFoundErr(par2NotFoundErr()),
		"a3": par2NotFoundErr(),
	})
	got := confirmStatMisses(context.Background(), parallelFetchNopLogger, "e", fetchers, where,
		[]string{"a0", "a1", "a3"}, []string{"liar"}, 3, 64, nil)
	sort.Strings(got)
	if fmt.Sprint(got) != "[a0 a3]" {
		t.Fatalf("confirmed = %v, want [a0 a3]", got)
	}
	if bad := badArticleIndexes(fetchers[[16]byte{1}]); fmt.Sprint(bad) != "[0 3]" {
		t.Fatalf("bad articles = %v, want [0 3]", bad)
	}
}
