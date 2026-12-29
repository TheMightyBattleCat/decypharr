package nntp

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// A late primary is tried after the other primaries that are not measured
// slow, still before the slow ones, and never after a backup.
func TestOrderLate(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "slow", Priority: 2, MaxConnections: 4},
		{Host: "p3", Priority: 3, MaxConnections: 4},
		{Host: "p4", Priority: 4, MaxConnections: 4},
		{Host: "b1", Priority: 5, MaxConnections: 4, Backup: true},
	}
	for _, tc := range []struct {
		name string
		late []string
		slow []string
		want []string // nil: the scan order itself
	}{
		{name: "none late", slow: []string{"slow"}},
		{name: "first primary", late: []string{"p1"}, slow: []string{"slow"}, want: []string{"p3", "p4", "p1", "slow", "b1"}},
		{name: "two, in their own order", late: []string{"p3", "p1"}, slow: []string{"slow"}, want: []string{"p4", "p1", "p3", "slow", "b1"}},
		{name: "nothing slow", late: []string{"p1"}, want: []string{"slow", "p3", "p4", "p1", "b1"}},
		{name: "already last of the fast ones", late: []string{"p4"}, slow: []string{"slow"}},
		{name: "a slow primary", late: []string{"slow"}, slow: []string{"slow"}},
		{name: "a backup", late: []string{"b1"}, slow: []string{"slow"}},
		{name: "every fast primary", late: []string{"p1", "p3", "p4"}, slow: []string{"slow"}},
		{name: "only slow ones left", late: []string{"p1"}, slow: []string{"slow", "p3", "p4"}},
		{name: "not configured", late: []string{"gone"}, slow: []string{"slow"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newBodyTestClient(t, providers)
			for _, p := range providers[:4] {
				setBody(c, p.Host, 40)
			}
			for _, h := range tc.slow {
				setBody(c, h, 1)
				if len(tc.slow) > 1 {
					c.pools[h].body.slow.Store(true)
					c.pools[h].body.changedAt.Store(time.Now().UnixNano())
				}
			}
			scan := freshScan(c, time.Now())
			before := bodyHosts(scan)
			got := c.orderLate(scan, tc.late)
			if tc.want == nil {
				if &got[0] != &scan[0] {
					t.Fatalf("order = %v, want the scan order itself, %v", bodyHosts(got), before)
				}
			} else {
				wantOrder(t, got, tc.want...)
			}
			// The scan order is shared by every acquisition.
			wantOrder(t, scan, before...)
		})
	}
}

// Prefer Faster Servers off means plain priority order, late hosts included.
func TestOrderLatePreferFasterServersOff(t *testing.T) {
	c := newBodyTestClient(t, []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "p2", Priority: 2, MaxConnections: 4},
	})
	on := false
	c.preferFaster = func() bool { return on }
	wantOrder(t, c.orderLate(freshScan(c, time.Now()), []string{"p1"}), "p1", "p2")
	on = true
	wantOrder(t, c.orderLate(freshScan(c, time.Now()), []string{"p1"}), "p2", "p1")
}

// lateClient is a client over two primaries and a backup, each a fake server.
func lateClient(t *testing.T, first, second, backup *fakeNNTP) (*Client, []config.UsenetProvider) {
	t.Helper()
	p1, p2 := twoLocalProviders(t, first, second)
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("LOCALHOST", strconv.Itoa(backup.port())), time.Second)
	if err != nil {
		t.Skipf("LOCALHOST does not reach 127.0.0.1: %v", err)
	}
	_ = conn.Close()
	b := config.UsenetProvider{Host: "LOCALHOST", Port: backup.port(), Priority: 3, MaxConnections: 4, Backup: true}
	providers := []config.UsenetProvider{p1, p2, b}
	return newBodyTestClient(t, providers), providers
}

func fetchLate(c *Client, id string, late ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.ExecuteWithFailover(WithLateHosts(ctx, late), func(conn *Connection) error {
		var out bytes.Buffer
		_, _, err := conn.StreamBodyMeta(id, &out)
		return err
	})
}

// Over connections: the late primary is not asked for an article another
// primary has, is asked before the backup for one the other lacks, and an
// article nobody has is still asked of every provider.
func TestLateHostAskedBeforeBackups(t *testing.T) {
	wire := yencWire([]byte("late host article"), 0)
	first, second, backup := startFakeNNTP(t, 0), startFakeNNTP(t, 0), startFakeNNTP(t, 0)
	first.bodies = map[string]string{"both@test": wire, "first@test": wire}
	second.bodies = map[string]string{"both@test": wire}
	backup.bodies = map[string]string{"both@test": wire, "first@test": wire}
	c, ps := lateClient(t, first, second, backup)
	want := func(when string, a, b, bk int64) {
		t.Helper()
		if first.bodyReqs.Load() != a || second.bodyReqs.Load() != b || backup.bodyReqs.Load() != bk {
			t.Fatalf("%s: BODY requests late=%d other=%d backup=%d, want %d, %d and %d", when,
				first.bodyReqs.Load(), second.bodyReqs.Load(), backup.bodyReqs.Load(), a, b, bk)
		}
	}

	if err := fetchLate(c, "both@test", ps[0].Host); err != nil {
		t.Fatalf("article both have: %v", err)
	}
	want("article both have", 0, 1, 0)
	if err := fetchLate(c, "first@test", ps[0].Host); err != nil {
		t.Fatalf("article only the late primary has: %v", err)
	}
	want("article only the late primary has", 1, 2, 0)

	var nntpErr *Error
	if err := fetchLate(c, "nowhere@test", ps[0].Host); !errors.As(err, &nntpErr) || nntpErr.Type != ErrorTypeArticleNotFound {
		t.Fatalf("article nobody has: err = %v, want article-not-found", err)
	}
	want("article nobody has", 2, 3, 1)
}

// With every connection of the other primary taken, the late one is used at
// once instead of waiting for a free connection or opening a backup's.
func TestLateHostUsedWhenOthersAreFull(t *testing.T) {
	wire := yencWire([]byte("late host article"), 0)
	first, second, backup := startFakeNNTP(t, 0), startFakeNNTP(t, 0), startFakeNNTP(t, 0)
	for _, s := range []*fakeNNTP{first, second, backup} {
		s.bodies = map[string]string{"both@test": wire}
	}
	c, ps := lateClient(t, first, second, backup)
	full := c.pools[ps[1].Host]
	for full.tryAcquireSlot() {
	}
	if err := fetchLate(c, "both@test", ps[0].Host); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if first.bodyReqs.Load() != 1 || second.bodyReqs.Load() != 0 || backup.bodyReqs.Load() != 0 {
		t.Fatalf("BODY requests late=%d other=%d backup=%d, want 1, 0 and 0",
			first.bodyReqs.Load(), second.bodyReqs.Load(), backup.bodyReqs.Load())
	}
	for range ps[1].MaxConnections {
		full.releaseSlot()
	}
}
