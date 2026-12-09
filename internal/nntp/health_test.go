package nntp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"

	"github.com/sirrobot01/decypharr/internal/config"
)

// An event counts in last_hour for the 60 minutes after it and in total for
// good; a bucket reused an hour later starts again from zero.
func TestHealthCountLastHour(t *testing.T) {
	m := int64(time.Minute)
	t0 := 1000 * 60 * m // a whole minute, far from zero
	var h healthCount

	h.add(t0)
	h.add(t0 + 30*m)
	for _, tc := range []struct {
		at   int64
		want int64
	}{
		{t0, 1},
		{t0 + 30*m, 2},
		{t0 + 59*m, 2},
		{t0 + 61*m, 1}, // the first is over an hour old
		{t0 + 91*m, 0},
	} {
		if got := h.lastHour(tc.at); got != tc.want {
			t.Errorf("last hour at +%dm = %d, want %d", (tc.at-t0)/m, got, tc.want)
		}
	}

	// Minute 60 after the first lands in the first's bucket: it must not
	// add to the old count.
	h.add(t0 + 60*m)
	if got := h.lastHour(t0 + 60*m); got != 2 {
		t.Errorf("last hour after reusing a bucket = %d, want 2 (+30m and +60m)", got)
	}
	if got := h.total.Load(); got != 3 {
		t.Errorf("total = %d, want 3", got)
	}
	snap := h.snapshot(t0 + 200*m)
	if snap["total"] != 3 || snap["last_hour"] != 0 {
		t.Errorf("snapshot = %v, want total 3, last_hour 0", snap)
	}
}

// Each kind of refused login lands in its own count; a dial that failed
// below NNTP is no refusal.
func TestNoteLoginRefusalByKind(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"481 bad password", fmt.Errorf("auth: %w", classifyNNTPError(481, "authentication failed")), "login_auth"},
		{"502 account refused", fmt.Errorf("auth: %w", classifyNNTPError(502, "access denied")), "login_auth"},
		{"502 too many connections", fmt.Errorf("auth: %w", classifyNNTPError(502, "Too Many Connections")), "login_conn_limit"},
		{"greeting at the limit", NewConnectionError(errors.New("unexpected greeting: 400 connection limit reached")), "login_conn_limit"},
		{"other greeting", NewConnectionError(errors.New("unexpected greeting: 400 service unavailable")), "login_greeting"},
		{"503 busy", fmt.Errorf("auth: %w", classifyNNTPError(503, "try later")), "login_other"},
		{"no greeting", NewConnectionError(fmt.Errorf("read greeting: %w", io.EOF)), ""},
		{"dial refused", NewConnectionError(errors.New("dial tcp: connection refused")), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h providerHealth
			h.noteLoginRefusal(tc.err, 0)
			for key, v := range h.snapshot(0) {
				want := int64(0)
				if key == tc.want {
					want = 1
				}
				if got := v.(map[string]int64)["total"]; got != want {
					t.Errorf("%s = %d, want %d", key, got, want)
				}
			}
		})
	}
}

func healthTotal(c *Client, host string, key string) int64 {
	return c.pools[host].health.snapshot(nanotimeNow())[key].(map[string]int64)["total"]
}

// A login refused at the connection limit and one refused for bad
// credentials are each counted by kind, with the cooldown they open; a dial
// to a closed port opens a cooldown but is no login refusal.
func TestProviderHealthCountsLoginRefusals(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, tc := range []struct {
		refusal string
		key     string
	}{
		{"502 Too Many Connections", "login_conn_limit"},
		{"481 Authentication failed", "login_auth"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			s := startFakeNNTP(t, 0)
			s.loginLimit = 1
			s.loginRefusal = tc.refusal
			p := config.UsenetProvider{Host: "127.0.0.1", Port: s.port(), Priority: 1, MaxConnections: 5,
				Username: "u", Password: "p"}
			c := newStatTestClient(t, []config.UsenetProvider{p}, 100)

			held, _, err := c.getConnectionFromProvider(ctx, p)
			if err != nil {
				t.Fatalf("first login: %v", err)
			}
			defer c.release(held)
			if _, _, err := c.getConnectionFromProvider(ctx, p); err == nil {
				t.Fatal("second login: want the provider's refusal, got a connection")
			}
			for _, key := range []string{"login_conn_limit", "login_auth", "login_greeting", "login_other"} {
				want := int64(0)
				if key == tc.key {
					want = 1
				}
				if got := healthTotal(c, p.Host, key); got != want {
					t.Errorf("%s = %d, want %d", key, got, want)
				}
			}
			if got := healthTotal(c, p.Host, "cooldowns"); got != 1 {
				t.Errorf("cooldowns = %d, want 1", got)
			}
		})
	}

	t.Run("closed port", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		_ = ln.Close()
		p := config.UsenetProvider{Host: "127.0.0.1", Port: port, Priority: 1, MaxConnections: 2}
		c := newStatTestClient(t, []config.UsenetProvider{p}, 100)
		if _, _, err := c.getConnectionFromProvider(ctx, p); err == nil {
			t.Fatal("dial to a closed port: want an error")
		}
		if got := healthTotal(c, p.Host, "cooldowns"); got != 1 {
			t.Errorf("cooldowns = %d, want 1", got)
		}
		for _, key := range []string{"login_conn_limit", "login_auth", "login_greeting", "login_other"} {
			if got := healthTotal(c, p.Host, key); got != 0 {
				t.Errorf("%s = %d after a refused TCP dial, want 0", key, got)
			}
		}
	})
}

// A refusal on a live session is counted once as a refused session and,
// through the STAT window it cut short, once as a STAT penalty.
func TestProviderHealthCountsSessionRefusalAndStatPenalty(t *testing.T) {
	srv := startFakeNNTP(t, 0)
	srv.refuse = map[string]string{"b@test": "502 download quota exceeded"}
	c, p := pipelineTestClient(t, srv)

	if _, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test", "b@test"}); err == nil {
		t.Fatal("want the STAT refusal")
	}
	if got := healthTotal(c, p.Host, "session_refused"); got != 1 {
		t.Errorf("session_refused = %d, want 1", got)
	}
	if got := healthTotal(c, p.Host, "stat_penalties"); got != 1 {
		t.Errorf("stat_penalties = %d, want 1", got)
	}
	if got := healthTotal(c, p.Host, "cooldowns"); got != 1 {
		t.Errorf("cooldowns = %d, want 1 (the refusal's)", got)
	}
	if got := c.pools[p.Host].stat.penalties(); got != 1 {
		t.Errorf("stat penalties counted by cause = %d, want 1 (same events)", got)
	}
}

// A body refused as another upload's article is counted against the
// provider that served it.
func TestProviderHealthCountsForeignBodies(t *testing.T) {
	data := testPayload()
	bad := startFakeNNTP(t, 0)
	bad.bodies = map[string]string{"seg@test": yencWire(data[:len(data)/3], 0)}
	good := startFakeNNTP(t, 0)
	good.bodies = map[string]string{"seg@test": yencWire(data, 0)}
	pa, pb := twoLocalProviders(t, bad, good)
	c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)

	var out bytes.Buffer
	err := c.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		out.Reset()
		_, meta, err := conn.StreamBodyMeta("seg@test", &out)
		if err != nil {
			return err
		}
		if meta == nil || meta.Size != int64(len(data)) {
			return NewForeignArticleError(conn.Host(), "wrong size")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if a, b := healthTotal(c, pa.Host, "foreign_bodies"), healthTotal(c, pb.Host, "foreign_bodies"); a != 1 || b != 0 {
		t.Errorf("foreign_bodies = %d/%d, want 1/0", a, b)
	}
}

// Body routing putting a primary behind the others counts one deferral per
// change of verdict, not per scan, and none while Prefer Faster Servers is
// off.
func TestProviderHealthCountsBodyDeferrals(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "slow", Priority: 1, MaxConnections: 4},
		{Host: "fast", Priority: 2, MaxConnections: 4},
	}

	off := newBodyTestClient(t, providers)
	off.preferFaster = func() bool { return false }
	setBody(off, "slow", 1.25)
	setBody(off, "fast", 28)
	freshScan(off, time.Now())
	if got := healthTotal(off, "slow", "body_deferrals"); got != 0 {
		t.Errorf("body_deferrals with routing off = %d, want 0", got)
	}

	c := newBodyTestClient(t, providers)
	setBody(c, "slow", 1.25)
	setBody(c, "fast", 28)
	freshScan(c, time.Now())
	freshScan(c, time.Now())
	if got := healthTotal(c, "slow", "body_deferrals"); got != 1 {
		t.Errorf("body_deferrals after two scans = %d, want 1", got)
	}
	if got := healthTotal(c, "fast", "body_deferrals"); got != 0 {
		t.Errorf("fast provider body_deferrals = %d, want 0", got)
	}
}

// The health counts reach Stats (and so /debug/stats and the Stats page)
// per provider, each as {total, last_hour}, with the live cooldown and
// connection cap.
func TestStatsHealthJSONShape(t *testing.T) {
	srv := startFakeNNTP(t, 0)
	srv.refuse = map[string]string{"b@test": "502 download quota exceeded"}
	c, p := pipelineTestClient(t, srv)
	c.speedTestResults = xsync.NewMap[string, SpeedTestResult]() // as NewClient sets it
	if _, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test", "b@test"}); err == nil {
		t.Fatal("want the STAT refusal")
	}

	raw, err := json.Marshal(c.Stats())
	if err != nil {
		t.Fatalf("marshal stats: %v", err)
	}
	var got struct {
		Providers []struct {
			Host          string                         `json:"host"`
			Health        map[string]map[string]*float64 `json:"health"`
			DialCooldownS *float64                       `json:"dial_cooldown_s"`
			ConnLimitCap  *float64                       `json:"conn_limit_cap"`
		} `json:"providers"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal stats: %v\n%s", err, raw)
	}
	if len(got.Providers) != 1 {
		t.Fatalf("providers = %d, want 1\n%s", len(got.Providers), raw)
	}
	prov := got.Providers[0]
	keys := []string{"login_conn_limit", "login_auth", "login_greeting", "login_other",
		"session_refused", "cooldowns", "foreign_bodies", "stat_penalties", "body_deferrals"}
	if len(prov.Health) != len(keys) {
		t.Errorf("health has %d keys, want %d: %s", len(prov.Health), len(keys), raw)
	}
	for _, key := range keys {
		h, ok := prov.Health[key]
		if !ok || h["total"] == nil || h["last_hour"] == nil {
			t.Errorf("health.%s = %v, want {total, last_hour}", key, h)
			continue
		}
		want := 0.0
		if key == "session_refused" || key == "stat_penalties" || key == "cooldowns" {
			want = 1
		}
		if *h["total"] != want || *h["last_hour"] != want {
			t.Errorf("health.%s = total %v, last hour %v, want %v", key, *h["total"], *h["last_hour"], want)
		}
	}
	if prov.DialCooldownS == nil || *prov.DialCooldownS <= 0 {
		t.Errorf("dial_cooldown_s = %v, want > 0 right after a refusal", prov.DialCooldownS)
	}
	if prov.ConnLimitCap == nil || *prov.ConnLimitCap != 0 {
		t.Errorf("conn_limit_cap = %v, want 0 (no connection-limit refusal)", prov.ConnLimitCap)
	}
}
