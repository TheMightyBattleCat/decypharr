package nntp

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// newBodyTestClient builds a Client over providers without NewClient's
// bandwidth tracker, reaper or repair pool.
func newBodyTestClient(t *testing.T, providers []config.UsenetProvider) *Client {
	t.Helper()
	c := &Client{pools: map[string]*ProviderPool{}, providers: providers, logger: zerolog.Nop()}
	for _, p := range providers {
		c.pools[p.Host] = &ProviderPool{slots: make(chan struct{}, p.MaxConnections), max: p.MaxConnections, config: p}
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// setBody gives host a fresh, fully sampled body rate of mibs MiB/s, with no
// verdict change pending its bodyVerdictHold.
func setBody(c *Client, host string, mibs float64) {
	b := &c.pools[host].body
	b.bytesPerSec.Store(int64(mibs * (1 << 20)))
	b.samples.Store(bodyMinSamples)
	b.sampledAt.Store(time.Now().UnixNano())
	b.changedAt.Store(0)
}

// bodyScanOrder is bodyScanTurn's order. An explorer turn it takes stays
// taken, as if the fetch it was handed to had recorded a sample.
func (c *Client) bodyScanOrder(now time.Time) []config.UsenetProvider {
	order, _ := c.bodyScanTurn(now, true)
	return order
}

// freshScan takes new verdicts for this scan instead of reusing ones up to
// bodyVerdictEvery old, so a test can change rates between scans.
func freshScan(c *Client, now time.Time) []config.UsenetProvider {
	c.bodyScan.Store(nil)
	return c.bodyScanOrder(now)
}

func bodyHosts(ps []config.UsenetProvider) []string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.Host
	}
	return out
}

func wantOrder(t *testing.T, got []config.UsenetProvider, want ...string) {
	t.Helper()
	g := bodyHosts(got)
	if len(g) != len(want) {
		t.Fatalf("order = %v, want %v", g, want)
	}
	for i := range want {
		if g[i] != want[i] {
			t.Fatalf("order = %v, want %v", g, want)
		}
	}
}

func TestBodyThroughputRecord(t *testing.T) {
	var b bodyThroughput
	now := time.Now()

	b.record(64<<10, 10*time.Millisecond, now)
	if b.samples.Load() != 0 || b.bytesPerSec.Load() != 0 {
		t.Fatal("a body under bodySampleMinBytes was recorded")
	}

	b.record(1<<20, time.Second, now)
	if got := b.bytesPerSec.Load(); got != 1<<20 {
		t.Fatalf("first sample: got %d B/s, want %d", got, 1<<20)
	}
	// Under bodyMinSamples in the window, the rate already taken stands.
	b.record(1<<20, 250*time.Millisecond, now.Add(time.Second))
	if got := b.bytesPerSec.Load(); got != 1<<20 {
		t.Fatalf("second sample moved the rate: got %d B/s, want %d", got, 1<<20)
	}
	// Five in the window: their bytes over their time, 5 MiB in 2 s.
	for i := range 3 {
		b.record(1<<20, 250*time.Millisecond, now.Add(time.Duration(2+i)*time.Second))
	}
	if got, want := b.bytesPerSec.Load(), int64(5<<20)/2; got != want {
		t.Fatalf("window rate: got %d B/s, want %d", got, want)
	}

	// A minute and more later the old samples have left the window: the new
	// ones set the rate once there are enough of them.
	later := now.Add(2 * bodyRateWindow)
	for i := range bodyMinSamples {
		b.record(1<<20, 100*time.Millisecond, later.Add(time.Duration(i)*time.Second))
		if got := b.bytesPerSec.Load(); i < bodyMinSamples-1 && got != int64(5<<20)/2 {
			t.Fatalf("sample %d of a fresh window moved the rate to %d B/s", i+1, got)
		}
	}
	if got := b.bytesPerSec.Load(); got != 10<<20 {
		t.Fatalf("fresh window rate: got %d B/s, want %d", got, 10<<20)
	}

	// After a gap of bodyExploreAfter one sample sets the rate: a provider
	// that recovered must not need many samples to look fast again.
	b.record(1<<20, 50*time.Millisecond, later.Add(bodyExploreAfter+time.Minute))
	if got := b.bytesPerSec.Load(); got != 20<<20 {
		t.Fatalf("stale sample: got %d B/s, want %d", got, 20<<20)
	}
	if b.samples.Load() != 11 {
		t.Fatalf("samples = %d, want 11", b.samples.Load())
	}
}

// One slow article among many moves the rate by its share of the window's
// download time, not a fixed fraction of the way to itself: a 20-article
// window at 10 MiB/s with one 1-second article stays above the cut.
func TestBodyThroughputOneSlowArticle(t *testing.T) {
	var b bodyThroughput
	now := time.Now()
	for i := range 20 {
		b.record(1<<20, 100*time.Millisecond, now.Add(time.Duration(i)*time.Second))
	}
	b.record(1<<20, time.Second, now.Add(20*time.Second))
	got := float64(b.bytesPerSec.Load()) / (1 << 20)
	if got < 7 || got > 7.1 { // 21 MiB in 3 s
		t.Fatalf("rate after one slow article = %.2f MiB/s, want 7", got)
	}
}

// A deferred primary stays deferred for bodyVerdictHold even when its rate
// recovers at once; a reinstated one can be deferred again straight away.
func TestBodyScanOrderVerdictHold(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "p2", Priority: 2, MaxConnections: 4},
	}
	c := newBodyTestClient(t, providers)
	now := time.Now()
	setBody(c, "p2", 40)
	setBody(c, "p1", 1)
	wantOrder(t, freshScan(c, now), "p2", "p1")

	p1 := &c.pools["p1"].body
	p1.bytesPerSec.Store(30 << 20)
	wantOrder(t, freshScan(c, now.Add(bodyVerdictHold-time.Second)), "p2", "p1")
	wantOrder(t, freshScan(c, now.Add(bodyVerdictHold)), "p1", "p2")

	p1.bytesPerSec.Store(1 << 20)
	wantOrder(t, freshScan(c, now.Add(bodyVerdictHold+time.Second)), "p2", "p1")
}

// While no primary is slow the scan is plain priority order, with no copy.
func TestBodyScanOrderUnchangedWhenNothingSlow(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "p2", Priority: 2, MaxConnections: 4},
		{Host: "p3", Priority: 3, MaxConnections: 4},
		{Host: "b1", Priority: 4, MaxConnections: 4, Backup: true},
	}
	c := newBodyTestClient(t, providers)
	same := func() {
		t.Helper()
		got := freshScan(c, time.Now())
		if len(got) != len(c.providers) || &got[0] != &c.providers[0] {
			t.Fatalf("order = %v, want c.providers itself", bodyHosts(got))
		}
	}

	same() // nothing measured

	// 10x apart, but p1 is above bodyFastEnough: fast enough is fast enough.
	setBody(c, "p1", 5)
	setBody(c, "p2", 50)
	same()

	// Far below the others, but too few samples to judge.
	setBody(c, "p1", 1)
	c.pools["p1"].body.samples.Store(bodyMinSamples - 1)
	same()
}

func TestBodyScanOrderDefersSlowPrimary(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "frugal", Priority: 1, MaxConnections: 4},
		{Host: "newshosting", Priority: 2, MaxConnections: 4},
		{Host: "eweka", Priority: 3, MaxConnections: 4},
		{Host: "backup", Priority: 4, MaxConnections: 4, Backup: true},
	}
	c := newBodyTestClient(t, providers)
	setBody(c, "frugal", 1.25)
	setBody(c, "newshosting", 28)
	// eweka unmeasured: keeps its priority position.

	wantOrder(t, freshScan(c, time.Now()), "newshosting", "eweka", "frugal", "backup")
	if !c.pools["frugal"].body.slow.Load() {
		t.Error("frugal's verdict not recorded as slow")
	}
}

// Two slow primaries both go behind the fast one, the faster of them first:
// an article missing on the fast one should come from the less slow.
func TestBodyScanOrderSlowPrimariesFastestFirst(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "newshosting", Priority: 1, MaxConnections: 4},
		{Host: "eunews", Priority: 2, MaxConnections: 4},
		{Host: "bonus", Priority: 3, MaxConnections: 4},
		{Host: "backup", Priority: 4, MaxConnections: 4, Backup: true},
	}
	c := newBodyTestClient(t, providers)
	setBody(c, "newshosting", 40)
	setBody(c, "eunews", 1.2)
	setBody(c, "bonus", 3)
	wantOrder(t, freshScan(c, time.Now()), "newshosting", "bonus", "eunews", "backup")
}

// Backups never move, are never judged, and never set the rate primaries are
// judged against.
func TestBodyScanOrderBackupsKeepTheirPlaces(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "slow", Priority: 1, MaxConnections: 4},
		{Host: "b1", Priority: 2, MaxConnections: 4, Backup: true},
		{Host: "fast", Priority: 3, MaxConnections: 4},
		{Host: "b2", Priority: 4, MaxConnections: 4, Backup: true},
	}
	c := newBodyTestClient(t, providers)
	setBody(c, "slow", 1)
	setBody(c, "fast", 30)
	setBody(c, "b1", 0.1) // a crawling backup is still not deferred
	wantOrder(t, freshScan(c, time.Now()), "b1", "fast", "slow", "b2")
	if c.pools["b1"].body.slow.Load() {
		t.Error("a backup was judged slow")
	}

	// Only a backup is fast: the primaries are judged against each other.
	setBody(c, "fast", 1.5)
	setBody(c, "b2", 100)
	got := freshScan(c, time.Now().Add(bodyVerdictHold)) // past slow's hold
	if &got[0] != &c.providers[0] {
		t.Fatalf("order = %v: a backup's rate made a primary slow", bodyHosts(got))
	}
}

// A primary over its hard quota serves nothing, so it isn't the fastest the
// others are cut against. A reserve-band primary still is, and is still judged.
func TestBodyScanOrderHardQuota(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "capped", Priority: 1, MaxConnections: 4},
		{Host: "slower", Priority: 2, MaxConnections: 4},
		{Host: "slowest", Priority: 3, MaxConnections: 4},
	}
	c := newBodyTestClient(t, providers)
	setBody(c, "capped", 40)
	setBody(c, "slower", 3)
	setBody(c, "slowest", 1)

	c.bw = quotaTracker("capped", 95, 100, 10) // reserve band
	wantOrder(t, freshScan(c, time.Now()), "capped", "slower", "slowest")
	if !c.pools["slower"].body.slow.Load() {
		t.Error("slower not judged against a reserve-band primary")
	}

	c.bw = quotaTracker("capped", 100, 100, 10)          // hard quota
	got := freshScan(c, time.Now().Add(bodyVerdictHold)) // past slowest's hold
	wantOrder(t, got, "capped", "slower", "slowest")
	if c.pools["slowest"].body.slow.Load() {
		t.Error("slowest (1 MiB/s) judged slow against slower (3): only a hard-quota provider was 4x faster")
	}
}

// A slow primary gets its position back only once it clears the cut by
// bodyRecoverPercent.
func TestBodyScanOrderRecoveryMargin(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "p2", Priority: 2, MaxConnections: 4},
	}
	c := newBodyTestClient(t, providers)
	setBody(c, "p2", 40) // cut = min(4, 40/4) = 4 MiB/s

	setBody(c, "p1", 2)
	wantOrder(t, freshScan(c, time.Now()), "p2", "p1")
	setBody(c, "p1", 4.5) // over the cut, under cut x 1.25
	wantOrder(t, freshScan(c, time.Now()), "p2", "p1")
	setBody(c, "p1", 5.5)
	wantOrder(t, freshScan(c, time.Now()), "p1", "p2")
	setBody(c, "p1", 4.5) // back under 5, but not under the cut itself
	wantOrder(t, freshScan(c, time.Now()), "p1", "p2")
}

// A deferred primary with a stale sample stays behind the others, except for
// one explorer per bodyExploreAfter. One never judged slow isn't held back.
func TestBodyScanOrderStaleSampleExplorer(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "p2", Priority: 2, MaxConnections: 4},
	}
	c := newBodyTestClient(t, providers)
	now := time.Now()
	setBody(c, "p2", 40)
	setBody(c, "p1", 1)
	wantOrder(t, freshScan(c, now), "p2", "p1")

	stale := now.Add(-bodyExploreAfter).UnixNano()
	c.pools["p1"].body.sampledAt.Store(stale)
	wantOrder(t, freshScan(c, now), "p1", "p2") // the explorer
	wantOrder(t, freshScan(c, now), "p2", "p1")
	wantOrder(t, freshScan(c, now.Add(time.Minute)), "p2", "p1")
	later := now.Add(bodyExploreAfter)
	c.pools["p2"].body.sampledAt.Store(later.UnixNano())
	wantOrder(t, freshScan(c, later), "p1", "p2") // the next explorer

	// Stale but never slow: nothing to hold back.
	c.pools["p1"].body.slow.Store(false)
	wantOrder(t, freshScan(c, later.Add(time.Second)), "p1", "p2")
}

// Every primary last seen slow, every sample stale: no primary is faster to
// prefer, so the scan is priority order.
func TestBodyScanOrderEveryPrimaryDeferred(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "p2", Priority: 2, MaxConnections: 4},
		{Host: "b1", Priority: 3, MaxConnections: 4, Backup: true},
	}
	c := newBodyTestClient(t, providers)
	now := time.Now()
	for _, h := range []string{"p1", "p2"} {
		b := &c.pools[h].body
		b.slow.Store(true)
		b.exploredAt.Store(now.UnixNano())
	}
	got := freshScan(c, now)
	if &got[0] != &c.providers[0] {
		t.Fatalf("order = %v, want c.providers itself", bodyHosts(got))
	}
}

// End to end over fake NNTP servers: a body download records its provider's
// rate, a 430 records nothing, and the next fetch goes to the faster provider
// even though the slow one has the article and the higher priority.
func TestBodyRoutingOverConnections(t *testing.T) {
	data := bytes.Repeat([]byte("decypharr body routing "), (bodySampleMinBytes+1<<16)/23)
	wire := yencWire(data, 0)
	slow := startFakeNNTP(t, 0)
	slow.bodies = map[string]string{"seg@test": wire}
	fast := startFakeNNTP(t, 0)
	fast.bodies = map[string]string{"seg@test": wire}
	ps, pf := twoLocalProviders(t, slow, fast)
	providers := []config.UsenetProvider{ps, pf}
	c := newBodyTestClient(t, providers)

	for _, id := range []string{"seg@test", "missing@test"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var out bytes.Buffer
		err := c.ExecuteWithFailover(ctx, func(conn *Connection) error {
			out.Reset()
			_, _, err := conn.StreamBodyMeta(id, &out)
			return err
		})
		cancel()
		if id == "seg@test" && err != nil {
			t.Fatalf("fetch: %v", err)
		}
	}
	if got := c.pools[ps.Host].body.samples.Load(); got != 1 {
		t.Fatalf("priority-1 provider samples = %d after one body and one 430, want 1", got)
	}
	if c.pools[pf.Host].body.samples.Load() != 0 {
		t.Fatal("the 430 fell through to the second provider and was recorded there")
	}
	if slow.bodyReqs.Load() != 2 || fast.bodyReqs.Load() != 1 {
		t.Fatalf("BODY requests slow=%d fast=%d, want 2 and 1", slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}

	setBody(c, ps.Host, 1)
	setBody(c, pf.Host, 40)
	c.bodyScan.Store(nil) // the fetches above took verdicts under a second ago
	var out bytes.Buffer
	if err := fetchBody(c, "seg@test", &out); err != nil {
		t.Fatalf("fetch after routing: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("got %d bytes, want %d", out.Len(), len(data))
	}
	if slow.bodyReqs.Load() != 2 || fast.bodyReqs.Load() != 2 {
		t.Fatalf("BODY requests slow=%d fast=%d, want the fetch on the fast provider (2 and 2)", slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}
}

// sleepyWriter is a caller whose writes stall, like a disk cache under a sweep.
type sleepyWriter struct {
	bytes.Buffer
	d time.Duration
}

func (w *sleepyWriter) Write(p []byte) (int, error) {
	time.Sleep(w.d)
	return w.Buffer.Write(p)
}

// Time spent in the caller's writes is not charged to the provider: a body
// served at loopback speed into a writer that stalls on every write still
// records a fast rate.
func TestBodyRateLeavesOutCallerWrites(t *testing.T) {
	data := bytes.Repeat([]byte("decypharr body routing "), (bodySampleMinBytes+1<<16)/23)
	srv := startFakeNNTP(t, 0)
	srv.bodies = map[string]string{"seg@test": yencWire(data, 0)}
	p, _ := twoLocalProviders(t, srv, srv)
	c := newBodyTestClient(t, []config.UsenetProvider{p})

	out := &sleepyWriter{d: 100 * time.Millisecond}
	start := time.Now()
	err := c.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		out.Reset()
		_, _, err := conn.StreamBodyMeta("seg@test", out)
		return err
	})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("got %d bytes, want %d", out.Len(), len(data))
	}
	b := &c.pools[p.Host].body
	if b.samples.Load() != 1 {
		t.Fatalf("samples = %d, want 1", b.samples.Load())
	}
	wall := float64(len(data)) / time.Since(start).Seconds()
	if got := float64(b.bytesPerSec.Load()); got < 4*wall {
		t.Fatalf("recorded %.0f B/s, not far above the %.0f B/s the stalled writes allowed", got, wall)
	}
}

// Verdicts are shared for bodyVerdictEvery; the explorer is still decided per
// acquisition, so a stale deferred primary gets one fetch, not a second's worth.
func TestBodyScanOrderVerdictsShared(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "p1", Priority: 1, MaxConnections: 4},
		{Host: "p2", Priority: 2, MaxConnections: 4},
	}
	c := newBodyTestClient(t, providers)
	now := time.Now()
	setBody(c, "p2", 40)
	setBody(c, "p1", 1)
	first := c.bodyScanOrder(now)
	wantOrder(t, first, "p2", "p1")

	setBody(c, "p1", 30) // recovered, but the verdicts are still current
	again := c.bodyScanOrder(now.Add(bodyVerdictEvery / 2))
	wantOrder(t, again, "p2", "p1")
	if &again[0] != &first[0] {
		t.Error("scan order rebuilt within bodyVerdictEvery")
	}
	wantOrder(t, c.bodyScanOrder(now.Add(bodyVerdictEvery)), "p1", "p2")

	// Deferred again, then its sample goes stale inside one verdict period.
	setBody(c, "p1", 1)
	later := now.Add(2 * bodyVerdictEvery)
	wantOrder(t, c.bodyScanOrder(later), "p2", "p1")
	c.pools["p1"].body.sampledAt.Store(later.Add(-bodyExploreAfter).UnixNano())
	wantOrder(t, c.bodyScanOrder(later), "p1", "p2") // the one explorer
	for range 10 {
		wantOrder(t, c.bodyScanOrder(later), "p2", "p1")
	}
}

// Prefer Faster Servers off: the scan is plain priority order whatever the
// rates, and turning it back on acts on the rates recorded meanwhile.
func TestBodyScanOrderPreferFasterServersOff(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "frugal", Priority: 1, MaxConnections: 4},
		{Host: "newshosting", Priority: 2, MaxConnections: 4},
	}
	c := newBodyTestClient(t, providers)
	on := false
	c.preferFaster = func() bool { return on }
	setBody(c, "frugal", 1)
	setBody(c, "newshosting", 40)

	got := freshScan(c, time.Now())
	if &got[0] != &c.providers[0] {
		t.Fatalf("switched off: order = %v, want c.providers itself", bodyHosts(got))
	}
	if c.pools["frugal"].body.slow.Load() {
		t.Error("switched off: a verdict was still taken")
	}

	on = true
	wantOrder(t, freshScan(c, time.Now()), "newshosting", "frugal")
}

// The re-test turn of a stale deferred primary goes to whatever acquisition
// comes next. A STAT or a short body measures nothing, so the turn goes back
// and the next full-size body re-tests the primary.
func TestBodyRoutingRetestTurnNotSpentOnStatOrShortBody(t *testing.T) {
	data := bytes.Repeat([]byte("decypharr body routing "), (bodySampleMinBytes+1<<16)/23)
	short := []byte("a short final article")
	slow := startFakeNNTP(t, 0)
	fast := startFakeNNTP(t, 0)
	for _, s := range []*fakeNNTP{slow, fast} {
		s.bodies = map[string]string{"seg@test": yencWire(data, 0), "short@test": yencWire(short, 0)}
	}
	ps, pf := twoLocalProviders(t, slow, fast)
	c := newBodyTestClient(t, []config.UsenetProvider{ps, pf})

	// The priority-1 provider is deferred, then minutes pass with no traffic
	// to it: its sample is stale and it is due one re-test.
	setBody(c, ps.Host, 1)
	setBody(c, pf.Host, 40)
	wantOrder(t, freshScan(c, time.Now()), pf.Host, ps.Host)
	b := &c.pools[ps.Host].body
	b.sampledAt.Store(time.Now().Add(-bodyExploreAfter - time.Second).UnixNano())

	ctx, cancel := context.WithTimeout(WithBodyRetest(context.Background()), 10*time.Second)
	defer cancel()
	if _, _, err := c.Stat(ctx, "seg@test"); err != nil {
		t.Fatalf("stat: %v", err)
	}
	if slow.stats.Load() != 1 {
		t.Fatalf("STATs on the deferred provider = %d, want 1 (the STAT takes the turn)", slow.stats.Load())
	}
	var out bytes.Buffer
	if err := fetchBodyRetest(c, "short@test", &out); err != nil || !bytes.Equal(out.Bytes(), short) {
		t.Fatalf("short body: %v (%d bytes)", err, out.Len())
	}
	if slow.bodyReqs.Load() != 1 || fast.bodyReqs.Load() != 0 {
		t.Fatalf("short body: BODY slow=%d fast=%d, want 1 and 0 (the turn given back after the STAT)",
			slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}
	if err := fetchBodyRetest(c, "seg@test", &out); err != nil || !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("full body: %v (%d bytes)", err, out.Len())
	}
	if slow.bodyReqs.Load() != 2 || fast.bodyReqs.Load() != 0 {
		t.Fatalf("full body: BODY slow=%d fast=%d, want 2 and 0 (the turn given back after the short body)",
			slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}
	if b.samples.Load() != bodyMinSamples+1 {
		t.Fatalf("deferred provider samples = %d, want %d (the re-test measured it)", b.samples.Load(), bodyMinSamples+1)
	}
	if got := b.bytesPerSec.Load(); got <= 1<<20 {
		t.Fatalf("re-tested rate %d B/s, want the fresh loopback rate", got)
	}

	// The re-test measured it: its sample is fresh, so no further re-test,
	// and the verdicts still current keep the next fetch on the other
	// primary.
	if err := fetchBodyRetest(c, "seg@test", &out); err != nil {
		t.Fatalf("fetch after the re-test: %v", err)
	}
	if slow.bodyReqs.Load() != 2 || fast.bodyReqs.Load() != 1 {
		t.Fatalf("after the re-test: BODY slow=%d fast=%d, want 2 and 1 (one re-test)",
			slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}

	// Once its hold has passed, the measured-fast provider is back at its
	// priority position.
	b.changedAt.Store(time.Now().Add(-bodyVerdictHold - time.Second).UnixNano())
	c.bodyScan.Store(nil)
	if err := fetchBodyRetest(c, "seg@test", &out); err != nil {
		t.Fatalf("fetch after the hold: %v", err)
	}
	if slow.bodyReqs.Load() != 3 || fast.bodyReqs.Load() != 1 {
		t.Fatalf("after the hold: BODY slow=%d fast=%d, want 3 and 1 (back at priority 1)",
			slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}
	if b.slow.Load() {
		t.Fatal("provider still deferred after a fast re-test past the hold")
	}
}

// A turn handed to no connection from its provider goes straight back: here
// every slot of the deferred provider is taken, so the fetch goes to the other
// primary, and the next acquisition still re-tests it.
func TestBodyRoutingRetestTurnGivenBackWhenScanPicksAnother(t *testing.T) {
	data := bytes.Repeat([]byte("decypharr body routing "), (bodySampleMinBytes+1<<16)/23)
	slow := startFakeNNTP(t, 0)
	fast := startFakeNNTP(t, 0)
	for _, s := range []*fakeNNTP{slow, fast} {
		s.bodies = map[string]string{"seg@test": yencWire(data, 0)}
	}
	ps, pf := twoLocalProviders(t, slow, fast)
	c := newBodyTestClient(t, []config.UsenetProvider{ps, pf})
	setBody(c, ps.Host, 1)
	setBody(c, pf.Host, 40)
	wantOrder(t, freshScan(c, time.Now()), pf.Host, ps.Host)
	b := &c.pools[ps.Host].body
	b.sampledAt.Store(time.Now().Add(-bodyExploreAfter - time.Second).UnixNano())

	pp := c.pools[ps.Host]
	for range ps.MaxConnections {
		pp.slots <- struct{}{}
	}
	var out bytes.Buffer
	if err := fetchBodyRetest(c, "seg@test", &out); err != nil {
		t.Fatalf("fetch with the deferred provider full: %v", err)
	}
	if slow.bodyReqs.Load() != 0 || fast.bodyReqs.Load() != 1 {
		t.Fatalf("BODY slow=%d fast=%d, want 0 and 1", slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}
	for range ps.MaxConnections {
		<-pp.slots
	}
	if err := fetchBodyRetest(c, "seg@test", &out); err != nil {
		t.Fatalf("fetch after the slots freed: %v", err)
	}
	if slow.bodyReqs.Load() != 1 {
		t.Fatalf("BODY slow=%d fast=%d, want the re-test on the deferred provider (the turn given back)",
			slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}

	// A turn taken since is not undone by an older one's give-back.
	b.sampledAt.Store(time.Now().Add(-bodyExploreAfter - time.Second).UnixNano())
	b.exploredAt.Store(0)
	now := time.Now()
	_, turn := c.bodyScanTurn(now, true)
	if turn == nil {
		t.Fatal("no turn for a stale deferred provider")
	}
	old := &bodyExploreTurn{host: ps.Host, b: b, prev: 0, at: now.Add(-time.Hour).UnixNano()}
	old.giveBack()
	if _, again := c.bodyScanTurn(now, true); again != nil {
		t.Fatal("an older turn's give-back released the current one")
	}
}

// fetchBodyRetest is fetchBody for work nobody waits on (WithBodyRetest), the
// only kind that may re-test a deferred primary.
func fetchBodyRetest(c *Client, id string, w *bytes.Buffer) error {
	return c.ExecuteWithFailover(WithBodyRetest(context.Background()), func(conn *Connection) error {
		w.Reset()
		_, _, err := conn.StreamBodyMeta(id, w)
		return err
	})
}

// A request someone may be waiting on (no WithBodyRetest: a viewer's read, a
// prefetch worker filling one) never re-tests a stale deferred primary, while
// a burst's does. On 2026-12-13 single articles of films being opened took
// 10.0-10.9 s while the deferred primaries held each connection 5-10 s.
func TestBodyRoutingRetestOnlyOnUnwaitedWork(t *testing.T) {
	data := bytes.Repeat([]byte("decypharr body routing "), (bodySampleMinBytes+1<<16)/23)
	slow := startFakeNNTP(t, 0)
	fast := startFakeNNTP(t, 0)
	for _, s := range []*fakeNNTP{slow, fast} {
		s.bodies = map[string]string{"seg@test": yencWire(data, 0)}
	}
	ps, pf := twoLocalProviders(t, slow, fast)
	c := newBodyTestClient(t, []config.UsenetProvider{ps, pf})
	setBody(c, ps.Host, 1)
	setBody(c, pf.Host, 40)
	wantOrder(t, freshScan(c, time.Now()), pf.Host, ps.Host)
	b := &c.pools[ps.Host].body
	b.sampledAt.Store(time.Now().Add(-bodyExploreAfter - time.Second).UnixNano())

	var out bytes.Buffer
	for range 3 {
		if err := fetchBody(c, "seg@test", &out); err != nil {
			t.Fatalf("fetch: %v", err)
		}
	}
	if slow.bodyReqs.Load() != 0 || fast.bodyReqs.Load() != 3 {
		t.Fatalf("unmarked fetches: BODY slow=%d fast=%d, want 0 and 3 (no re-test)", slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}
	if err := fetchBodyRetest(c, "seg@test", &out); err != nil {
		t.Fatalf("burst fetch: %v", err)
	}
	if slow.bodyReqs.Load() != 1 {
		t.Fatalf("burst fetch: BODY slow=%d fast=%d, want the re-test on the deferred provider", slow.bodyReqs.Load(), fast.bodyReqs.Load())
	}
}
