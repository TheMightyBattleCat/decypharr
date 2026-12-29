package nntp

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/textproto"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/retry"
	"github.com/sirrobot01/decypharr/internal/utils"
)

// ProviderPool manages connections for a single provider using a LIFO stack
type ProviderPool struct {
	conns       []*connectionEntry // Stack: Push/Pop from end
	mu          sync.Mutex         // Protects conns slice only
	slots       chan struct{}      // Semaphore: capacity = max connections; see acquireSlot/releaseSlot
	max         int
	config      config.UsenetProvider
	activeConns sync.Map       // *Connection → struct{}; tracks checked-out connections for force-close on shutdown
	stat        statLatency    // measured STAT latency, for BatchStat routing (stat_routing.go)
	body        bodyThroughput // measured body download rate, for connection order (body_routing.go)
	timing      providerTiming // per-article phase durations (fetch_timing.go)
	// certWarned is set once a dial to this provider has failed its
	// certificate check and the hint to set tls_skip_verify was logged.
	certWarned atomic.Bool
	// foreignBodies counts BODY replies a caller refused as another upload's
	// article (NewForeignArticleError). Observability only: the refusal is a
	// 430 like any other, and nothing routes by this count.
	foreignBodies atomic.Int64
	// health counts refusals, cooldowns and penalties since start and in
	// the last hour, for the Stats page (health.go).
	health providerHealth

	// Dial cooldown: consecutive createConnection failures open a backoff
	// window in which checkouts go to another provider instead of paying a
	// full dial and handshake timeout each. A provider that accepts TCP but
	// never greets would otherwise add HandshakeTimeout to every checkout
	// that finds its pool empty (BenchmarkAcquireDeadPrimary). The cooldown
	// only reroutes: when no eligible provider is warm, dials go ahead.
	// Ported from upstream 5b55a7d5.
	dialFailStreak    atomic.Int32
	dialCooldownUntil atomic.Int64 // nanotimeNow deadline; 0 = no cooldown

	// connLimit caps dialing after the provider refused a login because its
	// connection limit was reached: no dial while this many connections
	// are open (0 = no cap). It is the open count at the refusal, so the
	// next dial goes ahead once one of them closes, and a dial that then
	// logs in clears it, which lets one more probe above it later.
	connLimit atomic.Int32
	// connLimitWarned is set once the refusal was logged with the
	// configured max_connections.
	connLimitWarned atomic.Bool

	// slotMu and slotWaiters order the wait for a slot by priority
	// (priority.go): every blocking acquire and every release goes
	// through acquireSlot and releaseSlot.
	slotMu      sync.Mutex
	slotWaiters []*slotWaiter
}

// errConnLimit is returned by a checkout that would have to dial a provider
// already holding as many connections as it allowed at its last refusal.
var errConnLimit = errors.New("provider's connection limit reached: waiting for an open connection to close")

// liveConns counts the provider's open connections: idle ones in the pool
// plus the checked-out ones.
func (pp *ProviderPool) liveConns() int {
	pp.mu.Lock()
	n := len(pp.conns)
	pp.mu.Unlock()
	pp.activeConns.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// atConnLimit reports whether a dial now would go over the open count at
// which the provider last refused a login.
func (pp *ProviderPool) atConnLimit() bool {
	limit := pp.connLimit.Load()
	return limit > 0 && pp.liveConns() >= int(limit)
}

// isConnLimitRefusal reports whether a failed greeting or login says the
// provider's connection limit was reached.
func isConnLimitRefusal(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection limit") || strings.Contains(msg, "too many connections")
}

// errForeignArticle marks a BODY reply the caller refused because its yEnc
// headers name another article than the one requested (see
// NewForeignArticleError).
var errForeignArticle = errors.New("foreign article")

// NewForeignArticleError is the error a caller of ExecuteWithFailover returns
// for a decoded body whose yEnc headers show it is not the requested article
// (a different upload under a reused Message-ID). It is a 430 from that
// provider, so failover and exclusions treat it exactly as one; failover also
// counts it against the provider (the body_foreign stat). host is the
// provider that served the body; the message names it.
func NewForeignArticleError(host, reason string) *Error {
	return &Error{
		Type:    ErrorTypeArticleNotFound,
		Message: "article from " + host + " belongs to a different upload: " + reason,
		Err:     errForeignArticle,
	}
}

// maxDialCooldown caps the exponential dial backoff, short enough that a
// provider that recovers is tried again well inside the DFS stall windows.
const maxDialCooldown = 15 * time.Second

// errDialCooldown is returned by a checkout that would have to dial a
// provider inside its dial cooldown.
var errDialCooldown = errors.New("provider is cooling down after failed dials")

// errClientClosed is what every call on a closed client returns, at once and
// without dialing: after Close, put closes each connection handed back, so a
// call that dialed would cost the provider a full connection setup for one
// command. It is no answer about any article.
var errClientClosed = errors.New("nntp client is closed")

func (pp *ProviderPool) inDialCooldown() bool {
	until := pp.dialCooldownUntil.Load()
	return until != 0 && nanotimeNow() < until
}

// cooldownLeft is the time left in pp's dial cooldown, 0 when none.
func (pp *ProviderPool) cooldownLeft() time.Duration {
	if left := pp.dialCooldownUntil.Load() - nanotimeNow(); left > 0 {
		return time.Duration(left)
	}
	return 0
}

func (pp *ProviderPool) noteDialFailure() {
	pp.health.cooldowns.add(nanotimeNow())
	streak := pp.dialFailStreak.Add(1)
	backoff := min(time.Second<<min(streak-1, 4), maxDialCooldown)
	pp.dialCooldownUntil.Store(nanotimeNow() + int64(backoff))
}

func (pp *ProviderPool) noteDialSuccess() {
	if pp.dialFailStreak.Load() != 0 {
		pp.dialFailStreak.Store(0)
		pp.dialCooldownUntil.Store(0)
	}
}

// isWarm reports whether pp can give a connection without dialing through
// an active cooldown: it isn't cooling down, has idle connections, or has
// checked-out connections that will come back to it.
func (pp *ProviderPool) isWarm() bool {
	if !pp.inDialCooldown() {
		return true
	}
	pp.mu.Lock()
	idle := len(pp.conns)
	pp.mu.Unlock()
	return idle > 0 || len(pp.slots) > 0
}

// Client manages a pool of NNTP connections.
type Client struct {
	pools     map[string]*ProviderPool // Map Key: Provider Host
	providers []config.UsenetProvider
	logger    zerolog.Logger

	retries int // Number of retries per provider for transient errors

	closed atomic.Bool
	// Speed test results storage
	speedTestResults *xsync.Map[string, SpeedTestResult]

	// repairPool is the shared worker pool that processes BatchStat
	// chunks. Sized at construction from cfg.Repair.NNTPConnectionPercent.
	// Replaces the previous RepairBank counting semaphore + per-call
	// conc.Pool design — that pattern produced N × bank.Capacity
	// goroutines under N concurrent BatchStat calls because each call
	// sized its own pool to the entire bank capacity. The shared pool
	// caps total worker goroutines to exactly pool.Capacity().
	repairPool *RepairPool
	// bodyScan is the latest set of body-routing verdicts and the connection
	// scan order they give (body_routing.go).
	bodyScan atomic.Pointer[bodyScan]
	// preferFaster reports the live Prefer Faster Servers setting; nil (a
	// client built outside NewClient) means on.
	preferFaster func() bool
	// statHomes are the pools repair-pool workers are homed on (see
	// statHomePools); fixed at construction.
	statHomes []*ProviderPool
	// statProbing counts the BatchStat calls with a probe out (statProbe).
	statProbing atomic.Int32

	// TCP socket buffer sizes (bytes) applied to every new connection. 0 means
	// "leave OS autotuning untouched". Sized from cfg.Usenet.Socket*Buffer.
	// At high RTT the receive buffer is the single-connection throughput cap
	// (≈ buffer ÷ RTT), so it must cover the bandwidth-delay product.
	sockReadBuf  int
	sockWriteBuf int

	// bw meters per-provider downloaded bytes and enforces per-provider
	// quotas so a provider that hits its daily/weekly/monthly cap is skipped
	// (handing off to lower-priority/backup providers) until it resets.
	bw *BandwidthTracker

	timing clientTiming // fetch phase durations (fetch_timing.go)
}

// SpeedTestResult holds the result of a provider speed test
type SpeedTestResult struct {
	Provider  string    `json:"provider"`
	SpeedMBps float64   `json:"speed_mbps"`
	LatencyMs int64     `json:"latency_ms"`
	BytesRead int64     `json:"bytes_read"`
	TestedAt  time.Time `json:"tested_at"`
	Error     string    `json:"error,omitempty"`
}

// connectionEntry tracks a connection and its provider
type connectionEntry struct {
	conn     *Connection
	provider config.UsenetProvider
	lastUsed time.Time
}

var connectionEntryPool = sync.Pool{
	New: func() any {
		return &connectionEntry{}
	},
}

func acquireConnectionEntry(conn *Connection, provider config.UsenetProvider, lastUsed time.Time) *connectionEntry {
	entry := connectionEntryPool.Get().(*connectionEntry)
	entry.conn = conn
	entry.provider = provider
	entry.lastUsed = lastUsed
	return entry
}

func releaseConnectionEntry(entry *connectionEntry) {
	if entry == nil {
		return
	}
	*entry = connectionEntry{}
	connectionEntryPool.Put(entry)
}

// TimeoutConfig holds all NNTP timeout settings in one place.
// This provides a single location to tune timeout behavior.
type TimeoutConfig struct {
	// Connection establishment timeout
	DialTimeout time.Duration
	// TCP keepalive interval
	KeepAlive time.Duration
	// Auth/handshake deadline after connection
	HandshakeTimeout time.Duration
	// Read deadline for streaming segment data
	StreamBodyTimeout time.Duration
	// Deadline for lightweight health checks (DATE)
	PingTimeout time.Duration
	// Health check connections idle longer than this
	StaleThreshold time.Duration
	// Close connections idle longer than this
	IdleTimeout time.Duration
	// How often to check for idle connections
	ReaperInterval time.Duration
}

// DefaultTimeouts returns production-tuned timeout values.
// These are aggressive to prevent "connection reset by peer" errors
// from long-idle connections.
var DefaultTimeouts = TimeoutConfig{
	DialTimeout:       10 * time.Second,
	KeepAlive:         30 * time.Second,
	HandshakeTimeout:  10 * time.Second,
	StreamBodyTimeout: 60 * time.Second,
	PingTimeout:       1500 * time.Millisecond,
	StaleThreshold:    10 * time.Second,
	IdleTimeout:       20 * time.Second,
	ReaperInterval:    5 * time.Second,
}

// Package-level timeouts used by all clients
var timeouts = normalizeTimeouts(DefaultTimeouts)

func normalizeTimeouts(in TimeoutConfig) TimeoutConfig {
	if in.DialTimeout <= 0 {
		in.DialTimeout = 10 * time.Second
	}
	if in.KeepAlive <= 0 {
		in.KeepAlive = 30 * time.Second
	}
	if in.HandshakeTimeout <= 0 {
		in.HandshakeTimeout = 10 * time.Second
	}
	if in.StreamBodyTimeout <= 0 {
		in.StreamBodyTimeout = 60 * time.Second
	}
	if in.PingTimeout <= 0 {
		in.PingTimeout = 1500 * time.Millisecond
	}
	if in.IdleTimeout <= 0 {
		in.IdleTimeout = 20 * time.Second
	}
	// Keep stale checks meaningful: stale must be >0 and below idle timeout.
	if in.StaleThreshold <= 0 || in.StaleThreshold >= in.IdleTimeout {
		in.StaleThreshold = in.IdleTimeout / 2
		if in.StaleThreshold <= 0 {
			in.StaleThreshold = 10 * time.Second
		}
	}
	if in.ReaperInterval <= 0 {
		in.ReaperInterval = 5 * time.Second
	}
	// Sweep frequently enough to avoid long idle overhang.
	maxReaperInterval := max(in.IdleTimeout/4, time.Second)
	if in.ReaperInterval > maxReaperInterval {
		in.ReaperInterval = maxReaperInterval
	}
	return in
}

// NewClient creates a new connection manager
func NewClient(cfg *config.Config) (*Client, error) {
	providers := cfg.Usenet.Providers
	if len(providers) == 0 {
		return nil, errors.New("no NNTP providers configured")
	}

	// Sort providers by priority (lower number = higher priority)
	sort.Slice(providers, func(i, j int) bool {
		return providers[i].Priority < providers[j].Priority
	})

	// Pre-normalize backbones once. excludes() runs on every connection
	// acquisition (potentially hundreds of times per second under load),
	// and the previous code re-ran strings.ToLower + TrimSpace per call
	// per provider, allocating a fresh string each time. Caching it here
	// turns the hot path into pure map lookups.
	for i := range providers {
		providers[i].Backbone = normalizeBackbone(providers[i].Backbone)
	}

	pools := make(map[string]*ProviderPool)
	for _, p := range providers {
		pp := &ProviderPool{
			conns:  make([]*connectionEntry, 0, p.MaxConnections),
			slots:  make(chan struct{}, p.MaxConnections),
			max:    p.MaxConnections,
			config: p,
		}
		pools[p.Host] = pp
	}

	cm := &Client{
		pools:            pools,
		providers:        providers,
		retries:          cfg.Retries,
		logger:           logger.New("nntp-client"),
		speedTestResults: xsync.NewMap[string, SpeedTestResult](),
		sockReadBuf:      parseSockBuf(cfg.Usenet.SocketReadBuffer),
		sockWriteBuf:     parseSockBuf(cfg.Usenet.SocketWriteBuffer),
	}
	cm.preferFaster = func() bool { return config.Get().Usenet.PreferFasterServersEnabled() }
	cm.timing.since = time.Now()
	// bw first: repair-pool workers read it (statHomeBlocked) from the moment
	// they start.
	cm.bw = newBandwidthTracker(providers, cm.logger)
	cm.statHomes = cm.statHomePools()
	cm.repairPool = cm.newRepairPool(cfg.Repair.NNTPConnectionPercent)

	for _, p := range providers {
		if p.SSL && p.TLSSkipVerify {
			cm.logger.Warn().Str("host", p.Host).
				Msg("TLS certificate check is off for this provider (tls_skip_verify): anyone on the network path can read its login and serve made-up articles")
		}
	}

	// Start background reaper
	go cm.reaper()
	return cm, nil
}

// put returns a connection to the pool and releases the slot.
func (c *Client) put(conn *Connection, provider config.UsenetProvider) {
	if conn == nil {
		return
	}

	pp, ok := c.pools[provider.Host]
	if !ok {
		_ = conn.Close()
		return
	}

	pp.activeConns.Delete(conn) // Deregister from active tracking
	c.endExploreTurn(conn)

	// Don't return closed connections to pool
	if conn.IsClosed() {
		_ = conn.Close()
		pp.releaseSlot() // Release slot
		return
	}

	if c.closed.Load() {
		_ = conn.Close()
		pp.releaseSlot() // Release slot
		return
	}

	entry := acquireConnectionEntry(conn, provider, utils.Now())
	conn.releasedNS = nanotimeNow()
	if conn.checkedOutNS > 0 {
		pp.timing.hold.observe(time.Duration(conn.releasedNS - conn.checkedOutNS))
	}

	pp.mu.Lock()
	// Cap stack size (shouldn't happen with semaphore, but be safe)
	if len(pp.conns) >= pp.max {
		pp.mu.Unlock()
		_ = conn.Close()
		pp.releaseSlot() // Release slot
		return
	}
	pp.conns = append(pp.conns, entry) // Push to stack
	pp.mu.Unlock()

	pp.releaseSlot() // Release slot - connection is now available for reuse
}

// release closes a connection without returning it (for error cases)
func (c *Client) release(conn *Connection) {
	if conn != nil {
		_ = conn.Close()
		c.endExploreTurn(conn)
		if pp, ok := c.pools[conn.address]; ok {
			pp.activeConns.Delete(conn) // Deregister from active tracking
			pp.releaseSlot()            // Release slot
		}
	}
}

// checkEntryHealth reports whether a pooled entry is still usable.
// pingTimedOut is true when its verify ping timed out rather than failing at
// once: a reset means the server dropped this one session, a silent timeout
// means the path to the provider is gone, and every older idle entry with it.
func (c *Client) checkEntryHealth(entry *connectionEntry) (healthy, pingTimedOut bool) {
	if entry == nil || entry.conn == nil {
		return false, false
	}
	// Check if explicitly closed
	if entry.conn.IsClosed() {
		return false, false
	}
	// Check if already closed/expired (though normally caught by reaper)
	// Or check stale threshold
	if time.Since(entry.lastUsed) > timeouts.StaleThreshold {
		if err := entry.conn.ping(); err != nil {
			return false, isTimeoutLike(err)
		}
	}
	return true, false
}

// flushIdle closes every idle pooled connection on pp. Called when a
// checkout's verify ping times out: finding out one by one that the rest are
// dead too would stall that checkout for PingTimeout per entry.
func (c *Client) flushIdle(pp *ProviderPool) {
	pp.mu.Lock()
	drained := pp.conns
	pp.conns = nil
	pp.mu.Unlock()
	for _, entry := range drained {
		conn := entry.conn
		releaseConnectionEntry(entry)
		_ = conn.Close()
	}
}

func isIdleExpired(lastUsed time.Time, now time.Time) bool {
	if lastUsed.IsZero() {
		return false
	}
	return now.Sub(lastUsed) > timeouts.IdleTimeout
}

// ExecuteWithFailover executes an operation with automatic provider failover and retry logic.
// Uses exclusion-based connection acquisition: gets ANY available connection,
// and on retryable errors, retries with exponential backoff before excluding the provider.
// Uses avast/retry-go for retry handling.
//
// A not-found result means some provider answered not-found. A provider that
// only timed out has not answered, so when one remains, its timeout is
// returned instead of the not-found: callers pad and queue PAR2 repair on a
// not-found, and an article one slow provider still holds is not missing.
// A not-found or corrupt copy settled on while another provider gave no
// answer (never asked, refused the command, hung up or answered busy) is
// marked partial (PartialNotFoundError), unless a provider on its backbone
// answered for it.
func (c *Client) ExecuteWithFailover(ctx context.Context, fn func(conn *Connection) error) error {
	_, err := c.executeWithFailover(ctx, providerExclusions{}, nil, fn)
	return err
}

// ExecuteWithFailoverAvoiding is ExecuteWithFailover that asks the providers
// named by avoidHosts only once no other provider can give a connection: for
// a caller retrying an article those providers timed out on, so its next
// try starts elsewhere. They are put back, not left out: if the others are
// excluded (430), busy-failed or cooling down, the avoided ones are asked
// as usual, and what they answer counts as it always does.
func (c *Client) ExecuteWithFailoverAvoiding(ctx context.Context, avoidHosts []string, fn func(conn *Connection) error) error {
	_, err := c.executeWithFailover(ctx, providerExclusions{}, avoidHosts, fn)
	return err
}

// ProviderHosts returns the configured providers' hosts, in priority order.
func (c *Client) ProviderHosts() []string {
	hosts := make([]string, 0, len(c.providers))
	for _, p := range c.providers {
		hosts = append(hosts, p.Host)
	}
	return hosts
}

// ExecuteWithFailoverExcept is ExecuteWithFailover with the providers named
// by exceptHosts left out from the start, each the way a 430 leaves it out
// (with its whole backbone when it has one: a provider on the same backbone
// serves the same copy). On success it also returns the host of the
// provider whose connection fn succeeded on. For asking the other providers
// for an article one provider served a body for that turned out bad only
// later (a PAR2 packet MD5): nothing is counted against the excluded
// providers. With no other provider eligible it fails without running fn.
func (c *Client) ExecuteWithFailoverExcept(ctx context.Context, exceptHosts []string, fn func(conn *Connection) error) (string, error) {
	var exclusions providerExclusions
	for _, h := range exceptHosts {
		found := false
		for _, p := range c.providers {
			if p.Host == h {
				excludeForArticleNotFound(&exclusions, p)
				found = true
			}
		}
		if !found {
			exclusions.excludeHost(h)
		}
	}
	return c.executeWithFailover(ctx, exclusions, nil, fn)
}

// executeWithFailover is ExecuteWithFailover starting from exclusions, and
// returning the host of the provider fn succeeded on. The providers named
// by avoid are left out until no other one gives a connection, then put
// back (see ExecuteWithFailoverAvoiding).
func (c *Client) executeWithFailover(ctx context.Context, exclusions providerExclusions, avoid []string, fn func(conn *Connection) error) (string, error) {
	if c.closed.Load() {
		return "", errClientClosed
	}
	// avoided holds the avoid hosts still left out. None of them is asked
	// while it is, so none can be in exclusions for an answer of its own.
	var avoided []string
	for _, h := range avoid {
		if h == "" || slices.Contains(avoided, h) {
			continue
		}
		if _, already := exclusions.hosts[h]; already {
			continue
		}
		exclusions.excludeHost(h)
		avoided = append(avoided, h)
	}
	putBackAvoided := func() {
		for _, h := range avoided {
			delete(exclusions.hosts, h)
		}
		avoided = nil
	}
	var lastErr error
	// outcomes records what each provider actually answered, so a caller
	// that turns this into a verdict - the reader pads a segment and queues
	// a PAR2 repair on a not-found - can say which providers said what. On
	// 2026-09-22 nine Deep in Orbit articles were padded as missing on every
	// provider while three held them, and nothing logged had the answer.
	var outcomes []ProviderOutcome
	note := func(provider config.UsenetProvider, err error) {
		outcomes = append(outcomes, ProviderOutcome{Host: provider.Host, Kind: outcomeKind(err)})
	}
	// unanswered holds, per host, the timeout from a provider that failed
	// without ever giving a definitive answer for this article. Timeouts
	// only: the reader counts repeated timeouts and pads once a segment has
	// burned maxDownloadTimeoutStreak of them, but nothing converts repeated
	// connection or server-busy errors - holding a 430 back behind one of
	// those would leave a dead article failing every read, never padded.
	var unanswered map[string]error
	// notFound is the last 430 any provider gave. It is the answer once no
	// provider remains unanswered, even when a later provider only failed to
	// connect: that is no answer about the article.
	var notFound error
	// refused holds the providers that refused the command (481/482,
	// 502, 480, a bare 451, 500/501): no answer about the article, so a 430 from
	// another provider is not one every provider gave.
	var refused []config.UsenetProvider
	// noAnswer holds the providers whose last outcome for this article was
	// a connection error (a hang-up, or a reply out of step such as a 500
	// to STAT/BODY) or a server-busy reply (400, 503): host-excluded like a
	// timeout, but no answer about the article either. A 430 or a corrupt
	// copy from the same host later is one, and takes it out again.
	var noAnswer map[string]struct{}
	noteOutcome := func(provider config.UsenetProvider, err error) {
		var nntpErr *Error
		if !errors.As(err, &nntpErr) {
			return
		}
		if nntpErr.Type == ErrorTypeArticleNotFound {
			notFound = err
		}
		switch nntpErr.Type {
		case ErrorTypeTimeout:
			if unanswered == nil {
				unanswered = make(map[string]error)
			}
			unanswered[provider.Host] = err
		default:
			delete(unanswered, provider.Host)
		}
		switch {
		case nntpErr.Type == ErrorTypeConnection || nntpErr.Type == ErrorTypeServerBusy:
			if noAnswer == nil {
				noAnswer = make(map[string]struct{})
			}
			noAnswer[provider.Host] = struct{}{}
		case nntpErr.Type == ErrorTypeArticleNotFound || IsCorruptArticleError(err):
			delete(noAnswer, provider.Host)
		}
	}
	// unaskedHosts lists, in provider order, the providers that gave no
	// answer about the article: never asked (not in exclusions: its dial
	// or checkout failed, it sat in its dial cooldown, or it was outside
	// the serving tier), or asked but refused the command, failed on the
	// connection, answered busy or timed out - each unless a provider on
	// its backbone gave the answer. A 430 settle hands a timeout back
	// before it gets here; a corrupt copy does not, so a provider that
	// only timed out is named here instead.
	unaskedHosts := func() []string {
		var unasked []string
		for _, p := range c.providers {
			gaveNone := !exclusions.excludes(p)
			if !gaveNone && !exclusions.excludesBackbone(p) {
				_, silent := noAnswer[p.Host]
				_, timedOut := unanswered[p.Host]
				gaveNone = silent || timedOut || slices.ContainsFunc(refused, func(r config.UsenetProvider) bool { return r.Host == p.Host })
			}
			if gaveNone && !slices.Contains(unasked, p.Host) {
				unasked = append(unasked, p.Host)
			}
		}
		return unasked
	}

	for providerAttempts := 0; providerAttempts < len(c.providers); providerAttempts++ {
		if ctx.Err() != nil {
			// Ran out of time: the outcomes say which providers were
			// asked, so a caller trying again can start elsewhere.
			return "", withOutcomes(ctx.Err(), outcomes)
		}

		checkoutStart := nanotimeNow()
		conn, connProvider, err := c.getAnyAvailableConnection(ctx, exclusions)
		if err == nil {
			c.timing.checkout.observe(time.Duration(nanotimeNow() - checkoutStart))
		}
		if errors.Is(err, errClientClosed) {
			// Closed mid-call: no other provider will dial either.
			return "", errClientClosed
		}
		if err != nil && len(avoided) > 0 && ctx.Err() == nil {
			// No other provider gives a connection: ask the avoided ones
			// after all. This pass asked nobody, so it does not count.
			putBackAvoided()
			providerAttempts--
			continue
		}
		if err != nil {
			// Not an answer about the article: keep the last provider's
			// verdict. Once every provider is excluded this is "no eligible
			// providers available", which used to overwrite the 430 that
			// excluded the last of them - on providers sharing a backbone a
			// dead article then never read as not-found, so it was never
			// padded or repaired.
			if lastErr == nil {
				lastErr = err
			}
			continue
		}

		// Use retry-go for retry logic with exponential backoff.
		// currentProvider tracks which pool currentConn actually belongs to so
		// returnOrReleaseConn always releases the right semaphore slot.
		var currentConn = conn
		var currentProvider = connProvider
		// errProvider is the provider that produced the error retry.Do
		// finally returns. It is not always currentProvider: the retriable
		// branch below switches providers in anticipation of a retry that
		// the attempt budget may not allow, and charging that provider with
		// the error would exclude one that had not answered.
		errProvider := connProvider
		// Healthy streaming is the overwhelmingly common case. Avoid building
		// retry configuration and invoking retry.Do unless the first execution
		// actually fails. When it does fail, pendingErr lets the retry closure
		// process that first error as attempt 1 so retry counts and failover
		// behavior stay identical to the original path.
		pendingErr := c.executeOnConn(ctx, currentConn, fn)
		if pendingErr == nil {
			c.returnOrReleaseConn(currentConn, currentProvider)
			return currentProvider.Host, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(pendingErr, ctxErr) {
			// The caller gave up: no answer from the provider, so it is
			// neither excluded nor charged.
			c.release(currentConn)
			return "", withOutcomes(ctxErr, outcomes)
		}
		err = retry.Do(
			func() error {
				execErr := pendingErr
				if execErr != nil {
					pendingErr = nil
				} else {
					execErr = c.executeOnConn(ctx, currentConn, fn)
				}
				if execErr == nil {
					return nil
				}
				if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(execErr, ctxErr) {
					// The caller gave up mid-call: not the provider's
					// failure. Recorded (a deadline reads as a timeout
					// there, which the reader avoids on its next try),
					// but neither excluded nor charged. The connection
					// is closed, so it is released below, not pooled.
					note(currentProvider, execErr)
					return retry.Unrecoverable(execErr)
				}

				errProvider = currentProvider
				if errors.Is(execErr, errForeignArticle) {
					if pp := c.pools[currentProvider.Host]; pp != nil {
						pp.foreignBodies.Add(1)
						pp.health.foreignBodies.add(nanotimeNow())
					}
				}
				noteOutcome(currentProvider, execErr)
				note(currentProvider, execErr)
				var nntpErr *Error
				if errors.As(execErr, &nntpErr) {
					switch nntpErr.Type {
					case ErrorTypeConnection, ErrorTypeTimeout, ErrorTypeServerBusy:
						// Retriable error - release the potentially dead connection.
						// Nil currentConn first to prevent double slot-release if new connection acquisition fails.
						releasedConn := currentConn
						failedProvider := currentProvider
						currentConn = nil
						c.release(releasedConn)

						// Get a fresh connection for retry. Prefer a different
						// provider after a connection/timeout/server-busy error;
						// otherwise one slow provider can consume the whole DFS
						// no-progress window before failover gets a chance. If
						// there is no alternative provider, fall back to retrying
						// the same one. Providers already excluded for this
						// article (a 430 on their backbone) stay excluded: asking
						// one again only returns the same 430, now charged to the
						// provider that timed out.
						retryExclusions := exclusions.clone()
						retryExclusions.excludeHost(failedProvider.Host)
						newConn, newProvider, connErr := c.getAnyAvailableConnection(ctx, retryExclusions)
						if connErr != nil {
							newConn, newProvider, connErr = c.getAnyAvailableConnection(ctx, exclusions)
						}
						if connErr != nil && len(avoided) > 0 && ctx.Err() == nil {
							putBackAvoided()
							newConn, newProvider, connErr = c.getAnyAvailableConnection(ctx, exclusions)
						}
						if connErr != nil {
							return retry.Unrecoverable(connErr)
						}
						currentConn = newConn
						currentProvider = newProvider
						return execErr // Retriable

					case ErrorTypeArticleNotFound:
						// Article not found - not retriable, try next provider
						return retry.Unrecoverable(execErr)

					case ErrorTypeAuthentication, ErrorTypePermissionDenied, ErrorTypeProtocol, ErrorTypeInvalidCommand, ErrorTypeUnknown:
						// A refusal that says nothing about the article: go
						// to the next provider. The session's state is
						// unknown (a lost login refuses every later command
						// the same way), so close it rather than pool it.
						releasedConn := currentConn
						currentConn = nil
						c.release(releasedConn)
						c.noteRefusal(currentProvider, execErr)
						return retry.Unrecoverable(execErr)

					case ErrorTypeYencDecode:
						// A corrupt copy fails the same way on every retry here, so
						// go to the next provider. Close the connection rather than
						// pool it: a decode that ended early may have left body
						// bytes unread on the wire.
						if IsCorruptArticleError(execErr) {
							releasedConn := currentConn
							currentConn = nil
							c.release(releasedConn)
						}
						return retry.Unrecoverable(execErr)

					default:
						// Non-retriable error
						return retry.Unrecoverable(execErr)
					}
				} else if customerror.IsPanicError(execErr) {
					// Panic error - release connection.
					// Nil currentConn first to prevent double slot-release after retry loop.
					releasedConn := currentConn
					currentConn = nil
					c.release(releasedConn)
					return retry.Unrecoverable(execErr)
				}
				// Unknown error type - don't retry
				return retry.Unrecoverable(execErr)
			},
			retry.Context(ctx),
			retry.Attempts(uint(c.retries)+1),
			// Retriable errors (connection reset, timeout, server-busy) resolve
			// immediately on a fresh connection — exponential backoff just adds
			// visible stalls during playback and wasted wall-clock during burst
			// precache with no corresponding benefit.
			retry.Delay(10*time.Millisecond),
			retry.DelayType(retry.FixedDelay),
			retry.LastErrorOnly(true),
		)

		if err == nil && len(outcomes) > 0 {
			// Succeeded after at least one provider failed: keep the
			// record, the caller may want it.
			outcomes = append(outcomes, ProviderOutcome{Host: currentProvider.Host, Kind: "ok"})
		}
		// Success
		if err == nil {
			c.returnOrReleaseConn(currentConn, currentProvider)
			return currentProvider.Host, nil
		}

		// Handle failure
		c.returnOrReleaseConn(currentConn, currentProvider)
		lastErr = err

		// Check if we should exclude this provider. The final error came from
		// errProvider - the retry above may have moved off connProvider after
		// a timeout - so that is the provider it describes. Charging a 430 to
		// connProvider instead excluded a provider that had only timed out,
		// and a not-found then came back for an article it holds.
		failedProvider := errProvider
		var nntpErr *Error
		if errors.As(err, &nntpErr) {
			switch nntpErr.Type {
			case ErrorTypeArticleNotFound:
				excludeForArticleNotFound(&exclusions, failedProvider)
			case ErrorTypeConnection, ErrorTypeTimeout, ErrorTypeServerBusy:
				exclusions.excludeHost(failedProvider.Host)
			case ErrorTypeAuthentication, ErrorTypePermissionDenied, ErrorTypeProtocol, ErrorTypeInvalidCommand, ErrorTypeUnknown:
				exclusions.excludeHost(failedProvider.Host)
				refused = append(refused, failedProvider)
			case ErrorTypeYencDecode:
				if !IsCorruptArticleError(err) {
					return "", err
				}
				// Providers on one backbone serve the same damaged copy
				// (Tower of Coins part087 article 86: 767,964 of 768,000
				// bytes on four providers, intact on three others), so skip
				// the backbone as for a 430. If every provider's copy is
				// corrupt, the last decode error is returned as before.
				excludeForArticleNotFound(&exclusions, failedProvider)
			default:
				// Non-retriable error, return immediately
				return "", err
			}
		} else if customerror.IsPanicError(err) {
			exclusions.excludeHost(failedProvider.Host)
		} else {
			// Unknown error type (fn's own, such as its deadline) -
			// return immediately, with what each provider answered.
			return "", withOutcomes(err, outcomes)
		}
	}

	if notFound != nil {
		for _, p := range c.providers {
			terr, ok := unanswered[p.Host]
			if !ok || exclusions.excludesBackbone(p) {
				continue // answered, or a provider on its backbone did
			}
			c.logger.Debug().Str("provider", p.Host).Err(terr).
				Msg("Article not found on the providers that answered; one only timed out, so not treating it as missing")
			return "", withOutcomes(terr, outcomes)
		}
		// Every provider that answered is in exclusions now: a 430 or a
		// corrupt copy excludes its backbone (or host), a timeout,
		// connection error or busy reply its host, and the caller's own
		// exceptions were there from the start. The ones unaskedHosts
		// names gave no answer (never asked, refused, hung up or busy). A
		// 430 or a corrupt copy stays what it is (playback pads on both),
		// marked partial when some provider gave no answer, so a verdict
		// against the release can tell.
		unasked := unaskedHosts()
		settled := notFound
		if IsCorruptArticleError(lastErr) {
			settled = lastErr // corrupt everywhere else: keep the decode error, as before
		}
		if len(unasked) > 0 {
			return "", &PartialNotFoundError{Err: withOutcomes(settled, outcomes), Unasked: unasked}
		}
		return "", withOutcomes(settled, outcomes)
	}
	if lastErr != nil {
		if IsCorruptArticleError(lastErr) {
			if unasked := unaskedHosts(); len(unasked) > 0 {
				return "", &PartialNotFoundError{Err: withOutcomes(lastErr, outcomes), Unasked: unasked}
			}
		}
		return "", withOutcomes(lastErr, outcomes)
	}
	return "", errors.New("all providers failed")
}

// ProviderOutcome is what one provider answered for one article.
type ProviderOutcome struct {
	Host string
	Kind string // ok, not_found, timeout, connection, busy, corrupt, decode, other
}

// FailoverError carries the per-provider outcomes alongside the error
// ExecuteWithFailover settled on. It is transparent: its message is the
// wrapped error's and it unwraps to it, so every IsArticleNotFoundError /
// IsTimeoutError / errors.Is check behaves as if it were not there.
type FailoverError struct {
	Err      error
	Outcomes []ProviderOutcome
}

func (e *FailoverError) Error() string { return e.Err.Error() }
func (e *FailoverError) Unwrap() error { return e.Err }

// FailoverOutcomes returns the per-provider outcomes recorded for err, or nil.
func FailoverOutcomes(err error) []ProviderOutcome {
	var fe *FailoverError
	if errors.As(err, &fe) {
		return fe.Outcomes
	}
	return nil
}

// DescribeOutcomes renders outcomes as "host=kind,host=kind" for a log line.
func DescribeOutcomes(outcomes []ProviderOutcome) string {
	if len(outcomes) == 0 {
		return ""
	}
	parts := make([]string, 0, len(outcomes))
	for _, o := range outcomes {
		parts = append(parts, o.Host+"="+o.Kind)
	}
	return strings.Join(parts, ",")
}

func withOutcomes(err error, outcomes []ProviderOutcome) error {
	if err == nil || len(outcomes) == 0 {
		return err
	}
	return &FailoverError{Err: err, Outcomes: outcomes}
}

func outcomeKind(err error) string {
	if err == nil {
		return "ok"
	}
	if IsCorruptArticleError(err) {
		return "corrupt"
	}
	var nntpErr *Error
	if !errors.As(err, &nntpErr) {
		if errors.Is(err, context.DeadlineExceeded) {
			return "timeout" // fn ran out of its caller's time on this provider
		}
		return "other"
	}
	switch nntpErr.Type {
	case ErrorTypeArticleNotFound:
		return "not_found"
	case ErrorTypeTimeout:
		return "timeout"
	case ErrorTypeConnection:
		return "connection"
	case ErrorTypeServerBusy:
		return "busy"
	case ErrorTypeYencDecode:
		return "decode"
	case ErrorTypeAuthentication, ErrorTypePermissionDenied, ErrorTypeProtocol, ErrorTypeInvalidCommand, ErrorTypeUnknown:
		return "refused"
	default:
		return "other"
	}
}

// noteRefusal handles a refusal status (4xx/5xx other than a 430/423 or a
// busy reply) from a live session on provider: the provider's other idle
// sessions most likely refuse too (a block run out, a lapsed account, a
// lost login), so they are closed, and the provider is routed around like
// one whose dial failed until a dial to it succeeds again. A refusal made
// up on this side (Code below 400, e.g. a malformed reply) leaves the pool.
// A busy reply (400, 503) inside a pipelined STAT window is passed in too
// (batchStatOnProvider): it fails the whole window, not one article.
func (c *Client) noteRefusal(provider config.UsenetProvider, err error) {
	var nntpErr *Error
	if !errors.As(err, &nntpErr) || nntpErr.Code < 400 {
		return
	}
	pp := c.pools[provider.Host]
	if pp == nil {
		return
	}
	c.flushIdle(pp)
	pp.health.sessionRefused.add(nanotimeNow())
	pp.noteDialFailure()
}

// CanServe reports whether a checkout with ctx's priority could be handed a
// connection now, without taking one: some provider sits in the lead tier
// for that priority (not blocked, not demoted by its quota) and at least one
// such provider is not cooling down after failed dials. When it is false the
// reason says which, and an error from that checkout is about the providers,
// not about the article asked for.
func (c *Client) CanServe(ctx context.Context) (bool, string) {
	leadExists := false
	for _, p := range c.providers {
		if c.providerTier(ctx, p) != tierLead {
			continue
		}
		leadExists = true
		if pp := c.pools[p.Host]; pp != nil && pp.isWarm() {
			return true, ""
		}
	}
	if !leadExists {
		return false, "no primary provider can take requests (every one is over its quota, or none is configured)"
	}
	return false, "every primary provider is cooling down after failed connections"
}

// ExecuteOnce runs fn on a single connection from any available provider,
// with no retry and no cross-provider failover - unlike ExecuteWithFailover,
// one failure is the final answer. For latency-sensitive, best-effort
// operations (e.g. the parser's PAR2 source-size probe) where eating a
// multi-provider retry ladder on a dead article costs far more than the
// operation is worth, and a documented fallback estimate covers the loss.
// Callers should wrap ctx with a short deadline: it bounds both connection
// acquisition and the operation (the connection is closed when ctx ends).
func (c *Client) ExecuteOnce(ctx context.Context, fn func(conn *Connection) error) error {
	if c.closed.Load() {
		return errClientClosed
	}
	conn, provider, err := c.getAnyAvailableConnection(ctx, providerExclusions{})
	if err != nil {
		return err
	}
	execErr := c.executeOnConn(ctx, conn, fn)
	if execErr == nil {
		c.returnOrReleaseConn(conn, provider)
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(execErr, ctxErr) {
		c.release(conn)
		return execErr
	}

	// Pool the connection again only after a clean single-line status
	// reply about the article. Anything else (a dead or refusing session,
	// a corrupt body, a recovered panic, an error from fn itself) may have
	// left part of a reply unread, and the next user would read it.
	var nntpErr *Error
	if errors.As(execErr, &nntpErr) {
		switch nntpErr.Type {
		case ErrorTypeArticleNotFound, ErrorTypeGroupNotFound:
			c.returnOrReleaseConn(conn, provider)
			return execErr
		case ErrorTypeAuthentication, ErrorTypePermissionDenied, ErrorTypeProtocol, ErrorTypeInvalidCommand, ErrorTypeUnknown:
			c.noteRefusal(provider, execErr)
		}
	}
	c.release(conn)
	return execErr
}

// returnOrReleaseConn returns a connection to the pool or releases it if closed
func (c *Client) returnOrReleaseConn(conn *Connection, provider config.UsenetProvider) {
	if conn == nil {
		return
	}
	if conn.IsClosed() {
		c.release(conn)
	} else {
		c.put(conn, provider)
	}
}

// getConnectionFromProvider tries to get a connection from a specific provider
func (c *Client) getConnectionFromProvider(ctx context.Context, provider config.UsenetProvider) (*Connection, config.UsenetProvider, error) {
	if c.closed.Load() {
		return nil, provider, errClientClosed
	}
	pp, ok := c.pools[provider.Host]
	if !ok {
		return nil, provider, fmt.Errorf("provider pool not found: %s", provider.Host)
	}

	if err := pp.acquireSlot(ctx, priorityFrom(ctx)); err != nil {
		return nil, provider, err
	}
	// Targeted callers (BatchStat on one provider) need this provider's
	// answer, so a cooldown doesn't stop the dial.
	conn, err := c.getOrCreateFromPool(ctx, pp, provider, true)
	if err != nil {
		pp.releaseSlot()
		return nil, provider, err
	}
	return conn, provider, nil
}

// safeExecute wraps fn execution with panic recovery
func (c *Client) safeExecute(conn *Connection, fn func(conn *Connection) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			c.logger.Error().
				Interface("panic", r).
				Str("host", conn.address).
				Msg("Recovered from panic in NNTP operation")
			err = customerror.NewPanicError(r)
		}
	}()
	return fn(conn)
}

// executeOnConn runs fn on conn and closes conn if ctx ends first, so a
// caller that gives up is not held until the read deadline
// (StreamBodyTimeout, 60 s) by a stalled reply when fn does not watch ctx
// itself. An error fn returns after that is reported as ctx.Err(): the
// caller gave up, the provider did not fail. A closed conn is released by
// returnOrReleaseConn, never pooled.
func (c *Client) executeOnConn(ctx context.Context, conn *Connection, fn func(conn *Connection) error) error {
	if ctx.Done() == nil {
		return c.safeExecute(conn, fn)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	err := c.safeExecute(conn, fn)
	if !stop() {
		// The close may still be running: finish it here, so the
		// connection reads as closed before anyone decides to pool it.
		_ = conn.Close()
		if err != nil {
			return ctx.Err()
		}
	}
	return err
}

// getAnyAvailableConnection gets a connection from ANY provider that isn't excluded.
// Phase 1: Non-blocking scan of all eligible providers (fast path)
// Phase 2: If all busy, race goroutines to get first available slot
//
// Tiering: providers with Backup=true are NOT considered until every
// non-backup ("primary") provider is excluded. A primary's pool being
// merely busy is not enough — the caller waits for a primary slot to free
// up rather than dipping into a backup. This matches the
// unlimited-primary + block-backup-for-completion model and prevents
// block providers from being billed for articles the primary could have
// served given a moment's patience.
//
// Within a tier, providers are still consumed opportunistically across
// hosts — so two unlimited primaries split load the way they do today.
func (c *Client) getAnyAvailableConnection(ctx context.Context, exclusions providerExclusions) (*Connection, config.UsenetProvider, error) {
	// Determine whether any primary is eligible first. Avoid building provider
	// slices on the common path: when a pool has a free slot, the first scan
	// returns immediately. A slice is only needed for the uncommon all-busy
	// fallback that races across providers.
	// Effective serving tiers (recomputed each call from live quota state):
	//   lead  = primary below its soft threshold â carries bulk load
	//   fill  = configured backup, OR a primary in its reserve band â used only
	//           to fill segments the leads can't provide (article-not-found /
	//           connection error), drawing a capped primary's held-back reserve
	//   blocked = at/over hard quota â never used
	//
	// Bulk draws from the lead tier. The fill tier is consulted only when leads
	// EXIST but are all excluded for this segment. If no lead exists at all
	// (every primary at/over its soft cap), bulk fails here rather than spilling
	// onto reserves or metered backups â reserves are a cushion for the normal
	// case (one server capped, others still leading), not a way to keep
	// streaming when every primary is maxed.
	leadExists := false
	leadUsable := false
	for _, p := range c.providers {
		if c.providerTier(ctx, p) != tierLead {
			continue
		}
		leadExists = true
		if !exclusions.excludes(p) {
			leadUsable = true
			break
		}
	}

	target := tierLead
	if !leadUsable {
		if !leadExists {
			return nil, config.UsenetProvider{}, errors.New("no eligible providers available")
		}
		target = tierFill
	}

	// A provider cooling down after failed dials is skipped while another
	// eligible one is warm. When the whole tier is cold, dial anyway, so a
	// single-provider setup still fails fast instead of waiting silently.
	ignoreCooldowns := true
	for _, provider := range c.providers {
		if c.providerTier(ctx, provider) != target || exclusions.excludes(provider) {
			continue
		}
		if c.pools[provider.Host].isWarm() {
			ignoreCooldowns = false
			break
		}
	}

	// Phase 1: Non-blocking scan - try to get a free slot from any provider
	// within the target tier. Priority order, except that a primary measured
	// far slower than the others is tried after them, and so is one that
	// lacks many articles of the file being fetched (body_routing.go).
	eligibleCount := 0
	var scanErr error
	order, turn := c.bodyScanTurn(time.Now(), bodyRetestAllowed(ctx))
	if turn == nil {
		// Not on the one fetch that re-measures a slow primary: that one has
		// to reach it at its priority position.
		order = c.orderLate(order, lateHostsFrom(ctx))
	}
	defer func() {
		// The explorer turn went to no connection from its provider.
		if turn != nil {
			turn.giveBack()
		}
	}()
	for _, provider := range order {
		if c.providerTier(ctx, provider) != target || exclusions.excludes(provider) {
			continue
		}
		eligibleCount++
		pp := c.pools[provider.Host]
		if !ignoreCooldowns && !pp.isWarm() {
			continue // cooling down after failed dials; route around it
		}

		if !pp.tryAcquireSlot() {
			continue // Pool at capacity, try next provider
		}
		// Got a slot - try to get or create connection
		conn, err := c.getOrCreateFromPool(ctx, pp, provider, ignoreCooldowns)
		if err != nil {
			pp.releaseSlot() // Release slot on error
			scanErr = err
			continue // Try next provider
		}
		if turn != nil && turn.host == provider.Host {
			conn.explore, turn = turn, nil
		}
		return conn, provider, nil
	}

	if eligibleCount == 0 {
		return nil, config.UsenetProvider{}, errors.New("no eligible providers available")
	}

	// Phase 2: All providers in the target tier busy - race for first available
	// slot in the tier. When the lead tier is in use this is the wait that lets
	// the fill tier remain idle rather than getting roped in.
	eligible := make([]config.UsenetProvider, 0, eligibleCount)
	for _, provider := range c.providers {
		if c.providerTier(ctx, provider) != target || exclusions.excludes(provider) {
			continue
		}
		if !ignoreCooldowns && !c.pools[provider.Host].isWarm() {
			continue
		}
		eligible = append(eligible, provider)
	}
	if len(eligible) == 0 {
		// The scan's failed dials put every provider left into cooldown.
		// Report that dial error; the next acquisition dials again.
		if scanErr != nil {
			return nil, config.UsenetProvider{}, scanErr
		}
		return nil, config.UsenetProvider{}, errors.New("no eligible providers available")
	}
	return c.raceForConnection(ctx, eligible, ignoreCooldowns)
}

// raceForConnection spawns goroutines that race to acquire a connection slot.
// Returns as soon as any provider has a connection: the first one is handed
// over at once, without waiting for the other racers to finish a ping or a
// dial.
//
// Each goroutine reports exactly one result (success or error) via resultCh, or
// exits silently if it never acquired a slot. Racers still running when the
// call returns put back any connection they get once innerCtx is done, and a
// drain goroutine returns the connections already sent, so no slot is left
// taken whichever way the call ends. A WaitGroup + channel-close ends the
// drain.
//
// allowDial is passed to getOrCreateFromPool: false while some eligible
// provider is warm, so a cooling-down one is not dialed.
func (c *Client) raceForConnection(ctx context.Context, eligible []config.UsenetProvider, allowDial bool) (*Connection, config.UsenetProvider, error) {
	type result struct {
		conn     *Connection
		provider config.UsenetProvider
		err      error
	}

	innerCtx, cancel := context.WithCancel(ctx)
	prio := priorityFrom(ctx)

	// Buffer for all possible results — goroutines that win the slot race send here.
	resultCh := make(chan result, len(eligible))
	var wg sync.WaitGroup

	for _, provider := range eligible {
		wg.Add(1)
		go func(p config.UsenetProvider) {
			defer wg.Done()
			pp := c.pools[p.Host]

			// Wait for a slot, served by priority (respects context)
			if pp.acquireSlot(innerCtx, prio) != nil {
				return // Context cancelled before we got a slot — no send needed
			}

			// Check if context was cancelled while we were waiting
			if innerCtx.Err() != nil {
				pp.releaseSlot() // Release slot
				return
			}

			// Try to get or create connection
			conn, err := c.getOrCreateFromPool(innerCtx, pp, p, allowDial)
			if errors.Is(err, errDialCooldown) {
				conn, err = c.waitForCheckedOut(innerCtx, pp, p)
			}
			if err != nil {
				pp.releaseSlot() // Release slot on error
				select {
				case resultCh <- result{nil, p, err}:
				case <-innerCtx.Done():
				}
				return
			}

			// Send the result; if the inner context was already cancelled (another
			// goroutine won), return our connection to the pool immediately.
			select {
			case resultCh <- result{conn, p, nil}:
				// Slot is still held — the receiver will call returnOrReleaseConn.
			case <-innerCtx.Done():
				c.put(conn, p) // releases slot
			}
		}(provider)
	}

	// Close resultCh once all goroutines have finished so the receiver loop below
	// can terminate without needing an explicit count.
	go func() {
		wg.Wait()
		close(resultCh)
		cancel()
	}()

	// drain gives back every connection still to come; it ends when the
	// last racer has finished and resultCh is closed.
	drain := func() {
		for r := range resultCh {
			if r.conn != nil {
				c.returnOrReleaseConn(r.conn, r.provider)
			}
		}
	}

	// The first success is handed to the caller at once; errors are kept so
	// there is a meaningful one to return when no racer wins.
	var lastErr error
	for {
		select {
		case r, ok := <-resultCh:
			if !ok {
				// Channel closed: every racer finished without a connection.
				if lastErr != nil {
					return nil, config.UsenetProvider{}, lastErr
				}
				return nil, config.UsenetProvider{}, errors.New("failed to get connection from any provider")
			}
			if r.err == nil && r.conn != nil {
				cancel() // Tell losing goroutines to stop ASAP.
				go drain()
				return r.conn, r.provider, nil
			}
			if r.err != nil {
				lastErr = r.err
			}
		case <-ctx.Done():
			// Parent context cancelled: no winner is held here, so cancel the
			// racers and give back in the background whatever they still send.
			cancel()
			go drain()
			return nil, config.UsenetProvider{}, ctx.Err()
		}
	}
}

// cooldownCheckoutWait bounds how long a racer waits for a checked-out
// connection of a provider inside its dial cooldown.
const cooldownCheckoutWait = 2 * time.Second

// waitForCheckedOut is the racer's answer to errDialCooldown: while pp has
// connections checked out, one may come back to the pool soon, so it polls
// the pool for up to cooldownCheckoutWait (bounded by ctx) instead of
// passing the provider over. It counts open connections, not held slots:
// other racers waiting here or dialing hold slots too, and none of them
// brings a connection back. put drops a connection from activeConns just
// before it pushes it onto the pool, so a count of none must hold on two
// polls a tick apart before it gives up. Phase 1 of
// getAnyAvailableConnection never waits here, so a provider with a free
// connection further down the order is not held up; in the race the other
// providers' racers run alongside and the first connection wins.
func (c *Client) waitForCheckedOut(ctx context.Context, pp *ProviderPool, provider config.UsenetProvider) (*Connection, error) {
	timer := time.NewTimer(cooldownCheckoutWait)
	defer timer.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	noneOpen := 0
	for {
		if pp.liveConns() > 0 {
			noneOpen = 0
		} else if noneOpen++; noneOpen >= 2 {
			return nil, errDialCooldown // no open connection: nothing to come back
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, errDialCooldown
		case <-tick.C:
		}
		conn, err := c.getOrCreateFromPool(ctx, pp, provider, false)
		if !errors.Is(err, errDialCooldown) {
			return conn, err
		}
	}
}

// getOrCreateFromPool tries to get an existing connection from pool, or creates a new one.
// Caller must have already acquired a slot (acquireSlot). With allowDial
// false it refuses to dial a provider inside its dial cooldown.
func (c *Client) getOrCreateFromPool(ctx context.Context, pp *ProviderPool, provider config.UsenetProvider, allowDial bool) (*Connection, error) {
	// Try to get existing connection from pool (quick lock)
	for {
		pp.mu.Lock()
		if len(pp.conns) > 0 {
			// Pop from end (LIFO)
			n := len(pp.conns)
			entry := pp.conns[n-1]
			pp.conns[n-1] = nil // Avoid memory leak
			pp.conns = pp.conns[:n-1]
			pp.mu.Unlock()

			now := utils.Now()
			if isIdleExpired(entry.lastUsed, now) {
				conn := entry.conn
				releaseConnectionEntry(entry)
				_ = conn.Close()
				continue
			}

			// Health check outside lock
			healthy, pingTimedOut := c.checkEntryHealth(entry)
			if healthy {
				conn := entry.conn
				releaseConnectionEntry(entry)
				conn.checkedOutNS = nanotimeNow()
				if conn.releasedNS > 0 {
					pp.timing.idle.observe(time.Duration(conn.checkedOutNS - conn.releasedNS))
				}
				pp.activeConns.Store(conn, struct{}{}) // Register as active (checked-out)
				return conn, nil
			}
			// Unhealthy - close and try next pooled connection
			conn := entry.conn
			releaseConnectionEntry(entry)
			_ = conn.Close()
			if pingTimedOut {
				// The freshest idle connection timed out its ping, so the
				// older ones below it are dead too: close them all now.
				c.flushIdle(pp)
			}
			continue
		}
		pp.mu.Unlock()
		break
	}

	// No pooled connection available, create new one
	if c.closed.Load() {
		return nil, errClientClosed
	}
	if !allowDial && pp.inDialCooldown() {
		return nil, errDialCooldown
	}
	// A dial over the provider's connection limit is refused again, so it
	// waits for an open connection to close, cooldown or not.
	if pp.atConnLimit() {
		return nil, errConnLimit
	}
	conn, err := c.createConnection(ctx, provider)
	if err != nil {
		if ctx.Err() == nil {
			pp.noteDialFailure()
			pp.health.noteLoginRefusal(err, nanotimeNow())
			c.noteConnLimitRefusal(pp, provider, err)
		}
		return nil, err
	}
	pp.noteDialSuccess()
	pp.connLimit.Store(0)
	conn.checkedOutNS = nanotimeNow()
	pp.activeConns.Store(conn, struct{}{}) // Register as active (checked-out)
	return conn, nil
}

// parseSockBuf converts a size string ("4MB") to a byte count for SO_RCVBUF/
// SO_SNDBUF. Empty/"0"/invalid/negative → 0, meaning "leave OS autotuning
// untouched". Clamped to a sane ceiling so a typo can't request gigabytes.
func parseSockBuf(s string) int {
	n, err := config.ParseSize(s)
	if err != nil || n <= 0 {
		return 0
	}
	const maxSockBuf = 256 << 20 // 256MB
	if n > maxSockBuf {
		n = maxSockBuf
	}
	return int(n)
}

// socketControl returns a Dialer.Control hook that sets SO_RCVBUF/SO_SNDBUF on
// the socket *before* connect, so the SYN advertises a window scale large
// enough for the configured buffer — the part that actually matters at high
// RTT. Returns nil (no hook, zero overhead) when both sizes are 0. The OS
// still caps the effective size (Linux net.core.rmem_max/wmem_max, macOS
// kern.ipc.maxsockbuf); those sysctls must be raised to realise large windows.
func (c *Client) socketControl() func(network, address string, rc syscall.RawConn) error {
	rb, wb := c.sockReadBuf, c.sockWriteBuf
	if rb <= 0 && wb <= 0 {
		return nil
	}
	return func(_, _ string, rc syscall.RawConn) error {
		return rc.Control(func(fd uintptr) {
			setSocketBuffers(fd, rb, wb)
		})
	}
}

// tuneTCP applies TCP_NODELAY and (re)applies the configured socket buffers
// on the established connection. The pre-connect Control hook does the work
// that matters for window scaling; this reinforces the sizes post-dial and
// covers the TLS-wrapped path. Sizes of 0 are skipped so OS autotuning is
// preserved when the operator opted into it.
func (c *Client) tuneTCP(tcpConn *net.TCPConn) {
	_ = tcpConn.SetNoDelay(true)
	if c.sockReadBuf > 0 {
		_ = tcpConn.SetReadBuffer(c.sockReadBuf)
	}
	if c.sockWriteBuf > 0 {
		_ = tcpConn.SetWriteBuffer(c.sockWriteBuf)
	}
}

// tlsRootCAs is the CA pool SSL provider certificates are verified against;
// nil means the system pool. Tests set it to trust their own CA.
var tlsRootCAs *x509.CertPool

// warnCertFailure logs, once per provider, that a dial failed because the
// provider's certificate did not verify, and how to turn the check off.
func (c *Client) warnCertFailure(provider config.UsenetProvider, err error) {
	var certErr *tls.CertificateVerificationError
	if !errors.As(err, &certErr) {
		return
	}
	if pp, ok := c.pools[provider.Host]; ok && !pp.certWarned.CompareAndSwap(false, true) {
		return
	}
	c.logger.Error().Err(err).Str("host", provider.Host).
		Msg("Provider's TLS certificate did not verify for this host name: use the host name the certificate names, or tick \"Skip certificate check\" for this provider (tls_skip_verify) if you trust the network")
}

// noteConnLimitRefusal caps pp's dialing at its open connection count when
// err is a greeting or login refused for the provider's connection limit,
// and logs once per provider that max_connections is set above that limit.
// With no connection open there is nothing to wait for, so no cap is set.
func (c *Client) noteConnLimitRefusal(pp *ProviderPool, provider config.UsenetProvider, err error) {
	if !isConnLimitRefusal(err) {
		return
	}
	live := pp.liveConns()
	if live > 0 {
		pp.connLimit.Store(int32(live))
	}
	if !pp.connLimitWarned.CompareAndSwap(false, true) {
		return
	}
	c.logger.Warn().Err(err).Str("provider", provider.Host).
		Msgf("provider %s refused a login: connection limit reached with %d open; max_connections is %d, lower it to what the provider allows",
			provider.Host, live, provider.MaxConnections)
}

// createConnection creates a new NNTP connection to a provider
func (c *Client) createConnection(ctx context.Context, provider config.UsenetProvider) (*Connection, error) {
	address := fmt.Sprintf("%s:%d", provider.Host, provider.Port)

	var netConn net.Conn
	var err error

	dialer := &net.Dialer{
		Timeout:   timeouts.DialTimeout,
		KeepAlive: timeouts.KeepAlive,
		Control:   c.socketControl(),
	}

	// TLS if enabled
	if provider.SSL {
		// Dial with TLS directly if possible, or Dial then Wrap
		tlsConfig := &tls.Config{
			ServerName:         provider.Host,
			InsecureSkipVerify: provider.TLSSkipVerify,
			RootCAs:            tlsRootCAs,
			MinVersion:         tls.VersionTLS12,
		}
		// Use tls.Dialer for simpler timeout handling
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    tlsConfig,
		}
		netConn, err = tlsDialer.DialContext(ctx, "tcp", address)
	} else {
		netConn, err = dialer.DialContext(ctx, "tcp", address)
	}

	if err != nil {
		c.warnCertFailure(provider, err)
		return nil, NewConnectionError(fmt.Errorf("dial %s: %w", address, err))
	}

	// Optimize TCP socket (buffer sizing already applied pre-connect via
	// Dialer.Control; this reinforces it and covers the TLS-wrapped conn).
	if tcpConn, ok := netConn.(*net.TCPConn); ok {
		c.tuneTCP(tcpConn)
	}
	if tlsConn, ok := netConn.(*tls.Conn); ok {
		if tcpConn, ok := tlsConn.NetConn().(*net.TCPConn); ok {
			c.tuneTCP(tcpConn)
		}
	}

	// Meter every byte read from this provider's socket. For SSL this wraps
	// the tls.Conn, so we count decrypted NNTP bytes (yEnc body + headers +
	// protocol) — i.e. the transfer volume the provider actually bills.
	var src io.Reader = netConn
	if c.bw != nil {
		src = c.bw.newCountingReader(netConn, provider.Host)
	}
	reader := bufio.NewReaderSize(src, 512*1024)
	writer := bufio.NewWriterSize(netConn, 64*1024)

	conn := &Connection{
		conn:     netConn,
		reader:   reader,
		text:     textproto.NewReader(reader),
		writer:   writer,
		address:  provider.Host,
		port:     provider.Port,
		username: provider.Username,
		password: provider.Password,
		logger:   c.logger.With().Str("host", provider.Host).Logger(),
		onBody: func(n int64, d time.Duration) {
			c.recordBody(provider.Host, n, d)
		},
	}
	if pp, ok := c.pools[provider.Host]; ok {
		conn.timing = &pp.timing
	}

	// Set deadline for handshake (greeting + auth)
	// If the server doesn't respond quickly during setup, we should abort.
	_ = netConn.SetDeadline(utils.Now().Add(timeouts.HandshakeTimeout))
	// The deadline ignores ctx: close the socket when ctx ends, so a dial the
	// caller no longer wants (a lost pool race) frees its slot at once rather
	// than after a server that never greets runs out the handshake timeout.
	stopCloseOnCancel := context.AfterFunc(ctx, func() { _ = netConn.Close() })
	defer stopCloseOnCancel()

	// Read greeting
	line, err := reader.ReadString('\n')
	if err != nil {
		_ = netConn.Close()
		return nil, NewConnectionError(fmt.Errorf("read greeting: %w", err))
	}
	if !strings.HasPrefix(line, "200") && !strings.HasPrefix(line, "201") {
		_ = netConn.Close()
		return nil, NewConnectionError(fmt.Errorf("unexpected greeting: %s", line))
	}

	// Authenticate
	if provider.Username != "" {
		if err := conn.authenticate(); err != nil {
			_ = netConn.Close()
			return nil, fmt.Errorf("auth: %w", err)
		}
	}

	if !stopCloseOnCancel() {
		// ctx ended as the handshake finished: the socket is already closed.
		return nil, NewConnectionError(fmt.Errorf("handshake: %w", ctx.Err()))
	}

	// Clear deadline for normal operation
	_ = netConn.SetDeadline(time.Time{})

	return conn, nil
}

// reaper periodically closes idle connections
func (c *Client) reaper() {
	ticker := time.NewTicker(timeouts.ReaperInterval)
	defer ticker.Stop()

	for range ticker.C {
		if c.closed.Load() {
			return
		}
		c.reapIdleConnections()
	}
}

func (c *Client) reapIdleConnections() {
	now := utils.Now()
	for _, pp := range c.pools {
		pp.mu.Lock()

		// LIFO Stack: Oldest (least recently used) items are at index 0.
		// Find first non-expired connection; all after it are newer and valid.
		expiredCount := 0
		for _, entry := range pp.conns {
			if isIdleExpired(entry.lastUsed, now) {
				_ = entry.conn.Close()
				expiredCount++
			} else {
				// Found a valid one - stop here
				break
			}
		}

		// Remove expired connections from the front of the slice
		if expiredCount > 0 {
			for i := 0; i < expiredCount; i++ {
				releaseConnectionEntry(pp.conns[i])
			}
			// Shift remaining items to front
			remaining := len(pp.conns) - expiredCount
			copy(pp.conns, pp.conns[expiredCount:])
			// Nil out trailing pointers to help GC
			for i := remaining; i < len(pp.conns); i++ {
				pp.conns[i] = nil
			}
			pp.conns = pp.conns[:remaining]
		}

		pp.mu.Unlock()
	}
}

// Stats returns current pool statistics
func (c *Client) Stats() map[string]any {
	if c.closed.Load() {
		return nil
	}

	stats := make(map[string]any)
	providers := make([]map[string]any, 0, len(c.providers))

	totalActive := 0
	totalIdle := 0
	totalMax := 0

	for _, p := range c.providers {
		pp, ok := c.pools[p.Host]
		if !ok {
			continue
		}

		pp.mu.Lock()
		idle := len(pp.conns)
		pp.mu.Unlock()

		// Active = slots in use (tokens in the semaphore channel)
		active := len(pp.slots)
		maxC := pp.max

		totalActive += active
		totalIdle += idle
		totalMax += maxC

		providerInfo := map[string]any{
			"host":            p.Host,
			"port":            p.Port,
			"max_connections": maxC,
			"active":          active,
			"idle":            idle,
			"ssl":             p.SSL,
			// Computed live (not cached) so a soft-threshold demotion or a
			// calendar-aligned quota reset is reflected on the very next poll.
			"tier": tierLabel(c.providerTier(context.Background(), p)),
			// Body download rate the connection order judges by, and whether
			// that order currently tries this provider after the other
			// primaries (body_routing.go). 0 until measured.
			"body_mib_s":    float64(pp.body.bytesPerSec.Load()) / (1 << 20),
			"body_deferred": c.bodyRoutingOn() && pp.body.slow.Load(),
			// BODY replies refused as another upload's article (yEnc part
			// number or size not the one asked for); each was failed over
			// as a 430. Normally 0.
			"body_foreign": pp.foreignBodies.Load(),
			// Per-STAT latency BatchStat routing judges by (stat_routing.go),
			// 0 until measured, and how many pipelined STAT windows were
			// discarded because their replies did not line up.
			"stat_ms":      float64(pp.stat.nsPerStat.Load()) / 1e6,
			"stat_desyncs": pp.stat.desyncs.Load(),
			// Failed STAT checkouts and windows that cost this provider the
			// routing error penalty (desyncs included), then by cause; and
			// windows cut short by a cancelled caller, which cost nothing.
			"stat_errors":       pp.stat.penalties(),
			"stat_err_checkout": pp.stat.errCheckout.Load(),
			"stat_err_timeout":  pp.stat.errTimeout.Load(),
			"stat_err_eof":      pp.stat.errEOF.Load(),
			"stat_err_closed":   pp.stat.errClosed.Load(),
			"stat_err_other":    pp.stat.errOther.Load(),
			"stat_err_refused":  pp.stat.errRefused.Load(),
			"stat_cancelled":    pp.stat.cancelled.Load(),
			// Checks (one file's articles each) that moved this provider
			// to the back because it had none of them (statHint).
			"stat_hint_demotions": pp.stat.hintDemotions.Load(),
			// The same, decided by the probe before the check's chunks
			// started (statProbe).
			"stat_probe_demotions": pp.stat.probeDemotions.Load(),
			// Refused logins by kind, refused sessions, dial cooldowns,
			// foreign bodies, STAT penalties and body deferrals, each
			// since start and in the last hour (health.go).
			"health": pp.health.snapshot(nanotimeNow()),
			// Seconds left in the dial cooldown (0 = none), and the open
			// count dialing is held at after a connection-limit refusal
			// (0 = no cap).
			"dial_cooldown_s": pp.cooldownLeft().Seconds(),
			"conn_limit_cap":  pp.connLimit.Load(),
		}

		// Add speed test result if available
		if result, ok := c.speedTestResults.Load(p.Host); ok {
			providerInfo["speed_test"] = map[string]any{
				"latency_ms": result.LatencyMs,
				"speed_mbps": result.SpeedMBps,
				"bytes_read": result.BytesRead,
				"tested_at":  result.TestedAt.Format("2006-01-02T15:04:05Z07:00"),
				"error":      result.Error,
			}
		}

		// Add bandwidth usage / quota state
		if c.bw != nil {
			if bw, ok := c.bw.Snapshot(p.Host); ok {
				providerInfo["bytes_used"] = bw.BytesUsed
				providerInfo["quota_bytes"] = bw.QuotaBytes
				providerInfo["reserve_bytes"] = bw.ReserveBytes
				providerInfo["soft_threshold"] = bw.SoftThreshold
				providerInfo["quota_period"] = bw.Period
				providerInfo["quota_exceeded"] = bw.Exceeded
				providerInfo["fill_only"] = bw.FillOnly
				if !bw.ResetAt.IsZero() {
					providerInfo["quota_reset_at"] = bw.ResetAt.Format("2006-01-02T15:04:05Z07:00")
				}
			}
		}

		providers = append(providers, providerInfo)
	}

	poolStats := map[string]any{
		"max_connections": totalMax,
		"total_created":   totalActive + totalIdle,
		"active":          totalActive,
		"idle":            totalIdle,
	}

	stats["pool"] = poolStats
	stats["providers"] = providers
	stats["fetch_timing"] = c.timingSnapshot()

	return stats
}

func (c *Client) Stat(ctx context.Context, messageID string) (int, string, error) {
	if c.closed.Load() {
		return 0, "", errClientClosed
	}

	var num int
	var id string
	err := c.ExecuteWithFailover(ctx, func(conn *Connection) error {
		n, echoed, statErr := conn.Stat(messageID)
		if statErr != nil {
			return statErr
		}
		num = n
		id = echoed
		return nil
	})
	return num, id, err
}

type batchStatState struct {
	sawNotFound bool
	sawOtherErr bool
	lastErr     error
	exclusions  providerExclusions
}

type providerExclusions struct {
	hosts     map[string]struct{}
	backbones map[string]struct{}
}

func (e *providerExclusions) excludeHost(host string) {
	if host == "" {
		return
	}
	if e.hosts == nil {
		e.hosts = make(map[string]struct{})
	}
	e.hosts[host] = struct{}{}
}

func (e *providerExclusions) excludeBackbone(backbone string) {
	backbone = normalizeBackbone(backbone)
	if backbone == "" {
		return
	}
	if e.backbones == nil {
		e.backbones = make(map[string]struct{})
	}
	e.backbones[backbone] = struct{}{}
}

func (e providerExclusions) excludes(provider config.UsenetProvider) bool {
	// Fast path: the overwhelming majority of acquisitions happen with
	// no exclusions in flight (first attempt before any failover). Skip
	// the map lookups and backbone work entirely.
	if e.hosts == nil && e.backbones == nil {
		return false
	}
	if _, ok := e.hosts[provider.Host]; ok {
		return true
	}
	// Backbone is pre-normalized at NewClient time, so no per-call
	// strings.ToLower / TrimSpace allocation here.
	if provider.Backbone == "" {
		return false
	}
	_, ok := e.backbones[provider.Backbone]
	return ok
}

// excludesBackbone reports whether provider's backbone (not its host) is
// excluded - a provider on it answered not-found for this article.
func (e providerExclusions) excludesBackbone(provider config.UsenetProvider) bool {
	if provider.Backbone == "" || e.backbones == nil {
		return false
	}
	_, ok := e.backbones[provider.Backbone]
	return ok
}

// clone returns an independent copy of e.
func (e providerExclusions) clone() providerExclusions {
	var out providerExclusions
	for h := range e.hosts {
		out.excludeHost(h)
	}
	for b := range e.backbones {
		out.excludeBackbone(b)
	}
	return out
}

func normalizeBackbone(backbone string) string {
	return strings.ToLower(strings.TrimSpace(backbone))
}

func excludeForArticleNotFound(exclusions *providerExclusions, provider config.UsenetProvider) {
	if exclusions == nil {
		return
	}
	// Backbone is pre-normalized at NewClient time, so we read it raw.
	if provider.Backbone != "" {
		exclusions.excludeBackbone(provider.Backbone)
		return
	}
	exclusions.excludeHost(provider.Host)
}

// BatchStat checks the availability of many message IDs using NNTP STAT. Each
// worker holds one repair-bank token for its lifetime, so the total number of
// concurrent NNTP connections used by all in-flight BatchStat calls never
// exceeds the bank's capacity. When the client has no bank configured, a small
// default worker count is used. Early-bailout: stops sampling the rest of
// messageIDs as soon as one segment is confirmed missing - callers here only
// ever need a pass/fail availability read, not a complete accounting, so
// there's no reason to keep STAT-ing once the file is already known damaged.
// Use BatchStatComplete instead when the caller needs every miss counted.
func (c *Client) BatchStat(ctx context.Context, messageIDs []string) (*BatchStatResult, error) {
	return c.batchStat(ctx, messageIDs, false)
}

// BatchStatComplete is BatchStat without the early-bailout: every message ID
// is STAT-ed regardless of earlier misses, so the caller sees a complete,
// exhaustive accounting of what's missing rather than just a pass/fail
// signal. Used by the read-only damage screen (see
// usenet.OverlayScreenFile), which needs the full missing-segment count to
// project a verdict - the nightly sweep's fixed sample intentionally never
// sees this, so this is the only way to get it.
func (c *Client) BatchStatComplete(ctx context.Context, messageIDs []string) (*BatchStatResult, error) {
	return c.batchStat(ctx, messageIDs, true)
}

// statProgressKey carries a WithStatProgress callback on a context.
type statProgressKey struct{}

// WithStatProgress returns a context that makes a BatchStat or
// BatchStatComplete call report its progress: fn is called with the number
// of message IDs each finished chunk checked. A chunk that failed as a whole
// is not reported, so the total may fall short of the IDs asked about. fn is
// called from the pool's workers, several at once, and must not block.
func WithStatProgress(ctx context.Context, fn func(checked int)) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, statProgressKey{}, fn)
}

// statExcludedHostsKey carries a WithStatExcludedHosts set on a context.
type statExcludedHostsKey struct{}

// WithStatExcludedHosts returns a context that makes a BatchStat or
// BatchStatComplete call leave the given providers out: they are not asked,
// so their answers cannot settle an article as present. For a caller that
// has caught a provider reporting a known-dead article present and wants
// the others' view. Exclusion is by host only - another provider on the
// same backbone is still asked. A not-found result then means not found on
// every provider that was asked, not on every provider configured.
func WithStatExcludedHosts(ctx context.Context, hosts []string) context.Context {
	if len(hosts) == 0 {
		return ctx
	}
	set := make(map[string]struct{}, len(hosts))
	for _, h := range hosts {
		if h != "" {
			set[h] = struct{}{}
		}
	}
	if len(set) == 0 {
		return ctx
	}
	return context.WithValue(ctx, statExcludedHostsKey{}, set)
}

// statExcludedHosts returns ctx's WithStatExcludedHosts set (nil for none).
func statExcludedHosts(ctx context.Context) map[string]struct{} {
	set, _ := ctx.Value(statExcludedHostsKey{}).(map[string]struct{})
	return set
}

// StatHostExcluded reports whether ctx leaves host out of a batch STAT (see
// WithStatExcludedHosts). For a stand-in STAT that has to honour the option.
func StatHostExcluded(ctx context.Context, host string) bool {
	_, ok := statExcludedHosts(ctx)[host]
	return ok
}

// ReportStatProgress calls the WithStatProgress callback on ctx, if any.
func ReportStatProgress(ctx context.Context, checked int) {
	if fn, ok := ctx.Value(statProgressKey{}).(func(int)); ok && checked > 0 {
		fn(checked)
	}
}

// batchStat is the shared implementation behind BatchStat and
// BatchStatComplete - see those for what exhaustive changes.
func (c *Client) batchStat(ctx context.Context, messageIDs []string, exhaustive bool) (*BatchStatResult, error) {
	if c.closed.Load() {
		return nil, errClientClosed
	}
	if len(messageIDs) == 0 {
		return &BatchStatResult{}, nil
	}

	// Early-bailout (skipped when exhaustive): cancelled the moment a segment
	// is found definitively missing (not-found across all providers), so the
	// remaining sample's workers stop at their per-chunk ctx.Err() checks
	// instead of completing the full STAT sweep. defer cancel() also covers
	// the normal return path. parent is the caller's context: the call
	// returns when it ends (see the wait below), not when the bailout fires.
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Per-chunk batch size is adaptive: we want enough chunks to keep
	// every pool worker busy on this BatchStat call, but not so few IDs
	// per chunk that we pay the per-chunk overhead (provider-acquire
	// round-trips, per-call slice allocations in batchStatAcrossProviders,
	// callback dispatch) on near-nothing.
	//
	// Ceiling: keeps cancellation latency and connection-drop blast
	// radius bounded for a single chunk's worth of STATs.
	// Floor: smaller than this and per-chunk overhead starts dominating
	// the actual STAT round-trip.
	// Both are whole pipeline windows; pickStatBatchSize keeps every size in
	// between to whole windows too.
	const (
		statBatchSize    = 3 * statPipelineDepth
		statBatchMinSize = statPipelineDepth
	)
	batchSize := pickStatBatchSize(len(messageIDs), c.repairPool.Capacity(), statBatchSize, statBatchMinSize)

	type chunk struct {
		startIdx   int
		messageIDs []string
	}
	chunks := make([]chunk, 0, (len(messageIDs)+batchSize-1)/batchSize)
	for i := 0; i < len(messageIDs); i += batchSize {
		end := min(i+batchSize, len(messageIDs))
		chunks = append(chunks, chunk{startIdx: i, messageIDs: messageIDs[i:end]})
	}

	allResults := make([]StatResult, len(messageIDs))
	for i, msgID := range messageIDs {
		allResults[i].MessageID = msgID
	}

	// Each chunk submits to the shared RepairPool. Concurrency is bounded
	// by the pool's worker count, NOT by a per-call pool — so M concurrent
	// BatchStat calls share the same pool.Capacity() workers in FIFO
	// arrival order instead of each spinning up its own bank-sized pool.
	// Tasks write disjoint index ranges of allResults under resMu: once the
	// caller's context ends the call returns without waiting for chunks still
	// queued or running, and returned/finished stop their late callbacks from
	// writing into a result already handed back.
	var (
		resMu    sync.Mutex
		returned bool
		finished = make([]bool, len(chunks))
	)
	markChunkErr := func(startIdx, n int, e error) {
		for i := startIdx; i < startIdx+n; i++ {
			allResults[i].Available = false
			allResults[i].Error = e
		}
	}
	// One call checks one file's articles, so what its first chunks learn
	// about a provider (it has none of them) steers the rest. See statHint.
	hint := c.newStatHint()
	// Before any chunk starts, ask the fast providers about a few of the
	// articles, so the chunks don't begin on one that has none (statProbe).
	probeDone := c.statProbe(ctx, messageIDs, hint)
	defer func() {
		cancel() // ends a probe still waiting on a provider's slow misses
		probeDone()
	}()
	var bailOnce sync.Once
	var wg sync.WaitGroup
	for ci, ch := range chunks {
		wg.Add(1)
		err := c.repairPool.Submit(ctx, ch.messageIDs, hint, func(results []StatResult, taskErr error) {
			defer wg.Done()
			resMu.Lock()
			if returned {
				resMu.Unlock()
				return
			}
			finished[ci] = true
			if taskErr != nil {
				// Mirrors the previous behaviour: a chunk-level connection
				// error fails the whole chunk (partial results discarded).
				markChunkErr(ch.startIdx, len(ch.messageIDs), taskErr)
				resMu.Unlock()
				return
			}
			for i := range results {
				allResults[ch.startIdx+i] = results[i]
			}
			resMu.Unlock()
			ReportStatProgress(ctx, len(results))
			// Bail out the rest of the sample as soon as one segment is
			// definitively missing — not-found on every provider, so the
			// terminal classification carries an ArticleNotFound error.
			// Per-segment provider failover has already completed inside
			// this chunk before we get here, so this never short-circuits
			// failover. Skipped entirely in exhaustive mode - the caller
			// wants every miss, not just the first.
			if !exhaustive {
				for _, r := range results {
					if !r.Available && IsArticleNotFoundError(r.Error) {
						bailOnce.Do(cancel)
						break
					}
				}
			}
		})
		if err != nil {
			// Submit refused the task — caller's ctx expired before a worker
			// took it, or the pool is shutting down. Synthesize a chunk-wide
			// error so the result vector still has the right shape.
			resMu.Lock()
			finished[ci] = true
			markChunkErr(ch.startIdx, len(ch.messageIDs), err)
			resMu.Unlock()
			wg.Done()
		}
	}
	// Wait for every chunk, or for the caller's context to end. A chunk can
	// sit queued for a long time when no worker's home is eligible for it;
	// the caller's deadline still holds. Chunks not answered by then carry
	// its error (counted as errors, not as missing).
	allDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(allDone)
	}()
	select {
	case <-allDone:
	case <-parent.Done():
	}
	resMu.Lock()
	returned = true
	if err := parent.Err(); err != nil {
		for ci, ch := range chunks {
			if !finished[ci] {
				markChunkErr(ch.startIdx, len(ch.messageIDs), err)
			}
		}
	}
	resMu.Unlock()

	result := &BatchStatResult{
		Results:    allResults,
		TotalCount: len(messageIDs),
	}
	result.FoundCount, result.ErrorCount = tallyStatResults(allResults)
	return result, nil
}

// tallyStatResults counts found results and errors. Article-not-found is not
// an error for the caller's availability decision (TotalCount - Found -
// Error is its missing count); every other failure is. So is a result with
// neither Available nor an Error: nothing produces one today, but read as
// missing it would reject a release on no evidence.
func tallyStatResults(results []StatResult) (found, errs int) {
	for _, r := range results {
		if r.Available {
			found++
			continue
		}
		var nntpErr *Error
		if r.Error != nil && errors.As(r.Error, &nntpErr) && nntpErr.Type == ErrorTypeArticleNotFound {
			continue
		}
		errs++
	}
	return found, errs
}

// batchStatAcrossProviders STATs one chunk: on home first, then whatever is
// still unresolved on each remaining provider in statOrder. hint (nil for
// none) is shared by the chunks of one BatchStat call: providers it marks
// absent are asked last, and it is re-read before each provider so a chunk
// already under way benefits from what the others have learned meanwhile.
// A message ID that cannot be sent is missing at once and asked of no
// provider: in a pipelined window it would fail every other ID with it.
func (c *Client) batchStatAcrossProviders(ctx context.Context, messageIDs []string, home config.UsenetProvider, hint *statHint) ([]StatResult, error) {
	results := make([]StatResult, len(messageIDs))
	states := make([]batchStatState, len(messageIDs))
	unresolved := make([]int, 0, len(messageIDs))
	for i, msgID := range messageIDs {
		results[i].MessageID = msgID
		if asked := FormatMessageID(msgID); badCommandArg("STAT", asked) {
			results[i].Error = BadMessageIDAsNotFound(fmt.Errorf("STAT %q: %w", asked, errBadCommandArg))
			continue
		}
		unresolved = append(unresolved, i)
	}

	order := c.statOrder(home)
	skipHosts := statExcludedHosts(ctx)
	for next := range order {
		if len(unresolved) == 0 {
			break
		}
		c.applyStatHint(hint, order[next:])
		provider := order[next]
		if ctx.Err() != nil {
			return results, ctx.Err()
		}
		if _, skip := skipHosts[provider.Host]; skip {
			continue
		}

		queryIdxs := make([]int, 0, len(unresolved))
		chunkIDs := make([]string, 0, len(unresolved))
		for _, idx := range unresolved {
			if states[idx].exclusions.excludes(provider) {
				continue
			}
			queryIdxs = append(queryIdxs, idx)
			chunkIDs = append(chunkIDs, messageIDs[idx])
		}
		if len(queryIdxs) == 0 {
			continue
		}

		providerResults, err := c.batchStatOnProvider(ctx, provider, chunkIDs)
		if err != nil && len(providerResults) == 0 {
			for _, idx := range queryIdxs {
				states[idx].sawOtherErr = true
				states[idx].lastErr = err
			}
			continue
		}

		answered, found := 0, 0
		nextUnresolved := make([]int, 0, len(unresolved))
		queryPos := 0
		for _, idx := range unresolved {
			if states[idx].exclusions.excludes(provider) {
				nextUnresolved = append(nextUnresolved, idx)
				continue
			}

			if queryPos >= len(providerResults) {
				states[idx].sawOtherErr = true
				if err != nil {
					states[idx].lastErr = err
				} else {
					states[idx].lastErr = NewConnectionError(fmt.Errorf("provider %s returned incomplete batch results", provider.Host))
				}
				nextUnresolved = append(nextUnresolved, idx)
				continue
			}

			res := providerResults[queryPos]
			queryPos++
			if res.Available {
				results[idx] = res
				results[idx].Host = provider.Host
				answered++
				found++
				continue
			}

			var nntpErr *Error
			if res.Error != nil && errors.As(res.Error, &nntpErr) && nntpErr.Type == ErrorTypeArticleNotFound {
				answered++
				states[idx].sawNotFound = true
				excludeForArticleNotFound(&states[idx].exclusions, provider)
			} else {
				states[idx].sawOtherErr = true
				if res.Error != nil {
					states[idx].lastErr = res.Error
				} else if err != nil {
					states[idx].lastErr = err
				} else {
					states[idx].lastErr = NewConnectionError(fmt.Errorf("provider %s returned an empty STAT result for %s", provider.Host, res.MessageID))
				}
			}
			nextUnresolved = append(nextUnresolved, idx)
		}
		unresolved = nextUnresolved
		// Only found and not-found replies count: a failed window says
		// nothing about what the provider holds.
		hint.add(provider.Host, answered, found)
	}

	for _, idx := range unresolved {
		switch {
		case states[idx].sawNotFound && !states[idx].sawOtherErr:
			results[idx].Available = false
			results[idx].Error = classifyNNTPError(430, fmt.Sprintf("segment %s not found on any provider", results[idx].MessageID))
		case states[idx].lastErr != nil:
			results[idx].Available = false
			results[idx].Error = states[idx].lastErr
		case states[idx].sawNotFound:
			results[idx].Available = false
			results[idx].Error = NewConnectionError(fmt.Errorf("segment %s not found on some providers but could not be verified on others", results[idx].MessageID))
		default:
			results[idx].Available = false
			results[idx].Error = NewConnectionError(fmt.Errorf("segment %s could not be verified on any provider", results[idx].MessageID))
		}
	}

	return results, nil
}

// statPipelineDepth is how many STATs share one write and one connection
// checkout. The connection goes back to the pool after every window, so a
// playback read arriving while every slot is busy waits for at most one
// window, not a whole chunk.
const statPipelineDepth = 16

// batchStatOnProvider STATs messageIDs on provider, statPipelineDepth at a
// time in pipelined windows (Connection.StatBatch), and records the
// provider's per-STAT latency for routing. Only found articles are timed:
// providers answer "no such article" 40-100x slower than a hit (a production
// install: eweka ~450 ms, newshosting ~1.2 s, against ~10 ms), so misses - and
// every fall-through chunk is all misses - would make a fast provider look
// slow. A connection that can't be had or a window that fails records
// statErrorPenalty, counted and logged by cause (notePenalty); a window cut
// short by the caller's context does not. Windows already read are kept when
// a later one fails.
func (c *Client) batchStatOnProvider(ctx context.Context, provider config.UsenetProvider, messageIDs []string) ([]StatResult, error) {
	var hitTime time.Duration
	hits := 0
	results := make([]StatResult, 0, len(messageIDs))
	for start := 0; start < len(messageIDs); start += statPipelineDepth {
		if err := ctx.Err(); err != nil {
			c.recordStatHits(provider, hitTime, hits)
			return results, err
		}
		end := min(start+statPipelineDepth, len(messageIDs))
		began := time.Now()
		conn, providerCfg, err := c.getConnectionFromProvider(ctx, provider)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, errClientClosed) {
				c.notePenalty(provider, statCauseCheckout, err, end-start, start, len(messageIDs), time.Since(began))
			} else {
				c.recordStatHits(provider, hitTime, hits)
			}
			return results, err
		}

		// A cancelled sweep closes the connection to unblock the reads.
		stopCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
		began = time.Now()
		window, windowHitTime, statErr := conn.StatBatch(messageIDs[start:end])
		took := time.Since(began)
		stopCancel()
		if errors.Is(statErr, errBadCommandArg) {
			// Refused before anything was written: the connection is
			// in step and the provider did nothing wrong.
			c.returnOrReleaseConn(conn, providerCfg)
			c.recordStatHits(provider, hitTime, hits)
			return append(results, window...), statErr
		}
		if statErr != nil {
			c.release(conn)
			if ctxErr := ctx.Err(); ctxErr != nil {
				if pp, ok := c.pools[provider.Host]; ok {
					pp.stat.cancelled.Add(1)
				}
				c.recordStatHits(provider, hitTime, hits)
				for i := range window {
					window[i].Error = ctxErr
				}
				return append(results, window...), ctxErr
			}
			cause := statFailureCause(statErr)
			switch cause {
			case statCauseDesync:
				c.logger.Warn().Err(statErr).Str("provider", provider.Host).Int("window", end-start).
					Msg("STAT pipeline replies did not line up; discarded the window and closed the connection")
			case statCauseRefused:
				// The provider turned the session away (a lost login,
				// a block run out): its other sessions likely refuse
				// too, so route around it as the failover path does.
				var refused *statRefusal
				errors.As(statErr, &refused)
				c.logger.Warn().Str("provider", provider.Host).Int("code", refused.Reply.Code).Int("window", end-start).
					Msgf("%s; discarded the window and closed the connection", refused.Error())
				c.noteRefusal(provider, refused.Reply)
			}
			c.notePenalty(provider, cause, statErr, end-start, start, len(messageIDs), took)
			return append(results, window...), statErr
		}
		for _, r := range window {
			if r.Available {
				hits++
			}
		}
		hitTime += windowHitTime
		results = append(results, window...)
		c.returnOrReleaseConn(conn, providerCfg)
	}

	c.recordStatHits(provider, hitTime, hits)
	return results, nil
}

// Close shuts down the connection manager
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil
	}

	var totalClosed int
	for _, pp := range c.pools {
		pp.mu.Lock()
		// Close idle connections
		for _, entry := range pp.conns {
			_ = entry.conn.Close()
			releaseConnectionEntry(entry)
			totalClosed++
		}
		pp.conns = nil
		pp.mu.Unlock()

		// Force-close active (checked-out) connections to unblock any in-flight operations.
		// This causes StreamBody/sendCommand reads to fail immediately, allowing prefetch
		// workers to exit and SegmentFetcher.Close() to complete without hanging.
		pp.activeConns.Range(func(key, _ any) bool {
			_ = key.(*Connection).Close()
			totalClosed++
			return true
		})
	}

	// Stop the BatchStat worker pool last — its workers may be holding
	// connections we just force-closed, which makes them return with
	// errors and exit cleanly.
	c.repairPool.Stop()

	if c.bw != nil {
		c.bw.Close()
	}

	c.logger.Info().
		Int("total_closed", totalClosed).
		Msg("Connection manager closed")

	return nil
}

// SpeedTest runs a speed test for a specific provider.
func (c *Client) SpeedTest(ctx context.Context, providerHost string, messageID string) SpeedTestResult {
	result := SpeedTestResult{
		Provider: providerHost,
		TestedAt: utils.Now(),
	}

	// Find the provider by host
	var targetProvider *config.UsenetProvider
	for i := range c.providers {
		if c.providers[i].Host == providerHost {
			targetProvider = &c.providers[i]
			break
		}
	}

	if targetProvider == nil {
		// Not stored: the name is whatever the caller sent, and nothing
		// prunes the map.
		result.Error = "provider not found"
		return result
	}

	// Create connection
	conn, err := c.createConnection(ctx, *targetProvider)
	if err != nil {
		result.Error = fmt.Sprintf("connection failed: %v", err)
		c.speedTestResults.Store(providerHost, result)
		return result
	}
	defer func(conn *Connection) {
		_ = conn.Close()
	}(conn)

	// Measure latency using ping (true network RTT)
	// time.Now, not the cached utils.Now: that one lags by up to 500 ms.
	pingStart := time.Now()
	if err := conn.ping(); err != nil {
		result.Error = fmt.Sprintf("ping failed: %v", err)
		c.speedTestResults.Store(providerHost, result)
		return result
	}
	result.LatencyMs = time.Since(pingStart).Milliseconds()

	// If no messageID provided, just return latency
	if messageID == "" {
		c.speedTestResults.Store(providerHost, result)
		return result
	}

	// Download the segment to measure actual speed
	downloadStart := time.Now()
	data, err := conn.GetBody(messageID)
	downloadDuration := time.Since(downloadStart)

	if err != nil {
		result.Error = fmt.Sprintf("download failed: %v", err)
		c.speedTestResults.Store(providerHost, result)
		return result
	}

	result.BytesRead = int64(len(data))

	// Calculate speed in MB/s
	if downloadDuration.Seconds() > 0 {
		result.SpeedMBps = float64(result.BytesRead) / downloadDuration.Seconds() / (1024 * 1024)
	}

	c.speedTestResults.Store(providerHost, result)
	return result
}

// GetSpeedTestResults returns all stored speed test results
func (c *Client) GetSpeedTestResults() map[string]SpeedTestResult {
	results := make(map[string]SpeedTestResult)
	c.speedTestResults.Range(func(host string, result SpeedTestResult) bool {
		results[host] = result
		return true
	})
	return results
}

// GetSpeedTestResult returns the speed test result for a specific provider
func (c *Client) GetSpeedTestResult(providerHost string) (SpeedTestResult, bool) {
	return c.speedTestResults.Load(providerHost)
}
