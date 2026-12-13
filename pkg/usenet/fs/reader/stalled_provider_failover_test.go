package reader

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
)

const stallArticleBytes = 4096

// stallingNNTP is a fake provider that serves every BODY as one yEnc part of
// stallArticleBytes bytes ('a' encoded, so each decodes to 'a'-42), except
// that the BODY for the target ID is answered the way fault says:
// "stall" (nothing at all), "half_silent" (status line and half the body,
// then nothing) or "half_hangup" (the same half, then a close).
type stallingNNTP struct {
	ln    net.Listener
	fault string
	stop  chan struct{}

	mu      sync.Mutex
	asked   map[string]int
	askedAt map[string][]time.Time
	conns   []net.Conn
}

func startStallingNNTP(t *testing.T, network, addr, fault string) *stallingNNTP {
	t.Helper()
	ln, err := net.Listen(network, addr)
	if err != nil {
		t.Skipf("listen %s: %v", addr, err)
	}
	s := &stallingNNTP{ln: ln, fault: fault, stop: make(chan struct{}), asked: map[string]int{}, askedAt: map[string][]time.Time{}}
	t.Cleanup(func() {
		close(s.stop)
		_ = ln.Close()
		s.mu.Lock()
		for _, c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, c)
			s.mu.Unlock()
			go s.serve(c)
		}
	}()
	return s
}

func (s *stallingNNTP) port() int { return s.ln.Addr().(*net.TCPAddr).Port }

func (s *stallingNNTP) bodyCount(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked[id]
}

func (s *stallingNNTP) bodyTimes(id string) []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.askedAt[id])
}

func stallBodyLines() []string {
	var lines []string
	lines = append(lines,
		fmt.Sprintf("=ybegin part=1 total=1 line=128 size=%d name=stall.bin", stallArticleBytes),
		fmt.Sprintf("=ypart begin=1 end=%d", stallArticleBytes))
	for i := 0; i < stallArticleBytes; i += 128 {
		lines = append(lines, strings.Repeat("a", min(128, stallArticleBytes-i)))
	}
	return append(lines, fmt.Sprintf("=yend size=%d part=1", stallArticleBytes))
}

func (s *stallingNNTP) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	_, _ = c.Write([]byte("200 fake ready\r\n"))
	lines := stallBodyLines()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		cmd, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
		switch strings.ToUpper(cmd) {
		case "BODY":
			s.mu.Lock()
			s.asked[arg]++
			s.askedAt[arg] = append(s.askedAt[arg], time.Now())
			s.mu.Unlock()
			status := "222 0 " + arg + "\r\n"
			if arg == stallTarget && s.fault != "" {
				half := status + strings.Join(lines[:len(lines)/2], "\r\n") + "\r\n"
				switch s.fault {
				case "stall":
				case "half_silent":
					_, _ = c.Write([]byte(half))
				case "half_hangup":
					_, _ = c.Write([]byte(half))
					return
				}
				<-s.stop
				return
			}
			_, _ = c.Write([]byte(status + strings.Join(lines, "\r\n") + "\r\n.\r\n"))
		case "QUIT":
			_, _ = c.Write([]byte("205 bye\r\n"))
			return
		case "DATE":
			_, _ = c.Write([]byte("111 20261129120000\r\n"))
		default:
			_, _ = c.Write([]byte("500 unknown command\r\n"))
		}
	}
}

const stallTarget = "<stall-target@test>"

type stallProvider struct {
	host   string
	srv    *stallingNNTP
	backup bool
}

// newStallFetcher builds a client over providers (in priority order) and a
// one-segment fetcher for stallTarget with the given DownloadTimeout.
func newStallFetcher(t *testing.T, providers []stallProvider, retries int, downloadTimeout time.Duration) (*SegmentFetcher, *SegmentCache) {
	t.Helper()
	// Dial deadlines read the cached clock; left unstarted it stays at the
	// process start, and a dial after the first 10 s fails at once.
	utils.StartGlobalCachedTime()
	config.SetConfigPath(t.TempDir())
	oldForced := forceMissingMessageIDs
	forceMissingMessageIDs = func() map[string]struct{} { return nil }
	t.Cleanup(func() { forceMissingMessageIDs = oldForced })

	cfg := config.Get()
	oldUsenet, oldRetries := cfg.Usenet, cfg.Retries
	var provs []config.UsenetProvider
	for i, p := range providers {
		probe, err := net.DialTimeout("tcp", net.JoinHostPort(strings.Trim(p.host, "[]"), strconv.Itoa(p.srv.port())), time.Second)
		if err != nil {
			t.Skipf("%s does not reach the fake provider: %v", p.host, err)
		}
		_ = probe.Close()
		provs = append(provs, config.UsenetProvider{Host: p.host, Port: p.srv.port(), MaxConnections: 4, Priority: i + 1, Backup: p.backup})
	}
	cfg.Usenet = config.Usenet{Providers: provs, MaxConnections: 4 * len(provs)}
	cfg.Retries = retries
	t.Cleanup(func() { cfg.Usenet, cfg.Retries = oldUsenet, oldRetries })
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	segments := []SegmentMeta{{MessageID: stallTarget, Number: 1, Bytes: stallArticleBytes, StartOffset: 0, EndOffset: stallArticleBytes - 1}}
	rcfg := DefaultConfig()
	rcfg.DiskPath = t.TempDir()
	rcfg.MaxConnections = 1 // no prefetch workers: every fetch is the test's own
	rcfg.DownloadTimeout = downloadTimeout
	stats := &ReaderStats{}
	cache, err := NewSegmentCache(context.Background(), segments, rcfg, stats, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	sf := NewSegmentFetcher(context.Background(), client, cache, rcfg, stats, zerolog.Nop())
	t.Cleanup(sf.Close)
	return sf, cache
}

func checkStallSlot(t *testing.T, cache *SegmentCache) {
	t.Helper()
	got := make([]byte, stallArticleBytes)
	if n, ok := cache.ReadInto(0, got); !ok || n != len(got) {
		t.Fatalf("read back the slot: %d bytes, ok=%v", n, ok)
	}
	if !bytes.Equal(got, bytes.Repeat([]byte{'a' - 42}, stallArticleBytes)) {
		t.Fatal("slot does not hold the article's bytes")
	}
}

// A provider that accepts a BODY and then sends nothing (or half the
// article, then nothing) is dropped for the article inside the first fetch:
// the next provider serves it, as a backup or a primary, well inside
// DownloadTimeout. Before, the fetch's deadline ran out before the NNTP
// stall timeout, every try asked the stalled provider again, and after
// three the segment was padded with zeros the other provider held.
func TestStalledProviderFailsOverInsideTheFetch(t *testing.T) {
	const downloadTimeout = 6 * time.Second
	for _, fault := range []string{"stall", "half_silent", "half_hangup"} {
		for _, backup := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/p2_backup=%v", fault, backup), func(t *testing.T) {
				p1 := startStallingNNTP(t, "tcp", "127.0.0.1:0", fault)
				p2 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "")
				sf, cache := newStallFetcher(t, []stallProvider{
					{host: "127.0.0.1", srv: p1},
					{host: "localhost", srv: p2, backup: backup},
				}, 3, downloadTimeout)

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				start := time.Now()
				err := sf.Fetch(ctx, 0)
				took := time.Since(start)
				if err != nil {
					t.Fatalf("fetch after %s: %v (P1 asked %d, P2 asked %d)", took.Round(time.Millisecond), err, p1.bodyCount(stallTarget), p2.bodyCount(stallTarget))
				}
				checkStallSlot(t, cache)
				if p1.bodyCount(stallTarget) == 0 {
					t.Fatal("P1 was never asked: the case did not run")
				}
				if p2.bodyCount(stallTarget) != 1 {
					t.Fatalf("P2 asked %d times for the article, want 1", p2.bodyCount(stallTarget))
				}
				if took > downloadTimeout*2/3 {
					t.Fatalf("fetch took %s, want well inside DownloadTimeout %s", took.Round(time.Millisecond), downloadTimeout)
				}
			})
		}
	}
}

// The default DownloadTimeout's third is above shortIdleLimit, so the
// stall is caught by the idle janitor rather than a socket deadline; that
// path fails over inside the fetch too.
func TestStalledProviderFailsOverThroughTheIdleJanitor(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out an 11 s idle deadline")
	}
	const downloadTimeout = 33 * time.Second // idle 11 s
	p1 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "stall")
	p2 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "")
	sf, cache := newStallFetcher(t, []stallProvider{
		{host: "127.0.0.1", srv: p1},
		{host: "localhost", srv: p2, backup: true},
	}, 3, downloadTimeout)
	start := time.Now()
	if err := sf.Fetch(context.Background(), 0); err != nil {
		t.Fatalf("fetch after %s: %v", time.Since(start).Round(time.Millisecond), err)
	}
	took := time.Since(start)
	checkStallSlot(t, cache)
	if p2.bodyCount(stallTarget) != 1 {
		t.Fatalf("P2 asked %d times, want 1", p2.bodyCount(stallTarget))
	}
	if took > 22*time.Second {
		t.Fatalf("fetch took %s, want about the 11 s idle plus the janitor's sweep", took.Round(time.Millisecond))
	}
}

// When a fetch runs out of time on two stalled primaries, the next fetch of
// the segment asks the providers that timed out last, so it reaches the
// backup that holds the article at once instead of starting on the stalled
// primaries again.
func TestNextFetchStartsAwayFromProvidersThatTimedOut(t *testing.T) {
	const downloadTimeout = 6 * time.Second // idle 2 s
	p1 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "stall")
	p2 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "stall")
	p3 := startStallingNNTP(t, "tcp6", "[::1]:0", "")
	sf, cache := newStallFetcher(t, []stallProvider{
		{host: "127.0.0.1", srv: p1},
		{host: "localhost", srv: p2},
		{host: "[::1]", srv: p3, backup: true},
	}, 3, downloadTimeout)

	ctx := context.Background()
	if err := sf.Fetch(ctx, 0); err == nil {
		t.Fatalf("first fetch served the article: the primaries did not run out its time (P3 asked %d)", p3.bodyCount(stallTarget))
	} else if nntp.IsArticleNotFoundError(err) {
		t.Fatalf("first fetch = %v, want a timeout", err)
	}
	asked1, asked2 := p1.bodyCount(stallTarget), p2.bodyCount(stallTarget)
	if asked1 == 0 || asked2 == 0 {
		t.Fatalf("first fetch asked P1 %d and P2 %d times, want both", asked1, asked2)
	}

	start := time.Now()
	if err := sf.Fetch(ctx, 0); err != nil {
		t.Fatalf("second fetch: %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("second fetch took %s, want the backup at once", took.Round(time.Millisecond))
	}
	checkStallSlot(t, cache)
	if p1.bodyCount(stallTarget) != asked1 || p2.bodyCount(stallTarget) != asked2 {
		t.Fatalf("second fetch asked the stalled primaries again (P1 %d→%d, P2 %d→%d)",
			asked1, p1.bodyCount(stallTarget), asked2, p2.bodyCount(stallTarget))
	}
}

// With one provider and it stalled, the provider a fetch would ask last is
// still asked (there is no other), and the read's third timed-out try
// turns into the confirmed-missing error as before.
func TestOnlyProviderStalledStillEscalates(t *testing.T) {
	p1 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "stall")
	sf, _ := newStallFetcher(t, []stallProvider{{host: "127.0.0.1", srv: p1}}, 0, 3*time.Second)
	sf.config.MaxRetries = maxDownloadTimeoutStreak
	sf.config.RetryDelay = 10 * time.Millisecond
	err := sf.fetchWithRetry(context.Background(), 0)
	if !nntp.IsArticleNotFoundError(err) {
		t.Fatalf("read = %v, want the confirmed-missing error", err)
	}
	if got := p1.bodyCount(stallTarget); got != maxDownloadTimeoutStreak {
		t.Fatalf("P1 asked %d times, want %d", got, maxDownloadTimeoutStreak)
	}
}

// The pad waits for every configured provider to have had an outcome in
// the segment's timed-out fetches, for at most maxDownloadTimeoutStreak
// more; and a fetch where one provider timed out and the other then
// refused counts as timed out.
func TestTimeoutStreakWaitsForEveryProvider(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{Providers: []config.UsenetProvider{
		{Host: "p1.invalid", Port: 119, MaxConnections: 1, Priority: 1},
		{Host: "p2.invalid", Port: 119, MaxConnections: 1, Priority: 2},
	}, MaxConnections: 2}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	newFetcher := func() *SegmentFetcher {
		return &SegmentFetcher{client: client, timeoutStreak: make(map[int]int), logger: zerolog.Nop(), ctx: context.Background()}
	}
	timeout := &nntp.Error{Type: nntp.ErrorTypeTimeout, Message: "i/o timeout"}
	p1Only := &nntp.FailoverError{Err: timeout, Outcomes: []nntp.ProviderOutcome{{Host: "p1.invalid", Kind: "timeout"}}}
	ctx := ContextForPlayback(context.Background())

	t.Run("waits for the unasked provider", func(t *testing.T) {
		sf := newFetcher()
		for i := 1; i <= maxDownloadTimeoutStreak; i++ {
			if got := sf.escalateTimeoutStreak(ctx, 3, p1Only, time.Minute); nntp.IsArticleNotFoundError(got) {
				t.Fatalf("timeout %d padded with p2 never asked", i)
			}
		}
		both := &nntp.FailoverError{Err: timeout, Outcomes: []nntp.ProviderOutcome{{Host: "p1.invalid", Kind: "timeout"}, {Host: "p2.invalid", Kind: "not_found"}}}
		if got := sf.escalateTimeoutStreak(ctx, 3, both, time.Minute); !nntp.IsArticleNotFoundError(got) {
			t.Fatalf("timeout after both answered = %v, want the confirmed-missing error", got)
		}
	})

	t.Run("a provider never reached holds the pad for a bounded time", func(t *testing.T) {
		sf := newFetcher()
		for i := 1; i < 2*maxDownloadTimeoutStreak; i++ {
			if got := sf.escalateTimeoutStreak(ctx, 3, p1Only, time.Minute); nntp.IsArticleNotFoundError(got) {
				t.Fatalf("timeout %d padded before the bound", i)
			}
		}
		if got := sf.escalateTimeoutStreak(ctx, 3, p1Only, time.Minute); !nntp.IsArticleNotFoundError(got) {
			t.Fatalf("timeout %d = %v, want the confirmed-missing error", 2*maxDownloadTimeoutStreak, got)
		}
	})

	t.Run("timeout then refusal counts", func(t *testing.T) {
		sf := newFetcher()
		refused := &nntp.Error{Type: nntp.ErrorTypePermissionDenied, Code: 502, Message: "access denied"}
		mixed := &nntp.FailoverError{Err: refused, Outcomes: []nntp.ProviderOutcome{{Host: "p1.invalid", Kind: "timeout"}, {Host: "p2.invalid", Kind: "refused"}}}
		var got error
		for range maxDownloadTimeoutStreak {
			got = sf.escalateTimeoutStreak(ctx, 3, mixed, time.Minute)
		}
		if !nntp.IsArticleNotFoundError(got) {
			t.Fatalf("third timeout-then-refusal = %v, want the confirmed-missing error", got)
		}
		if n := sf.noteDownloadTimeout(3); n != 1 {
			t.Fatalf("streak after the verdict = %d, want it started again", n-1)
		}
	})

	t.Run("a refusal alone is not a timeout", func(t *testing.T) {
		sf := newFetcher()
		refused := &nntp.FailoverError{Err: &nntp.Error{Type: nntp.ErrorTypePermissionDenied, Code: 502}, Outcomes: []nntp.ProviderOutcome{{Host: "p1.invalid", Kind: "refused"}}}
		for range 2 * maxDownloadTimeoutStreak {
			if got := sf.escalateTimeoutStreak(ctx, 3, refused, time.Minute); !errors.Is(got, refused) {
				t.Fatalf("refusal = %v, want it passed through", got)
			}
		}
	})
}
