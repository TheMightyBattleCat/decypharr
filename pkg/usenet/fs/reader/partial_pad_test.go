package reader

// A 430 or a corrupt copy that failover settled on while some provider gave
// no answer (busy, down, hung up) is partial: that provider may hold the
// article. A client's own playback read still gets zeros for it, so the
// player keeps going, but in its own buffer only: no dead record, no
// verdict, no repair, nothing in the slot, so the next read asks the
// providers again and gets the real bytes once the provider is back. A
// buffered playback read (the DFS downloaders, whose bytes go into the
// durable cache) and a background read get an error that is neither a 430
// nor permanent, so the mount's breaker does not trip and nothing re-grabs.

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

const (
	ppSegSize  = 1000
	ppSegCount = 12
	ppDead     = 6 // index of the faulted segment
)

func ppMessageID(i int) string { return fmt.Sprintf("<pp-%d@test>", i+1) }

// ppByte is what every byte of the posted file decodes to.
const ppByte = 'a' - 42

// What a provider does with the faulted article.
const (
	ppServe   int32 = iota // the right body
	ppBusy                 // 503
	ppMissing              // 430
	ppCorrupt              // a body three bytes short of its =yend size
)

// ppProvider serves every article of the posted file and does mode with the
// faulted one.
type ppProvider struct {
	ln     net.Listener
	mode   atomic.Int32
	bodies atomic.Int32 // BODY commands for the faulted article
	syntax atomic.Int32 // BODY commands answered 501: the ID held white space
	wg     sync.WaitGroup
}

func startPPProvider(t *testing.T) *ppProvider {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &ppProvider{ln: ln}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go p.serve(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); p.wg.Wait() })
	return p
}

func (p *ppProvider) port() int { return p.ln.Addr().(*net.TCPAddr).Port }

func ppBody(part, n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "=ybegin part=%d total=%d line=128 size=%d name=pp.bin\r\n", part, ppSegCount, ppSegCount*ppSegSize)
	begin := (part-1)*ppSegSize + 1
	fmt.Fprintf(&b, "=ypart begin=%d end=%d\r\n", begin, begin+ppSegSize-1)
	for i := range n {
		b.WriteByte('a')
		if (i+1)%128 == 0 {
			b.WriteString("\r\n")
		}
	}
	if n%128 != 0 {
		b.WriteString("\r\n")
	}
	fmt.Fprintf(&b, "=yend size=%d part=%d\r\n", ppSegSize, part)
	return b.String()
}

func (p *ppProvider) serve(c net.Conn) {
	defer p.wg.Done()
	defer func() { _ = c.Close() }()
	r := bufio.NewReader(c)
	_, _ = c.Write([]byte("200 fake ready\r\n"))
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		cmd, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
		switch strings.ToUpper(cmd) {
		case "BODY":
			if strings.IndexFunc(arg, func(r rune) bool { return r <= 0x20 || r == 0x7f }) >= 0 {
				// What a real server answers to two arguments.
				p.syntax.Add(1)
				_, _ = c.Write([]byte("501 syntax error\r\n"))
				continue
			}
			part := 0
			if s, ok := strings.CutPrefix(arg, "<pp-"); ok {
				part, _ = strconv.Atoi(strings.TrimSuffix(s, "@test>"))
			}
			if part < 1 || part > ppSegCount {
				_, _ = c.Write([]byte("430 no such article\r\n"))
				continue
			}
			mode := ppServe
			if part == ppDead+1 {
				p.bodies.Add(1)
				mode = p.mode.Load()
			}
			switch mode {
			case ppBusy:
				_, _ = c.Write([]byte("503 service temporarily unavailable\r\n"))
			case ppMissing:
				_, _ = c.Write([]byte("430 no such article\r\n"))
			case ppCorrupt:
				_, _ = c.Write([]byte("222 0 " + arg + "\r\n" + ppBody(part, ppSegSize-3) + ".\r\n"))
			default:
				_, _ = c.Write([]byte("222 0 " + arg + "\r\n" + ppBody(part, ppSegSize) + ".\r\n"))
			}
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

type ppEnv struct {
	p1, p2  *ppProvider
	client  *nntp.Client
	store   *overlay.Store
	sr      *StreamingReader
	repairs atomic.Int32
}

// newPPEnv builds the two-provider client with retries per provider (-1:
// the configured default).
func newPPEnv(t *testing.T, retries int) *ppEnv {
	t.Helper()
	return newPPEnvIDs(t, retries, ppMessageID)
}

// newPPEnvIDs is newPPEnv with each segment's stored message ID from id.
func newPPEnvIDs(t *testing.T, retries int, id func(int) string) *ppEnv {
	t.Helper()
	// The handshake deadline reads the cached clock; without its ticker it
	// is the test binary's start time.
	utils.StartGlobalCachedTime()
	config.SetConfigPath(t.TempDir())
	// The forced-missing hook reads its env var once per test binary; keep
	// this test's fetches from fixing it empty for tests that set it.
	oldForced := forceMissingMessageIDs
	forceMissingMessageIDs = func() map[string]struct{} { return nil }
	t.Cleanup(func() { forceMissingMessageIDs = oldForced })

	e := &ppEnv{p1: startPPProvider(t), p2: startPPProvider(t)}
	probe, err := net.DialTimeout("tcp", net.JoinHostPort("localhost", strconv.Itoa(e.p2.port())), time.Second)
	if err != nil {
		t.Skipf("localhost does not reach 127.0.0.1: %v", err)
	}
	_ = probe.Close()

	cfg := config.Get()
	oldUsenet, oldRetries := cfg.Usenet, cfg.Retries
	if retries >= 0 {
		cfg.Retries = retries
	}
	cfg.Usenet = config.Usenet{
		Providers: []config.UsenetProvider{
			{Host: "127.0.0.1", Port: e.p1.port(), MaxConnections: 2, Priority: 1},
			{Host: "localhost", Port: e.p2.port(), MaxConnections: 2, Priority: 2},
		},
		MaxConnections: 4,
	}
	client, err := nntp.NewClient(cfg)
	cfg.Usenet, cfg.Retries = oldUsenet, oldRetries
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	e.client = client

	e.store, err = overlay.NewStore(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.store.Close)
	e.store.SetPolicy(overlay.Policy{MaxRunSegments: 4, MaxTotalSegments: 10, MaxByteRatio: 1})
	e.store.SetRepairEnqueuer(func(string, int) { e.repairs.Add(1) })

	segments := make([]SegmentMeta, ppSegCount)
	for i := range segments {
		segments[i] = SegmentMeta{
			MessageID: id(i), Number: i + 1, Bytes: ppSegSize,
			StartOffset: int64(i * ppSegSize), EndOffset: int64((i+1)*ppSegSize - 1),
		}
	}
	e.sr, err = NewStreamingReader(context.Background(), client, segments,
		WithDiskPath(t.TempDir()),
		WithPrefetchAhead(0),
		WithDownloadTimeout(5*time.Second),
		WithOverlay(e.store.Handle("nzb-pp"), "movie.mkv"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.sr.Close() })
	return e
}

func (e *ppEnv) read(t *testing.T, ctx context.Context, off, n int64) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	buf := make([]byte, n)
	got, err := e.sr.ReadAtContext(ctx, buf, off)
	if errors.Is(err, io.EOF) && int64(got) == n {
		err = nil
	}
	return buf[:got], err
}

// zeroRuns describes where b (read at off) holds zeros instead of the file.
func zeroRuns(t *testing.T, b []byte, off int64) string {
	t.Helper()
	var runs []string
	start := int64(-1)
	for i, c := range b {
		p := off + int64(i)
		switch {
		case c == 0 && start < 0:
			start = p
		case c != 0 && start >= 0:
			runs = append(runs, fmt.Sprintf("%d-%d", start, p))
			start = -1
		}
		if c != 0 && c != ppByte {
			t.Fatalf("byte %d is %#x: neither the file's nor zero", p, c)
		}
	}
	if start >= 0 {
		runs = append(runs, fmt.Sprintf("%d-%d", start, off+int64(len(b))))
	}
	return strings.Join(runs, ",")
}

func (e *ppEnv) pending(t *testing.T) int {
	t.Helper()
	m, err := e.store.PendingRepair("nzb-pp")
	if err != nil {
		t.Fatal(err)
	}
	return len(m["movie.mkv"])
}

var ppDeadRange = fmt.Sprintf("%d-%d", ppDead*ppSegSize, (ppDead+1)*ppSegSize)

func TestPartialAnswerPadsThisPlaybackReadOnly(t *testing.T) {
	for _, c := range []struct {
		name     string
		p1, p2   int32
		corrupt  bool
		retries  int
		recovery func(e *ppEnv)
	}{
		{name: "p1_busy_p2_430", p1: ppBusy, p2: ppMissing, retries: -1,
			recovery: func(e *ppEnv) { e.p1.mode.Store(ppServe) }},
		// With no retry failover settles on P2's corrupt copy, marked
		// partial because P1 answered busy (with retries it ends on P1's
		// busy reply, which is no 430).
		{name: "p1_busy_p2_corrupt", p1: ppBusy, p2: ppCorrupt, corrupt: true, retries: 0,
			recovery: func(e *ppEnv) { e.p1.mode.Store(ppServe) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newPPEnv(t, c.retries)
			e.p1.mode.Store(c.p1)
			e.p2.mode.Store(c.p2)
			play := ContextForPlayback(context.Background())
			size := int64(ppSegCount * ppSegSize)

			// The shape under test: failover's answer is partial.
			ferr := e.client.ExecuteWithFailover(t.Context(), func(conn *nntp.Connection) error {
				_, _, err := conn.StreamBodyMeta(ppMessageID(ppDead), io.Discard)
				return err
			})
			if !nntp.IsPartialNotFound(ferr) || c.corrupt != nntp.IsCorruptArticleError(ferr) {
				t.Fatalf("setup: failover answered %v (partial %v, corrupt %v), want a partial %s",
					ferr, nntp.IsPartialNotFound(ferr), nntp.IsCorruptArticleError(ferr), c.name)
			}

			// The viewer's read gets the file with zeros for that article.
			b, err := e.read(t, play, 0, size)
			if err != nil {
				t.Fatalf("playback read: %v, want the file padded", err)
			}
			if got := zeroRuns(t, b, 0); got != ppDeadRange {
				t.Fatalf("playback read: zeros at %q, want exactly %s", got, ppDeadRange)
			}
			// ...a second read too, and each asks the providers again.
			asked := e.p1.bodies.Load()
			if b, err = e.read(t, play, ppDead*ppSegSize-100, ppSegSize+200); err != nil || zeroRuns(t, b, ppDead*ppSegSize-100) != ppDeadRange {
				t.Fatalf("second playback read: err %v, zeros %q", err, zeroRuns(t, b, ppDead*ppSegSize-100))
			}
			if e.p1.bodies.Load() == asked {
				t.Error("the second playback read did not ask the providers again")
			}

			// Nothing is recorded, decided, queued or stored.
			if n := e.pending(t); n != 0 {
				t.Errorf("overlay records %d dead segment(s) for a partial answer, want none", n)
			}
			if v := e.store.Verdict("nzb-pp", "movie.mkv"); v != overlay.VerdictClean {
				t.Errorf("verdict %q, want clean", v)
			}
			if n := e.repairs.Load(); n != 0 {
				t.Errorf("%d repair(s) queued for a partial answer, want none", n)
			}
			if st := e.sr.cache.GetState(ppDead); st == StateOnDisk {
				t.Error("the slot holds the zero-fill: other reads (the DFS persist) would get it")
			}
			if e.sr.fetcher.isPadded(ppDead) {
				t.Error("the slot is marked padded")
			}

			// The DFS downloaders' read gets an error that neither trips the
			// mount's breaker nor reads as a dead article; so does a
			// background read.
			for name, ctx := range map[string]context.Context{
				"buffered playback": ContextForBufferedPlayback(play),
				"background":        context.Background(),
			} {
				_, err := e.read(t, ctx, ppDead*ppSegSize, ppSegSize)
				switch {
				case err == nil:
					t.Errorf("%s read: no error, want one (zeros must not reach it)", name)
				case nntp.IsArticleNotFoundError(err), nntp.IsCorruptArticleError(err), customerror.IsPermanentError(err):
					t.Errorf("%s read: %v reads as a dead article or permanent (430 %v, corrupt %v, permanent %v)", name, err,
						nntp.IsArticleNotFoundError(err), nntp.IsCorruptArticleError(err), customerror.IsPermanentError(err))
				}
			}
			if n := e.pending(t); n != 0 || e.repairs.Load() != 0 {
				t.Errorf("after buffered and background reads: %d record(s), %d repair(s), want none", n, e.repairs.Load())
			}

			// A viewer on an entry under a sweep probe: not padded and the
			// sweep's dead latch stays off (the provider may hold it).
			e.store.MarkSweepEntry("nzb-pp")
			if _, err := e.read(t, play, ppDead*ppSegSize, ppSegSize); err == nil {
				t.Error("a playback read of an entry under a sweep probe was padded")
			}
			if e.store.IsEntrySweepDead("nzb-pp") {
				t.Error("a partial answer latched the sweep's dead flag")
			}
			e.store.ClearSweepEntry("nzb-pp")

			// The provider is back: the real bytes, through every kind of read.
			c.recovery(e)
			for name, ctx := range map[string]context.Context{
				"playback":          play,
				"buffered playback": ContextForBufferedPlayback(play),
				"background":        context.Background(),
			} {
				b, err := e.read(t, ctx, ppDead*ppSegSize-100, ppSegSize+200)
				if err != nil {
					t.Errorf("%s read once the provider is back: %v", name, err)
				} else if z := zeroRuns(t, b, ppDead*ppSegSize-100); z != "" {
					t.Errorf("%s read once the provider is back: zeros at %s, want the real bytes", name, z)
				}
			}
			if e.pending(t) != 0 || e.repairs.Load() != 0 {
				t.Errorf("at the end: %d record(s), %d repair(s), want none", e.pending(t), e.repairs.Load())
			}
		})
	}
}

// Control: an article every provider answered 430 for is padded, recorded
// and queued for repair as before, and the pad stays in the slot.
func TestCompleteAnswerStillPadsAndRecords(t *testing.T) {
	e := newPPEnv(t, -1)
	e.p1.mode.Store(ppMissing)
	e.p2.mode.Store(ppMissing)
	b, err := e.read(t, ContextForPlayback(context.Background()), 0, ppSegCount*ppSegSize)
	if err != nil {
		t.Fatalf("playback read: %v, want padded", err)
	}
	if got := zeroRuns(t, b, 0); got != ppDeadRange {
		t.Fatalf("zeros at %q, want %s", got, ppDeadRange)
	}
	if n := e.pending(t); n != 1 {
		t.Errorf("overlay records %d dead segment(s), want 1", n)
	}
	if e.repairs.Load() == 0 {
		t.Error("no repair queued for an article gone everywhere")
	}
	if st := e.sr.cache.GetState(ppDead); st != StateOnDisk || !e.sr.fetcher.isPadded(ppDead) {
		t.Errorf("slot state %v padded %v, want the pad on disk", st, e.sr.fetcher.isPadded(ppDead))
	}
	if !bytes.Equal(b[:ppSegSize], bytes.Repeat([]byte{ppByte}, ppSegSize)) {
		t.Error("the first segment is not the file's bytes")
	}
}
