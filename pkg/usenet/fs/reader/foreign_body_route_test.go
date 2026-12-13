package reader

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// yencPartWire is one yEnc part of a posted file named name: n bytes of 'a'
// claimed as part part of total, starting at begin (1-based) in a file of
// fileSize bytes.
func yencPartWire(name string, n, part, total, begin, fileSize int) string {
	var enc strings.Builder
	fmt.Fprintf(&enc, "=ybegin part=%d total=%d line=128 size=%d name=%s\r\n", part, total, fileSize, name)
	fmt.Fprintf(&enc, "=ypart begin=%d end=%d\r\n", begin, begin+n-1)
	for i := range n {
		enc.WriteByte('a') // decodes to 'a'-42: no escaping needed
		if (i+1)%128 == 0 {
			enc.WriteString("\r\n")
		}
	}
	if n%128 != 0 {
		enc.WriteString("\r\n")
	}
	fmt.Fprintf(&enc, "=yend size=%d part=%d\r\n", n, part)
	return enc.String()
}

// bodyServer is a fake NNTP server answering BODY from a map by Message-ID
// (430 for any other) and counting the BODY commands per Message-ID.
type bodyServer struct {
	port   int
	mu     sync.Mutex
	bodies map[string]string
	asked  map[string]int
}

func (s *bodyServer) count(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked[id]
}

func serveBodies(t *testing.T, bodies map[string]string) *bodyServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	s := &bodyServer{port: ln.Addr().(*net.TCPAddr).Port, bodies: bodies, asked: map[string]int{}}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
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
						id := strings.Trim(arg, "<>")
						s.mu.Lock()
						s.asked[id]++
						body, ok := s.bodies[id]
						s.mu.Unlock()
						if !ok {
							_, _ = c.Write([]byte("430 no such article\r\n"))
							continue
						}
						_, _ = c.Write([]byte("222 0 " + arg + "\r\n" + body + ".\r\n"))
					case "QUIT":
						_, _ = c.Write([]byte("205 bye\r\n"))
						return
					case "DATE":
						_, _ = c.Write([]byte("111 20261118120000\r\n"))
					default:
						_, _ = c.Write([]byte("500 unknown command\r\n"))
					}
				}
			}(c)
		}
	}()
	return s
}

// lockedBuffer is a log sink safe for the fetcher's goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A provider that served a different upload's article for one of a file's
// segments is named on the refusal's log line and is asked last for the
// file's other segments; it is still asked when the other provider lacks
// the article.
func TestForeignBodyProviderAskedLastForTheFile(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	oldForced := forceMissingMessageIDs
	forceMissingMessageIDs = func() map[string]struct{} { return nil }
	t.Cleanup(func() { forceMissingMessageIDs = oldForced })

	right := func(part int) string { return yencPartWire("right.bin", 1000, part, 3, (part-1)*1000+1, 3000) }
	foreign := yencPartWire("foreign.bin", 300, 1, 3, 1, 9000) // 300 bytes: not the 1000 a slot needs
	// P1 holds another upload's articles under the first two IDs, and the
	// only copy of the third; P2 holds the first two and not the third.
	p1 := serveBodies(t, map[string]string{"seg1@test": foreign, "seg2@test": foreign, "seg3@test": right(3)})
	p2 := serveBodies(t, map[string]string{"seg1@test": right(1), "seg2@test": right(2)})
	probe, err := net.DialTimeout("tcp", net.JoinHostPort("localhost", strconv.Itoa(p2.port)), time.Second)
	if err != nil {
		t.Skipf("localhost does not reach 127.0.0.1: %v", err)
	}
	_ = probe.Close()

	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{
		Providers: []config.UsenetProvider{
			{Host: "127.0.0.1", Port: p1.port, MaxConnections: 2, Priority: 1},
			{Host: "localhost", Port: p2.port, MaxConnections: 2, Priority: 2},
		},
		MaxConnections: 4,
	}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	segments := []SegmentMeta{
		{MessageID: "<seg1@test>", Number: 1, Bytes: 1000, StartOffset: 0, EndOffset: 999},
		{MessageID: "<seg2@test>", Number: 2, Bytes: 1000, StartOffset: 1000, EndOffset: 1999},
		{MessageID: "<seg3@test>", Number: 3, Bytes: 1000, StartOffset: 2000, EndOffset: 2999},
	}
	rcfg := DefaultConfig()
	rcfg.DiskPath = t.TempDir()
	rcfg.DownloadTimeout = 5 * time.Second
	ctx := context.Background()
	stats := &ReaderStats{}
	logs := &lockedBuffer{}
	logger := zerolog.New(logs).Level(zerolog.DebugLevel)
	cache, err := NewSegmentCache(ctx, segments, rcfg, stats, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	defer cache.Close()
	sf := NewSegmentFetcher(ctx, client, cache, rcfg, stats, logger)
	defer sf.Close()

	fetch := func(idx int) {
		t.Helper()
		fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := sf.Fetch(fetchCtx, idx); err != nil {
			t.Fatalf("fetch segment %d: %v", idx+1, err)
		}
		got := make([]byte, 1000)
		if n, ok := cache.ReadInto(idx, got); !ok || n != len(got) {
			t.Fatalf("read back segment %d: %d bytes, ok=%v", idx+1, n, ok)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte{'a' - 42}, 1000)) {
			t.Fatalf("segment %d does not hold the right part", idx+1)
		}
	}

	// Segment 1: P1 serves the foreign article, P2 the right one.
	fetch(0)
	if p1.count("seg1@test") != 1 || p2.count("seg1@test") != 1 {
		t.Fatalf("segment 1 asked of P1 %d and P2 %d times, want 1 and 1", p1.count("seg1@test"), p2.count("seg1@test"))
	}
	var refusal string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "different upload's article") {
			refusal = line
		}
	}
	if !strings.Contains(refusal, `"provider":"127.0.0.1"`) {
		t.Fatalf("refusal log line does not name the provider that served it: %q", refusal)
	}

	// Segment 2: P2 is asked first, so P1's foreign copy is never downloaded.
	fetch(1)
	if got := p1.count("seg2@test"); got != 0 {
		t.Errorf("segment 2 asked of the provider that served segment 1 a foreign article %d times, want 0 (P2 first)", got)
	}
	if got := p2.count("seg2@test"); got != 1 {
		t.Errorf("segment 2 asked of P2 %d times, want 1", got)
	}

	// Segment 3: P2 lacks it, so P1 is still asked and serves it.
	fetch(2)
	if p2.count("seg3@test") != 1 || p1.count("seg3@test") != 1 {
		t.Errorf("segment 3 asked of P2 %d and P1 %d times, want 1 and 1 (P2 first, then P1)", p2.count("seg3@test"), p1.count("seg3@test"))
	}
}

// A provider that served a foreign article and then serves a right one for
// the same file is asked in its normal place again for the next segment.
func TestForeignBodyProviderBackInPlaceAfterARightBody(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	oldForced := forceMissingMessageIDs
	forceMissingMessageIDs = func() map[string]struct{} { return nil }
	t.Cleanup(func() { forceMissingMessageIDs = oldForced })

	right := func(part int) string { return yencPartWire("right.bin", 1000, part, 3, (part-1)*1000+1, 3000) }
	foreign := yencPartWire("foreign.bin", 300, 1, 3, 1, 9000)
	// P1 (asked first by priority) serves a foreign article for the first
	// ID, holds the only copy of the second, and a right copy of the third,
	// which P2 holds too.
	p1 := serveBodies(t, map[string]string{"seg1@test": foreign, "seg2@test": right(2), "seg3@test": right(3)})
	p2 := serveBodies(t, map[string]string{"seg1@test": right(1), "seg3@test": right(3)})
	probe, err := net.DialTimeout("tcp", net.JoinHostPort("localhost", strconv.Itoa(p2.port)), time.Second)
	if err != nil {
		t.Skipf("localhost does not reach 127.0.0.1: %v", err)
	}
	_ = probe.Close()

	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{
		Providers: []config.UsenetProvider{
			{Host: "127.0.0.1", Port: p1.port, MaxConnections: 2, Priority: 1},
			{Host: "localhost", Port: p2.port, MaxConnections: 2, Priority: 2},
		},
		MaxConnections: 4,
	}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	segments := []SegmentMeta{
		{MessageID: "<seg1@test>", Number: 1, Bytes: 1000, StartOffset: 0, EndOffset: 999},
		{MessageID: "<seg2@test>", Number: 2, Bytes: 1000, StartOffset: 1000, EndOffset: 1999},
		{MessageID: "<seg3@test>", Number: 3, Bytes: 1000, StartOffset: 2000, EndOffset: 2999},
	}
	rcfg := DefaultConfig()
	rcfg.DiskPath = t.TempDir()
	rcfg.DownloadTimeout = 5 * time.Second
	ctx := context.Background()
	stats := &ReaderStats{}
	cache, err := NewSegmentCache(ctx, segments, rcfg, stats, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	defer cache.Close()
	sf := NewSegmentFetcher(ctx, client, cache, rcfg, stats, zerolog.Nop())
	defer sf.Close()

	fetch := func(idx int) {
		t.Helper()
		fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := sf.Fetch(fetchCtx, idx); err != nil {
			t.Fatalf("fetch segment %d: %v", idx+1, err)
		}
		got := make([]byte, 1000)
		if n, ok := cache.ReadInto(idx, got); !ok || n != len(got) {
			t.Fatalf("read back segment %d: %d bytes, ok=%v", idx+1, n, ok)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte{'a' - 42}, 1000)) {
			t.Fatalf("segment %d does not hold the right part", idx+1)
		}
	}

	// Segment 1: P1 serves the foreign article, P2 the right one.
	fetch(0)
	if p1.count("seg1@test") != 1 || p2.count("seg1@test") != 1 {
		t.Fatalf("segment 1 asked of P1 %d and P2 %d times, want 1 and 1", p1.count("seg1@test"), p2.count("seg1@test"))
	}

	// Segment 2: P1 is asked last, after P2's 430, and serves the right part.
	fetch(1)
	if p2.count("seg2@test") != 1 || p1.count("seg2@test") != 1 {
		t.Fatalf("segment 2 asked of P2 %d and P1 %d times, want 1 and 1", p2.count("seg2@test"), p1.count("seg2@test"))
	}

	// Segment 3: P1 served a right body, so it is asked first again by
	// priority and P2 is not asked.
	fetch(2)
	if got := p1.count("seg3@test"); got != 1 {
		t.Errorf("segment 3 asked of P1 %d times, want 1", got)
	}
	if got := p2.count("seg3@test"); got != 0 {
		t.Errorf("segment 3 asked of P2 %d times, want 0 (P1 back in its normal place after serving a right body)", got)
	}
}
