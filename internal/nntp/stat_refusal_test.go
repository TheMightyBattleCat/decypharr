package nntp

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
)

// syncBuffer is a log sink safe for the client's goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// A refusal read in a STAT slot (a lost login, a quota run out) is the
// provider turning the session away, not replies slipping out of step:
// the window fails as a refusal naming the code, the provider's idle
// sessions are flushed and it cools down, and the log says it refused.
func TestStatBatchRefusalIsNotADesync(t *testing.T) {
	for _, tc := range []struct {
		line string
		code int
		typ  ErrorType
	}{
		{"480 authentication required", 480, ErrorTypeProtocol},
		{"502 download quota exceeded", 502, ErrorTypePermissionDenied},
		{"481 authentication rejected", 481, ErrorTypeAuthentication},
		{"400 service discontinued", 400, ErrorTypeServerBusy},
	} {
		t.Run(tc.line[:3], func(t *testing.T) {
			srv := startFakeNNTP(t, 0, "gone@test")
			srv.refuse = map[string]string{"b@test": tc.line}
			c, p := pipelineTestClient(t, srv)
			var logs syncBuffer
			c.logger = zerolog.New(&logs)

			// An idle session from an earlier window: a refusing
			// provider's other sessions are flushed.
			if _, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test"}); err != nil {
				t.Fatalf("warm-up: %v", err)
			}
			if idle, _ := idleConns(c, p.Host); idle != 1 {
				t.Fatalf("warm-up left %d idle sessions, want 1", idle)
			}

			res, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test", "gone@test", "b@test", "c@test"})
			if errors.Is(err, errStatDesync) {
				t.Fatalf("err = %v, a refusal read as a desync", err)
			}
			var refused *statRefusal
			if !errors.As(err, &refused) {
				t.Fatalf("err = %v, want a STAT refusal", err)
			}
			if refused.Reply == nil || refused.Reply.Code != tc.code || refused.Reply.Type != tc.typ || refused.At != 3 || refused.Of != 4 {
				t.Fatalf("refusal = %+v (reply %+v), want code %d type %v at 3/4", refused, refused.Reply, tc.code, tc.typ)
			}
			for _, r := range res {
				if r.Available || IsArticleNotFoundError(r.Error) {
					t.Fatalf("result %+v, want no verdict from a refused window", r)
				}
			}

			pp := c.pools[p.Host]
			if idle, slots := idleConns(c, p.Host); idle != 0 || slots != 0 {
				t.Fatalf("pool: idle %d, checked out %d, want every session closed", idle, slots)
			}
			if !pp.inDialCooldown() {
				t.Fatal("provider not cooling down after the refusal (noteRefusal did not run)")
			}
			if got := pp.stat.desyncs.Load(); got != 0 {
				t.Fatalf("desyncs = %d, want 0", got)
			}
			if got := pp.stat.errRefused.Load(); got != 1 {
				t.Fatalf("refusals counted = %d, want 1", got)
			}

			out := logs.String()
			if strings.Contains(out, "did not line up") {
				t.Fatalf("log calls the refusal a desync:\n%s", out)
			}
			if !strings.Contains(out, "provider refused: "+tc.line) {
				t.Fatalf("log does not name the refusal %q:\n%s", tc.line, out)
			}
		})
	}
}

// A 223 naming another message ID is still out of step, not a refusal,
// and costs no cooldown.
func TestStatBatchForeignEchoStaysADesync(t *testing.T) {
	srv := startFakeNNTP(t, 0)
	srv.refuse = map[string]string{"b@test": "223 0 <other@test>"}
	c, p := pipelineTestClient(t, srv)

	_, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test", "b@test"})
	if !errors.Is(err, errStatDesync) {
		t.Fatalf("err = %v, want a desync", err)
	}
	if errors.As(err, new(*statRefusal)) {
		t.Fatalf("err = %v, a foreign echo read as a refusal", err)
	}
	if c.pools[p.Host].inDialCooldown() {
		t.Fatal("a desync put the provider in a cooldown")
	}
}
