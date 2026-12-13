package nntp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// A provider that refuses the third login with "too many connections" while
// two are open is not dialed again until one of them closes, and the user is
// told once that max_connections is set above the provider's limit.
func TestConnLimitRefusalCapsDialsAtOpenCount(t *testing.T) {
	s := startFakeNNTP(t, 0)
	s.loginLimit = 2
	s.loginRefusal = "502 Too Many Connections"
	p := config.UsenetProvider{Host: "127.0.0.1", Port: s.port(), Priority: 1, MaxConnections: 5,
		Username: "u", Password: "p"}
	c := newStatTestClient(t, []config.UsenetProvider{p}, 100)
	var logs syncBuffer
	c.logger = zerolog.New(&logs)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	held := make([]*Connection, 0, 2)
	for i := 0; i < 2; i++ {
		conn, _, err := c.getConnectionFromProvider(ctx, p)
		if err != nil {
			t.Fatalf("login %d: %v", i+1, err)
		}
		held = append(held, conn)
	}

	if _, _, err := c.getConnectionFromProvider(ctx, p); err == nil {
		t.Fatal("third login: want the provider's refusal, got a connection")
	}
	if got := s.accepts.Load(); got != 3 {
		t.Fatalf("dials after the refusal = %d, want 3", got)
	}

	// Two still open: further checkouts must not dial.
	for i := 0; i < 5; i++ {
		if conn, _, err := c.getConnectionFromProvider(ctx, p); err == nil {
			c.release(conn)
			t.Fatal("checkout over the connection limit got a connection")
		}
	}
	if got := s.accepts.Load(); got != 3 {
		t.Fatalf("dials while two are open = %d, want 3 (no dial over the limit)", got)
	}

	warn := logs.String()
	if n := strings.Count(warn, "connection limit reached"); n != 1 {
		t.Fatalf("connection-limit WARN logged %d times, want once:\n%s", n, warn)
	}
	if !strings.Contains(warn, `"level":"warn"`) || !strings.Contains(warn, "with 2 open") ||
		!strings.Contains(warn, "max_connections is 5") {
		t.Fatalf("WARN must name the open count and max_connections:\n%s", warn)
	}

	// One closes: the next checkout dials again and logs in.
	c.release(held[0])
	for deadline := time.Now().Add(5 * time.Second); s.sessions.Load() != 1; {
		if time.Now().After(deadline) {
			t.Fatalf("fake server still has %d sessions after a close", s.sessions.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	conn, _, err := c.getConnectionFromProvider(ctx, p)
	if err != nil {
		t.Fatalf("checkout after one closed: %v", err)
	}
	if got := s.accepts.Load(); got != 4 {
		t.Fatalf("dials after one closed = %d, want 4", got)
	}
	c.release(conn)
	c.release(held[1])
}
