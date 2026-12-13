package nntp

import (
	"context"
	"errors"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// A closed client refuses every call at once with errClientClosed: none of
// them dials the provider, and the error is not a missing or corrupt
// article, so a reader does not pad on it and a sweep sees no dead segment.
// Before, only Stat and BatchStat refused; every other call opened a new
// connection (greeting, login), sent one command and closed it again.
func TestClosedClientRefusesWithoutDialing(t *testing.T) {
	s := startFakeNNTP(t, 0)
	p := config.UsenetProvider{Host: "127.0.0.1", Port: s.port(), Priority: 1, MaxConnections: 2}
	c := newStatTestClient(t, []config.UsenetProvider{p}, 100)
	ctx := context.Background()

	stat := func(conn *Connection) error {
		_, _, err := conn.Stat("a@test")
		return err
	}
	if err := c.ExecuteWithFailover(ctx, stat); err != nil {
		t.Fatalf("STAT before Close: %v", err)
	}
	before := s.accepts.Load()
	if before == 0 {
		t.Fatal("no connection accepted before Close")
	}
	_ = c.Close()

	ran := 0
	counting := func(conn *Connection) error {
		ran++
		return stat(conn)
	}
	calls := []struct {
		name string
		call func() error
	}{
		{"ExecuteWithFailover", func() error { return c.ExecuteWithFailover(ctx, counting) }},
		{"ExecuteWithFailoverAvoiding", func() error {
			return c.ExecuteWithFailoverAvoiding(ctx, []string{p.Host}, counting)
		}},
		{"ExecuteWithFailoverExcept", func() error {
			_, err := c.ExecuteWithFailoverExcept(ctx, []string{"other.example"}, counting)
			return err
		}},
		{"ExecuteOnce", func() error { return c.ExecuteOnce(ctx, counting) }},
		{"getConnectionFromProvider", func() error {
			conn, _, err := c.getConnectionFromProvider(ctx, p)
			if conn != nil {
				c.release(conn)
			}
			return err
		}},
		{"getOrCreateFromPool", func() error {
			pp := c.pools[p.Host]
			pp.slots <- struct{}{}
			conn, err := c.getOrCreateFromPool(ctx, pp, p, true)
			if conn != nil {
				c.release(conn)
			} else {
				<-pp.slots
			}
			return err
		}},
		{"Stat", func() error { _, _, err := c.Stat(ctx, "a@test"); return err }},
		{"BatchStat", func() error { _, err := c.BatchStat(ctx, []string{"a@test"}); return err }},
	}
	for _, tc := range calls {
		for range 5 {
			err := tc.call()
			if !errors.Is(err, errClientClosed) {
				t.Fatalf("%s after Close: err = %v, want errClientClosed", tc.name, err)
			}
			if IsArticleNotFoundError(err) || IsCorruptArticleError(err) || IsRetryableError(err) {
				t.Fatalf("%s after Close: %v reads as an answer about the article", tc.name, err)
			}
		}
	}
	if ran != 0 {
		t.Errorf("fn ran %d times after Close, want 0", ran)
	}
	if got := s.accepts.Load(); got != before {
		t.Errorf("server accepted %d connections after Close, want 0", got-before)
	}
}
