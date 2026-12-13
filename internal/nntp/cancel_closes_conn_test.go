package nntp

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A caller that cancels while the provider sits on a reply gets its answer
// at once, not when the read deadline fires, even when fn does not watch
// ctx (a single Stat, the parser's first-segment check). The cancel is not
// the provider's failure: no dial cooldown, no penalty, and the closed
// connection is not pooled, so the next call dials a fresh one and reads
// its own reply.
func TestCancelClosesStalledConnection(t *testing.T) {
	cases := []struct {
		name string
		call func(ctx context.Context, c *Client) error
	}{
		{"Stat", func(ctx context.Context, c *Client) error {
			_, _, err := c.Stat(ctx, "silent@test")
			return err
		}},
		{"ExecuteOnce", func(ctx context.Context, c *Client) error {
			return c.ExecuteOnce(ctx, func(conn *Connection) error {
				_, _, err := conn.Stat("silent@test")
				return err
			})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			saved := timeouts
			timeouts.StreamBodyTimeout = 3 * time.Second
			t.Cleanup(func() { timeouts = saved })

			s := startFakeNNTP(t, 0)
			s.noReply = map[string]bool{"silent@test": true}
			c := oneConnClient(t, s)
			pp := c.pools["127.0.0.1"]

			const cancelAfter = 200 * time.Millisecond
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			time.AfterFunc(cancelAfter, cancel)
			start := time.Now()
			err := tc.call(ctx, c)
			late := time.Since(start) - cancelAfter

			if late > 100*time.Millisecond {
				t.Errorf("returned %v after the cancel (err %v), want within 100 ms", late.Round(time.Millisecond), err)
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want context.Canceled", err)
			}
			if pp.inDialCooldown() {
				t.Errorf("provider put in its dial cooldown by the caller's own cancel")
			}
			if n := pp.stat.penalties(); n != 0 {
				t.Errorf("provider charged %d penalties for the caller's cancel", n)
			}
			if n := len(pp.slots); n != 0 {
				t.Errorf("%d slot(s) still held after the call returned", n)
			}

			ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel2()
			if _, echoed, err := c.Stat(ctx2, "here@test"); err != nil || echoed != "<here@test>" {
				t.Fatalf("next Stat: echoed %q, err %v; want the present article", echoed, err)
			}
			if n := s.accepts.Load(); n != 2 {
				t.Errorf("%d connections dialled, want 2 (the cancelled one closed, not pooled)", n)
			}
		})
	}
}
