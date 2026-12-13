package nntp

import (
	"context"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// slotOrderClient is a client with one provider allowed one connection, and
// a hold on that connection through a real checkout: the returned func lets
// it go, which releases the slot as every caller does.
func slotOrderClient(t *testing.T) (*Client, func()) {
	t.Helper()
	srv := startFakeNNTP(t, 0)
	p := config.UsenetProvider{Host: "127.0.0.1", Port: srv.port(), Priority: 1, MaxConnections: 1}
	c := newStatTestClient(t, []config.UsenetProvider{p}, 100)

	held, release := make(chan struct{}), make(chan struct{})
	go func() {
		_ = c.ExecuteWithFailover(context.Background(), func(*Connection) error {
			close(held)
			<-release
			return nil
		})
	}()
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the holding checkout never got the connection")
	}
	return c, func() { close(release) }
}

// queueCheckout starts a checkout at priority p that reports name once it
// holds the connection, then waits long enough for it to queue.
func queueCheckout(c *Client, p Priority, name string, order chan<- string) {
	go func() {
		ctx, cancel := context.WithTimeout(WithPriority(context.Background(), p), 10*time.Second)
		defer cancel()
		err := c.ExecuteWithFailover(ctx, func(*Connection) error {
			order <- name
			return nil
		})
		if err != nil {
			order <- name + ": " + err.Error()
		}
	}()
	time.Sleep(200 * time.Millisecond)
}

// A waiter that asks for the slot at a higher priority is served before
// one that queued earlier at normal priority. Pre-fix every waiter was
// served first come first served.
func TestSlotWaitersServedByPriority(t *testing.T) {
	c, release := slotOrderClient(t)
	order := make(chan string, 2)
	queueCheckout(c, PriorityNormal, "normal", order)
	queueCheckout(c, PriorityUrgent, "urgent", order)
	release()

	first, second := <-order, <-order
	if first != "urgent" || second != "normal" {
		t.Fatalf("slot waiters served %q then %q, want urgent then normal", first, second)
	}
}
