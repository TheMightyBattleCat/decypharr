package nntp

// A provider whose only outcome for an article was a timeout gave no
// answer about it. When failover settles on another provider's corrupt
// copy, that provider must be named as unasked, as it is beside a 430.

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

func TestFailoverCorruptCopyIsPartialWhenAProviderOnlyTimedOut(t *testing.T) {
	skipWithoutCRCDecoder(t)
	data := testPayload()

	// The holder times out first, then the other provider serves a corrupt
	// copy: failover settles on the decode error, which must be partial.
	t.Run("timeout_then_corrupt", func(t *testing.T) {
		holder := startFakeNNTP(t, 0)
		holder.bodies = map[string]string{"seg@test": yencWire(data, 0)}
		bad := startFakeNNTP(t, 0)
		bad.bodies = map[string]string{"seg@test": yencWire(data, 36)}
		pa, pb := twoLocalProviders(t, holder, bad)
		c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)
		c.retries = 0

		err := fetchTimingOutOn(c, pa.Host, "seg@test")
		if !IsCorruptArticleError(err) {
			t.Fatalf("err = %v, want the corrupt-article decode error", err)
		}
		if !IsPartialNotFound(err) {
			t.Fatalf("err = %v reads as a complete answer although %s only timed out", err, pa.Host)
		}
		if got := UnaskedProviders(err); !slices.Equal(got, []string{pa.Host}) {
			t.Errorf("unasked = %v, want [%s]", got, pa.Host)
		}
	})

	// The corrupt copy comes first and the holder times out: whatever
	// failover settles on, it is never a complete corrupt answer.
	for _, retries := range []int{0, 2} {
		t.Run("corrupt_then_timeout_retries_"+string(rune('0'+retries)), func(t *testing.T) {
			bad := startFakeNNTP(t, 0)
			bad.bodies = map[string]string{"seg@test": yencWire(data, 36)}
			holder := startFakeNNTP(t, 0)
			holder.bodies = map[string]string{"seg@test": yencWire(data, 0)}
			pa, pb := twoLocalProviders(t, bad, holder)
			c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)
			c.retries = retries

			err := fetchTimingOutOn(c, pb.Host, "seg@test")
			if err == nil {
				t.Fatal("fetch succeeded, want an error")
			}
			if IsCorruptArticleError(err) && !IsPartialNotFound(err) {
				t.Fatalf("err = %v reads as a complete answer although %s only timed out", err, pb.Host)
			}
			if IsPartialNotFound(err) && !slices.Equal(UnaskedProviders(err), []string{pb.Host}) {
				t.Errorf("unasked = %v, want [%s]", UnaskedProviders(err), pb.Host)
			}
		})
	}

	// Control: a timeout on a provider sharing the corrupt copy's backbone
	// is answered for by that backbone, so the error stays complete.
	t.Run("timeout_on_answered_backbone", func(t *testing.T) {
		a := startFakeNNTP(t, 0)
		bad := startFakeNNTP(t, 0)
		bad.bodies = map[string]string{"seg@test": yencWire(data, 36)}
		pa, pb := twoLocalProviders(t, a, bad)
		pa.Backbone, pb.Backbone = "shared", "shared"
		c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)
		c.retries = 0

		err := fetchTimingOutOn(c, pa.Host, "seg@test")
		if !IsCorruptArticleError(err) || IsPartialNotFound(err) {
			t.Fatalf("err = %v (corrupt=%v partial=%v), want a complete corrupt error", err, IsCorruptArticleError(err), IsPartialNotFound(err))
		}
	})
}

// A provider in its dial cooldown whose connections are all checked out
// is not passed over: failover waits for one to come back and asks it,
// rather than settling on another provider's corrupt copy.
func TestFailoverWaitsForACheckedOutConnectionDuringDialCooldown(t *testing.T) {
	skipWithoutCRCDecoder(t)
	data := testPayload()
	for _, maxConns := range []int{1, 2} {
		t.Run("max_"+string(rune('0'+maxConns)), func(t *testing.T) {
			bad := startFakeNNTP(t, 0)
			bad.bodies = map[string]string{"seg@test": yencWire(data, 36)}
			holder := startFakeNNTP(t, 0)
			holder.bodies = map[string]string{"seg@test": yencWire(data, 0)}
			pa, pb := twoLocalProviders(t, bad, holder)
			pb.MaxConnections = maxConns
			c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)

			busy, _, err := c.getConnectionFromProvider(context.Background(), pb)
			if err != nil {
				t.Fatalf("check out the holder's connection: %v", err)
			}
			pp := c.pools[pb.Host]
			pp.dialFailStreak.Store(3)
			pp.dialCooldownUntil.Store(nanotimeNow() + int64(time.Minute))
			go func() {
				time.Sleep(200 * time.Millisecond)
				c.put(busy, pb)
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var out bytes.Buffer
			err = c.ExecuteWithFailover(ctx, func(conn *Connection) error {
				out.Reset()
				_, _, err := conn.StreamBodyMeta("seg@test", &out)
				return err
			})
			if err != nil {
				t.Fatalf("fetch: %v, want the article from %s once its connection came back", err, pb.Host)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatalf("got %d bytes, want %d", out.Len(), len(data))
			}
			if n := holder.bodyReqs.Load(); n != 1 {
				t.Errorf("holder BODY requests = %d, want 1", n)
			}
		})
	}
}

// A provider in its dial cooldown with no open connection has nothing to
// wait for: concurrent fetches that each hold one of its slots (a dial
// under way, or a checkout refused by the cooldown) must not wait on each
// other, but come back at once with a partial 430 naming it.
func TestFailoverDoesNotWaitOnACooldownProviderWithNoConnections(t *testing.T) {
	gone := startFakeNNTP(t, 0)
	pa := config.UsenetProvider{Host: "127.0.0.1", Port: gone.port(), Priority: 1, MaxConnections: 8}
	pb := config.UsenetProvider{Host: "localhost", Port: closedPort(t), Priority: 2, MaxConnections: 8}
	c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)
	pp := c.pools[pb.Host]
	pp.dialFailStreak.Store(3)
	pp.dialCooldownUntil.Store(nanotimeNow() + int64(time.Minute))

	const fetches = 8
	for round := range 5 {
		errs := make(chan error, fetches)
		start := time.Now()
		for range fetches {
			go func() { errs <- fetchBodyCtx(t, c, "seg@test") }()
		}
		for range fetches {
			err := <-errs
			if !IsArticleNotFoundError(err) || !IsPartialNotFound(err) {
				t.Fatalf("round %d: err = %v, want a partial 430", round, err)
			}
			if got := UnaskedProviders(err); !slices.Equal(got, []string{pb.Host}) {
				t.Errorf("round %d: unasked = %v, want [%s]", round, got, pb.Host)
			}
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("round %d: %d concurrent fetches took %v, want no wait on a provider with no connections", round, fetches, elapsed)
		}
	}
}
