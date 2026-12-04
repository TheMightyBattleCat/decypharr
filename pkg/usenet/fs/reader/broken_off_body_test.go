package reader

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
)

// The pace the reader keeps with a provider that breaks off a body: at
// most three tries per read, 200 ms before the second, then doubling.
const (
	wantBrokenOffTries = 3
	wantBrokenOffPause = 200 * time.Millisecond
)

// A provider that answers 222 and then hangs up part-way through the body
// is the only one: one read asks it at most wantBrokenOffTries times, with a
// growing pause before each new try, and then gets the broken body's own
// connection error, not a pad. Before, the read asked it 12 times (4 tries
// in each of 3 attempts) about 10 ms apart.
func TestBrokenOffBodyOnTheOnlyProviderIsPacedAndCapped(t *testing.T) {
	p1 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "half_hangup")
	sf, cache := newStallFetcher(t, []stallProvider{{host: "127.0.0.1", srv: p1}}, 3, 10*time.Second)
	sf.config.MaxRetries = 3
	sf.config.RetryDelay = 10 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := sf.fetchWithRetry(ctx, 0)
	if err == nil {
		t.Fatal("read served the broken article")
	}
	var nerr *nntp.Error
	if !errors.As(err, &nerr) || nerr.Type != nntp.ErrorTypeConnection {
		t.Fatalf("read = %v (%T), want the broken body's connection error", err, err)
	}
	if nntp.IsArticleNotFoundError(err) {
		t.Fatalf("read = %v, want no not-found verdict for a broken-off body", err)
	}
	if cache.GetState(0) == StateOnDisk {
		t.Fatal("slot filled (padded) for a body the provider broke off")
	}

	times := p1.bodyTimes(stallTarget)
	if len(times) != wantBrokenOffTries {
		t.Fatalf("provider asked %d times in one read, want %d", len(times), wantBrokenOffTries)
	}
	for i := 1; i < len(times); i++ {
		want := wantBrokenOffPause << (i - 1)
		if gap := times[i].Sub(times[i-1]); gap < want*3/4 {
			t.Fatalf("try %d came %s after try %d, want a pause of about %s", i+1, gap.Round(time.Millisecond), i, want)
		}
	}

	// The next read asks again, on the same terms.
	if err := sf.fetchWithRetry(ctx, 0); !errors.As(err, &nerr) || nerr.Type != nntp.ErrorTypeConnection {
		t.Fatalf("second read = %v, want the broken body's error", err)
	}
	if got := p1.bodyCount(stallTarget); got != 2*wantBrokenOffTries {
		t.Fatalf("provider asked %d times over two reads, want %d", got, 2*wantBrokenOffTries)
	}
}

// With another provider that holds the article, it is asked at once after
// the first broken body: no pause, and the broken one is not asked again.
func TestBrokenOffBodyFailsOverWithoutAPause(t *testing.T) {
	p1 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "half_hangup")
	p2 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "")
	sf, cache := newStallFetcher(t, []stallProvider{
		{host: "127.0.0.1", srv: p1},
		{host: "localhost", srv: p2, backup: true},
	}, 3, 10*time.Second)

	if err := sf.fetchWithRetry(context.Background(), 0); err != nil {
		t.Fatalf("read: %v", err)
	}
	checkStallSlot(t, cache)
	t1, t2 := p1.bodyTimes(stallTarget), p2.bodyTimes(stallTarget)
	if len(t1) != 1 || len(t2) != 1 {
		t.Fatalf("P1 asked %d, P2 asked %d times, want 1 each", len(t1), len(t2))
	}
	if gap := t2[0].Sub(t1[0]); gap > wantBrokenOffPause/2 {
		t.Fatalf("P2 asked %s after P1 broke off, want at once", gap.Round(time.Millisecond))
	}
}

// A body that stops arriving (no hang-up) is a stall, not a broken-off
// body: the read's timeout streak still pads it on the third try.
func TestStalledHalfBodyIsNotCountedAsBrokenOff(t *testing.T) {
	p1 := startStallingNNTP(t, "tcp", "127.0.0.1:0", "half_silent")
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
