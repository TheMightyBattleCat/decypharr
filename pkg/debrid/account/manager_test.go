package account

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func newTestManager(logOutput *bytes.Buffer) (*Manager, *Account) {
	acc := &Account{
		Debrid: "realdebrid",
		Token:  "token",
		links:  xsync.NewMap[string, types.DownloadLink](),
	}
	accounts := xsync.NewMap[string, *Account]()
	accounts.Store(acc.Token, acc)
	m := &Manager{
		debrid:   acc.Debrid,
		accounts: accounts,
		logger:   zerolog.New(logOutput),
		now:      time.Now,
	}
	m.current.Store(acc)
	return m, acc
}

func TestSyncReenablesHealthyDisabledAccount(t *testing.T) {
	var logs bytes.Buffer
	m, acc := newTestManager(&logs)
	m.Disable(acc)

	m.Sync(func(*Account) error { return nil })

	if acc.Disabled.Load() {
		t.Fatal("expected a successful sync to re-enable the account")
	}
	if got := m.Current(); got != acc {
		t.Fatalf("expected the recovered account to be current, got %#v", got)
	}
}

func TestSyncKeepsAccountDisabledOnFailure(t *testing.T) {
	var logs bytes.Buffer
	m, acc := newTestManager(&logs)
	m.Disable(acc)

	m.Sync(func(*Account) error { return errors.New("temporary failure") })

	if !acc.Disabled.Load() {
		t.Fatal("expected a failed sync to leave the account disabled")
	}
}

func TestNoActiveAccountWarningIsThrottled(t *testing.T) {
	var logs bytes.Buffer
	m, acc := newTestManager(&logs)
	m.Disable(acc)

	for range 10 {
		_ = m.Current()
	}

	if got := strings.Count(logs.String(), "No active accounts"); got != 1 {
		t.Fatalf("expected one no-active-account warning, got %d: %s", got, logs.String())
	}
}

func TestDownloadLinkPropagatesFailuresAndCancellation(t *testing.T) {
	for _, scenario := range []string{"all fail", "cancel before", "cancel during"} {
		t.Run(scenario, func(t *testing.T) {
			var logs bytes.Buffer
			m, first := newTestManager(&logs)
			second := &Account{Token: "second", Debrid: first.Debrid, links: xsync.NewMap[string, types.DownloadLink]()}
			m.accounts.Store(second.Token, second)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if scenario == "cancel before" {
				cancel()
			}
			firstErr, secondErr := errors.New("first failed"), errors.New("second failed")
			calls := 0
			_, err := m.GetDownloadLink(ctx, "id", &types.File{Link: "file"}, func(got context.Context, acc *Account, _ string, _ *types.File) (types.DownloadLink, error) {
				calls++
				if got != ctx {
					t.Error("caller context was replaced")
				}
				if scenario == "cancel during" {
					cancel()
					return types.DownloadLink{}, ctx.Err()
				}
				if acc == first {
					return types.DownloadLink{}, firstErr
				}
				return types.DownloadLink{}, secondErr
			})
			if scenario == "all fail" {
				if calls != 2 || !errors.Is(err, firstErr) || !errors.Is(err, secondErr) {
					t.Fatalf("calls=%d error=%v, want both failures", calls, err)
				}
			} else {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("error=%v, want context.Canceled", err)
				}
				wantCalls := 1
				if scenario == "cancel before" {
					wantCalls = 0
				}
				if calls != wantCalls {
					t.Fatalf("fetch calls=%d, want %d", calls, wantCalls)
				}
			}
		})
	}
}

func TestTrafficLimitedAccountIsSetAsideUntilReset(t *testing.T) {
	var logs bytes.Buffer
	m, first := newTestManager(&logs)
	second := &Account{Token: "second", Index: 1, Debrid: first.Debrid, links: xsync.NewMap[string, types.DownloadLink]()}
	m.accounts.Store(second.Token, second)
	clock := time.Date(2026, 3, 4, 15, 0, 0, 0, time.UTC)
	m.now = func() time.Time { return clock }

	calls := map[string]int{}
	exhausted := true
	ask := func(file string) {
		t.Helper()
		_, err := m.GetDownloadLink(t.Context(), "id", &types.File{Link: file}, func(_ context.Context, acc *Account, _ string, f *types.File) (types.DownloadLink, error) {
			calls[acc.Token]++
			if acc == first && exhausted {
				return types.DownloadLink{}, customerror.TrafficExceededError
			}
			return types.DownloadLink{Token: acc.Token, Link: f.Link, DownloadLink: "http://dl/" + f.Link, ExpiresAt: time.Now().Add(time.Hour)}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	want := func(when string, a, b int) {
		t.Helper()
		if calls[first.Token] != a || calls[second.Token] != b {
			t.Fatalf("%s: calls first=%d second=%d, want %d and %d", when, calls[first.Token], calls[second.Token], a, b)
		}
	}

	ask("one")
	ask("two")
	ask("three")
	want("while limited", 1, 3)

	m.Sync(func(*Account) error { return nil })
	ask("four")
	want("after a sync", 1, 4)

	clock = time.Date(2026, 3, 4, 23, 59, 59, 0, time.UTC)
	ask("five")
	want("before the reset", 1, 5)

	clock = time.Date(2026, 3, 5, 0, 0, 0, 0, time.UTC)
	exhausted = false
	ask("six")
	want("after the reset", 2, 5)
}

func TestRateLimitedAccountIsNotSetAside(t *testing.T) {
	var logs bytes.Buffer
	m, acc := newTestManager(&logs)
	_, err := m.GetDownloadLink(t.Context(), "id", &types.File{Link: "file"}, func(context.Context, *Account, string, *types.File) (types.DownloadLink, error) {
		return types.DownloadLink{}, fmt.Errorf("%w: %w", ErrRateLimited, customerror.TrafficExceededError)
	})
	if !errors.Is(err, customerror.TrafficExceededError) {
		t.Fatalf("error = %v, want traffic exceeded", err)
	}
	if acc.Disabled.Load() {
		t.Fatal("a rate limit set the account aside")
	}
}

func TestSoleTrafficLimitedAccountIsStillAsked(t *testing.T) {
	var logs bytes.Buffer
	m, _ := newTestManager(&logs)
	calls := 0
	for range 2 {
		_, err := m.GetDownloadLink(t.Context(), "id", &types.File{Link: "file"}, func(context.Context, *Account, string, *types.File) (types.DownloadLink, error) {
			calls++
			return types.DownloadLink{}, customerror.TrafficExceededError
		})
		if !errors.Is(err, customerror.TrafficExceededError) {
			t.Fatalf("error = %v, want traffic exceeded", err)
		}
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2: with no other key the limited one is asked", calls)
	}
}

// A key set aside from outside the manager (the link check) stays out
// through an account sync until 00:00 UTC, then takes its place back.
func TestSetAsideKeyRestsThroughSyncUntilReset(t *testing.T) {
	var logs bytes.Buffer
	m, first := newTestManager(&logs)
	second := &Account{Token: "second", Index: 1, Debrid: first.Debrid, links: xsync.NewMap[string, types.DownloadLink]()}
	m.accounts.Store(second.Token, second)
	clock := time.Date(2026, 3, 4, 15, 0, 0, 0, time.UTC)
	m.now = func() time.Time { return clock }

	m.SetAside(first)
	m.Sync(func(*Account) error { return nil })
	if !first.Disabled.Load() || m.Current() != second {
		t.Fatalf("after a sync: first disabled=%v, current=%s; want first resting and second current", first.Disabled.Load(), m.Current().Token)
	}

	clock = time.Date(2026, 3, 4, 23, 59, 59, 0, time.UTC)
	m.Sync(func(*Account) error { return nil })
	if !first.Disabled.Load() {
		t.Fatal("first back before the reset")
	}

	clock = time.Date(2026, 3, 5, 0, 0, 0, 0, time.UTC)
	if got := m.Current(); got != first {
		t.Fatalf("after the reset current = %s, want first", got.Token)
	}
	if first.Disabled.Load() {
		t.Fatal("first still disabled after the reset")
	}
}
