package manager

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// partialNotFound is the parse error of a STAT that got a 430 from every
// provider that answered while down.example gave no answer at all.
func partialNotFound() error {
	return fmt.Errorf("could not check segment release.mkv <seg1>: %w", &nntp.PartialNotFoundError{
		Err:     &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430, Message: "no such article"},
		Unasked: []string{"down.example"},
	})
}

// A partial outage that lasts longer than the three parse attempts (30 s,
// then 60 s): every parse ends in a 430 from the provider that answered
// while the one that may hold the release is unreachable but counted as
// able to serve. The grab stays queued, never Failed (the Arr would
// blocklist it), and spends no parse attempt.
func TestQueuedNZBWaitsThroughALongPartialNotFound(t *testing.T) {
	f := newParseWaitFixture(t)
	f.parseErr = func(int) error { return partialNotFound() }
	runs := 3 * nzbParseMaxAttempts
	for i := 1; i <= runs; i++ {
		f.m.processJob(t.Context(), f.job)
		if st := f.state(t); st == storage.EntryStateError {
			t.Fatalf("run %d: a partial not-found failed the grab (%s); the Arr blocklists a release down.example may hold", i, f.job.Entry.LastError)
		}
		if f.parses != i || f.job.ParseAttempts != 0 || f.job.ProviderWaits != i {
			t.Fatalf("run %d: parses=%d ParseAttempts=%d ProviderWaits=%d, want %d, 0 and %d", i, f.parses, f.job.ParseAttempts, f.job.ProviderWaits, i, i)
		}
		f.expectRetry(t, fmt.Sprintf("run %d", i))
	}

	// The provider answers again and the parse gets past the STAT; its next
	// error is an ordinary one, which has every parse attempt left (its
	// retry timer is the real 30 s, so the test does not wait for it).
	f.parseErr = func(int) error { return errors.New("NNTP CONNECTION (code 0): connection reset") }
	for i := 1; i < nzbParseMaxAttempts; i++ {
		f.m.processJob(t.Context(), f.job)
		if st := f.state(t); st == storage.EntryStateError {
			t.Fatalf("ordinary error %d after the partial waits failed the grab: the waits spent its attempts", i)
		}
		if f.job.ParseAttempts != i {
			t.Fatalf("ordinary error %d: ParseAttempts = %d", i, f.job.ParseAttempts)
		}
	}
}

// The wait is bounded: once the first partial not-found is
// nzbPartialWaitBound old, the next one fails the download with a message
// that names the provider that never answered.
func TestPartialNotFoundWaitEndsAtItsBound(t *testing.T) {
	f := newParseWaitFixture(t)
	f.parseErr = func(int) error { return partialNotFound() }
	f.m.processJob(t.Context(), f.job)
	f.expectRetry(t, "first partial not-found")
	if f.job.PartialSince.IsZero() {
		t.Fatalf("the first partial not-found recorded no start of the wait")
	}

	f.job.PartialSince = time.Now().Add(-nzbPartialWaitBound + time.Minute)
	f.m.processJob(t.Context(), f.job)
	if st := f.state(t); st == storage.EntryStateError {
		t.Fatalf("failed a minute before the bound: %s", f.job.Entry.LastError)
	}
	f.expectRetry(t, "a minute before the bound")

	f.job.PartialSince = time.Now().Add(-nzbPartialWaitBound)
	f.m.processJob(t.Context(), f.job)
	if st := f.state(t); st != storage.EntryStateError {
		t.Fatalf("state after %s of partial answers = %s, want failed", nzbPartialWaitBound, st)
	}
	saved, err := f.m.queue.GetTorrent(f.job.Entry.InfoHash)
	if err != nil {
		t.Fatalf("read entry back: %v", err)
	}
	if !strings.Contains(saved.LastError, "down.example") {
		t.Fatalf("LastError = %q, want it to name the provider that never answered", saved.LastError)
	}
	if f.job.ParseAttempts != 0 {
		t.Fatalf("ParseAttempts = %d, want 0", f.job.ParseAttempts)
	}
}
