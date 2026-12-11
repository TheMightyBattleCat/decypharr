package manager

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

// stubNZBProviders replaces the usenet provider check for one test.
func stubNZBProviders(t *testing.T, ready func() (bool, string)) {
	t.Helper()
	orig := nzbProvidersReady
	nzbProvidersReady = func(*Manager, context.Context) (bool, string) { return ready() }
	t.Cleanup(func() { nzbProvidersReady = orig })
}

func providersReady() (bool, string) { return true, "" }

// parserError is the error the real parser gives for content, as the queued
// parse hands it to retryNZBParse. The content must fail before any NNTP work:
// the parser has no client.
func parserError(t *testing.T, content string) error {
	t.Helper()
	_, _, err := parser.NewParser(nil, 1, zerolog.Nop()).Parse(t.Context(), "release", []byte(content))
	if err == nil {
		t.Fatalf("parsed %q, want an error", content)
	}
	return err
}

// emptyNZBError is the error a queued parse gets for an empty staged NZB,
// which is rejected before the Usenet client is used.
func emptyNZBError(t *testing.T) error {
	t.Helper()
	_, _, err := (&usenet.Usenet{}).ParseWithID(t.Context(), "nzb-1", "release", nil, "")
	if !errors.Is(err, usenet.ErrInvalidNZB) {
		t.Errorf("ParseWithID(empty) = %v, want ErrInvalidNZB", err)
	}
	return err
}

func TestRetryNZBParseOnlyRetriesErrorsThatMayPass(t *testing.T) {
	stubNZBProviders(t, providersReady)
	m := &Manager{logger: zerolog.Nop()}
	m.jobQueue = NewJobQueue(t.Context(), 1, func(context.Context, *Job) {})
	t.Cleanup(m.jobQueue.Close)

	newJob := func() *Job {
		return &Job{ID: "nzb-1", Type: JobTypeNZB, Entry: &storage.Entry{InfoHash: "nzb-1", Name: "release"}}
	}
	transient := errors.New("NNTP CONNECTION (code 0): connection failed")

	cases := []struct {
		name string
		err  error
		ctx  func() context.Context
	}{
		{"dead release", fmt.Errorf("stat: %w", parser.ErrReleaseUnavailable), t.Context},
		{"empty NZB", emptyNZBError(t), t.Context},
		{"invalid NZB", fmt.Errorf("%w: missing <nzb> tag", usenet.ErrInvalidNZB), t.Context},
		{"malformed XML", parserError(t, "<nzb><file subject=\"a\x00b\"></file></nzb>"), t.Context},
		{"no valid message ID", parserError(t, `<nzb><file subject="one.bin" poster="p"><segments>`+
			`<segment bytes="100" number="1">a b@test</segment></segments></file></nzb>`), t.Context},
		{"stopping", transient, func() context.Context {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			return ctx
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := newJob()
			if m.retryNZBParse(tc.ctx(), job, tc.err) {
				t.Fatalf("retryNZBParse(%v) = true, want false", tc.err)
			}
			if job.ParseAttempts != 0 {
				t.Fatalf("ParseAttempts = %d, want 0", job.ParseAttempts)
			}
		})
	}

	job := newJob()
	for attempt := 1; attempt < nzbParseMaxAttempts; attempt++ {
		if !m.retryNZBParse(t.Context(), job, transient) {
			t.Fatalf("parse %d: retryNZBParse = false, want a retry", attempt)
		}
		if job.ParseAttempts != attempt {
			t.Fatalf("parse %d: ParseAttempts = %d", attempt, job.ParseAttempts)
		}
	}
	if m.retryNZBParse(t.Context(), job, transient) {
		t.Fatalf("retryNZBParse after %d parses = true, want the download to fail", nzbParseMaxAttempts)
	}
}

// A 430 failover settled on while a provider was never asked is the
// parser's "could not check": parsed again, not failed as a dead release,
// and not counted as a parse attempt.
func TestRetryNZBParseRetriesAPartialNotFound(t *testing.T) {
	stubNZBProviders(t, providersReady)
	m := &Manager{logger: zerolog.Nop()}
	m.jobQueue = NewJobQueue(t.Context(), 1, func(context.Context, *Job) {})
	t.Cleanup(m.jobQueue.Close)

	partial := &nntp.PartialNotFoundError{
		Err:     &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430, Message: "no such article"},
		Unasked: []string{"down.example"},
	}
	err := fmt.Errorf("could not check segment release.rar <seg1>: %w", partial)
	job := &Job{ID: "nzb-1", Type: JobTypeNZB, Entry: &storage.Entry{InfoHash: "nzb-1", Name: "release"}}
	if !m.retryNZBParse(t.Context(), job, err) {
		t.Fatalf("retryNZBParse(%v) = false, want another parse", err)
	}
	if job.ParseAttempts != 0 || job.ProviderWaits != 1 {
		t.Fatalf("ParseAttempts=%d ProviderWaits=%d, want 0 and 1", job.ParseAttempts, job.ProviderWaits)
	}
}

func TestRejectDamagedNZBFailsTheQueuedEntry(t *testing.T) {
	store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("create storage: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	m := &Manager{queue: newQueue(store, ""), logger: zerolog.Nop()}
	entry := &storage.Entry{
		InfoHash:  "nzb-1",
		Name:      "release",
		Protocol:  config.ProtocolNZB,
		Category:  "sonarr",
		Status:    debridTypes.TorrentStatusQueued,
		State:     storage.EntryStateDownloading,
		Providers: map[string]*storage.ProviderEntry{},
		Files:     map[string]*storage.File{},
	}
	if err := m.queue.Add(entry); err != nil {
		t.Fatalf("queue entry: %v", err)
	}

	cause := fmt.Errorf("stat: %w", parser.ErrReleaseUnavailable)
	m.rejectDamagedNZB(&Job{ID: entry.InfoHash, Type: JobTypeNZB, Entry: entry}, cause)

	saved, err := m.queue.GetTorrent(entry.InfoHash)
	if err != nil {
		t.Fatalf("read entry back: %v", err)
	}
	if saved.State != storage.EntryStateError || saved.Status != debridTypes.TorrentStatusError {
		t.Fatalf("entry state/status = %s/%s, want the failed state the Arr blocklists", saved.State, saved.Status)
	}
	if saved.LastError != cause.Error() {
		t.Fatalf("LastError = %q, want %q", saved.LastError, cause.Error())
	}
}
