package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/backup/backuptest"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

const (
	warnNoIDs     = "without the file ids its page showed"
	warnUnchecked = "no file ids to check"
)

// A Repair page row's Fix, Clear or Replace sends the info hashes of the
// files the row listed. When the entry's record now lists other files (a
// same-name re-grab or a recheck since the page loaded), the request answers
// 409 naming it and nothing is done, even for the other names of a batch;
// the right ids act. A request without ids, or for a record whose files
// carry none, acts by name with a WARN.
func TestRepairRowActionsRefuseAChangedEntry(t *testing.T) {
	broken := func(name string, hashes []string) *storage.EntryHealth {
		h := &storage.EntryHealth{EntryName: name, Protocol: config.ProtocolNZB, Status: storage.HealthBroken, FileCount: len(hashes), BrokenCount: len(hashes)}
		for i, hash := range hashes {
			h.BrokenFiles = append(h.BrokenFiles, storage.BrokenFile{
				EntryName: name, FileName: name + string(rune('a'+i)) + ".mkv", InfoHash: hash, Protocol: config.ProtocolNZB,
			})
		}
		return h
	}
	unverified := func(name string, hashes []string) *storage.EntryHealth {
		h := &storage.EntryHealth{EntryName: name, Protocol: config.ProtocolNZB, Status: storage.HealthHealthy, FileCount: len(hashes)}
		for i, hash := range hashes {
			h.UnverifiedFiles = append(h.UnverifiedFiles, storage.UnverifiedFile{
				FileName: name + string(rune('a'+i)) + ".mkv", InfoHash: hash, Reason: "import_tail_truncated",
			})
		}
		return h
	}
	endpoints := []struct {
		name, action, target string
		handler              func(*Server) http.HandlerFunc
		record               func(string, []string) *storage.EntryHealth
		fileIDs              func(*storage.EntryHealth) []string
	}{
		{"fix", backup.ActionFixBroken, "/api/repair/fix",
			func(s *Server) http.HandlerFunc { return s.handleFixBroken }, broken, brokenFileIDs},
		{"clear", backup.ActionClearBroken, "/api/repair/clear",
			func(s *Server) http.HandlerFunc { return s.handleClearBroken }, broken, brokenFileIDs},
		{"replace", backup.ActionReplaceUnverified, "/api/repair/unverified/replace",
			func(s *Server) http.HandlerFunc { return s.handleReplaceUnverified }, unverified, unverifiedFileIDs},
	}
	// Movie.A has three files from two downloads; the page sends the set in
	// any order.
	stored := map[string][]string{"Movie.A": {"hash-a", "hash-b", "hash-a"}, "Movie.B": {"hash-c"}}
	right := []string{"hash-b", "hash-a"}
	legs := []struct {
		name     string
		names    []string
		ids      map[string][]string // nil: no ids in the body
		noHashes bool                // the records' files carry no info hash
		refused  []string            // the names the 409 lists; nil: acts
		warn     string              // the WARN the request logs; "": none
	}{
		{name: "right ids act", names: []string{"Movie.A"}, ids: map[string][]string{"Movie.A": right}},
		{name: "a re-grabbed entry is refused", names: []string{"Movie.A"},
			ids: map[string][]string{"Movie.A": {"hash-a", "hash-old"}}, refused: []string{"Movie.A"}},
		{name: "an entry that gained files is refused", names: []string{"Movie.A"},
			ids: map[string][]string{"Movie.A": {"hash-a"}}, refused: []string{"Movie.A"}},
		{name: "a row shown with no ids is refused once its record has some", names: []string{"Movie.A"},
			ids: map[string][]string{"Movie.A": {}}, refused: []string{"Movie.A"}},
		{name: "one stale name refuses the batch", names: []string{"Movie.A", "Movie.B"},
			ids: map[string][]string{"Movie.A": right, "Movie.B": {"hash-old"}}, refused: []string{"Movie.B"}},
		{name: "no ids act with a WARN", names: []string{"Movie.A", "Movie.B"}, warn: warnNoIDs},
		{name: "a record without ids acts with a WARN", names: []string{"Movie.A"},
			ids: map[string][]string{"Movie.A": right}, noHashes: true, warn: warnUnchecked},
		{name: "a name with no record is left to the action", names: []string{"Movie.A", "Gone.Movie"},
			ids: map[string][]string{"Movie.A": right, "Gone.Movie": {"hash-x"}}},
	}
	for _, ep := range endpoints {
		for _, leg := range legs {
			t.Run(ep.name+"/"+leg.name, func(t *testing.T) {
				config.Reset()
				config.SetConfigPath(t.TempDir())
				t.Cleanup(config.Reset)
				config.Get().Usenet = config.Usenet{
					Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1, Priority: 1}},
					MaxConnections: 1,
				}
				mgr := newTestManager(t)
				if mgr.Repair() == nil {
					t.Fatal("setup: no repair service")
				}
				fake := backuptest.NewService()
				mgr.SetBackup(fake)
				before := map[string][]string{}
				for name, hashes := range stored {
					if leg.noHashes {
						hashes = make([]string, len(hashes))
					}
					if err := mgr.Storage().SaveEntryHealth(ep.record(name, hashes)); err != nil {
						t.Fatal(err)
					}
					before[name] = hashes
				}

				body := map[string]any{"names": leg.names}
				if leg.ids != nil {
					body["ids"] = leg.ids
				}
				raw, _ := json.Marshal(body)
				var logs bytes.Buffer
				s := &Server{manager: mgr, logger: zerolog.New(zerolog.SyncWriter(&logs))}
				rec := httptest.NewRecorder()
				ep.handler(s)(rec, httptest.NewRequest(http.MethodPost, ep.target, bytes.NewReader(raw)))
				waitRepairIdle(t, mgr)

				if leg.refused == nil {
					if rec.Code == http.StatusConflict {
						t.Fatalf("answered 409, want the action to run: %s", rec.Body.String())
					}
					if got := fake.PreActions(); !slices.Equal(got, []string{ep.action}) {
						t.Errorf("pre-actions = %v, want [%s]: the request never reached the action", got, ep.action)
					}
					for _, w := range []string{warnNoIDs, warnUnchecked} {
						if has := strings.Contains(logs.String(), w); has != (w == leg.warn) {
							t.Errorf("WARN %q logged = %v, want %v; logs: %s", w, has, w == leg.warn, logs.String())
						}
					}
					return
				}

				msg := rec.Body.String()
				if rec.Code != http.StatusConflict {
					t.Fatalf("answered %d %q, want 409", rec.Code, msg)
				}
				for _, name := range leg.names {
					if listed := strings.Contains(msg, name); listed != slices.Contains(leg.refused, name) {
						t.Errorf("409 lists %s = %v, want %v: %q", name, listed, !listed, msg)
					}
				}
				if got := fake.PreActions(); len(got) != 0 {
					t.Errorf("refused request took a safety snapshot: %v", got)
				}
				if runs, err := mgr.Storage().ListRepairRuns(); err != nil || len(runs) != 0 {
					t.Errorf("refused request started a run: %d runs, %v", len(runs), err)
				}
				for name, hashes := range before {
					h, err := mgr.Storage().GetEntryHealth(name)
					if err != nil || h == nil {
						t.Fatalf("record %s gone after a refused request: %v", name, err)
					}
					want := ep.record(name, hashes)
					if h.Status != want.Status || !slices.Equal(ep.fileIDs(h), ep.fileIDs(want)) {
						t.Errorf("refused request changed %s: status %s files %v, want %s %v",
							name, h.Status, ep.fileIDs(h), want.Status, ep.fileIDs(want))
					}
				}
			})
		}
	}
}

func waitRepairIdle(t *testing.T, mgr *manager.Manager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for mgr.Repair().Status().ActiveRun != nil {
		if ctx.Err() != nil {
			t.Fatal("repair run still active")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
