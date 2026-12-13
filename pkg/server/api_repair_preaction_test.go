package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/backup/backuptest"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The repair actions that delete or re-grab take a safety snapshot first, and
// do nothing when its refusal setting says so.
func TestRepairActionsTakeSafetySnapshot(t *testing.T) {
	cases := []struct {
		name, action, target string
		handler              func(*Server) http.HandlerFunc
	}{
		{"fix broken", backup.ActionFixBroken, "/api/repair/fix",
			func(s *Server) http.HandlerFunc { return s.handleFixBroken }},
		{"fix debrid-gone", backup.ActionFixDebridGone, "/api/repair/debrid-gone/fix?delete=1",
			func(s *Server) http.HandlerFunc { return s.handleFixDebridGone }},
		{"clear broken", backup.ActionClearBroken, "/api/repair/clear",
			func(s *Server) http.HandlerFunc { return s.handleClearBroken }},
		{"clear superseded", backup.ActionClearSuperseded, "/api/repair/clear-superseded",
			func(s *Server) http.HandlerFunc { return s.handleClearSuperseded }},
	}
	for _, tc := range cases {
		for _, refused := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s refused=%v", tc.name, refused), func(t *testing.T) {
				config.Reset()
				config.SetConfigPath(t.TempDir())
				t.Cleanup(config.Reset)
				// A provider nobody answers on: nothing here fetches.
				config.Get().Usenet = config.Usenet{
					Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, MaxConnections: 1, Priority: 1}},
					MaxConnections: 1,
				}
				mgr := newTestManager(t)
				fake := backuptest.NewService()
				if refused {
					fake.PreActionFn = func(context.Context, string) (string, error) {
						return "", fmt.Errorf("%w: disk full", backup.ErrPreActionRefused)
					}
				}
				mgr.SetBackup(fake)
				if err := mgr.Storage().SaveEntryHealth(&storage.EntryHealth{
					EntryName:   "Broken.Movie",
					Status:      storage.HealthBroken,
					BrokenFiles: []storage.BrokenFile{{}},
				}); err != nil {
					t.Fatal(err)
				}

				rec := httptest.NewRecorder()
				s := &Server{manager: mgr}
				tc.handler(s)(rec, httptest.NewRequest(http.MethodPost, tc.target, nil))

				if got := fake.PreActions(); !slices.Equal(got, []string{tc.action}) {
					t.Errorf("pre-actions = %v, want [%s]", got, tc.action)
				}
				if !refused {
					if rec.Code == http.StatusConflict {
						t.Errorf("allowed action answered 409: %s", rec.Body.String())
					}
					return
				}
				if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "safety snapshot") {
					t.Errorf("refused = %d %s, want 409 naming the safety snapshot", rec.Code, rec.Body.String())
				}
				runs, err := mgr.Storage().ListRepairRuns()
				if err != nil || len(runs) != 0 {
					t.Errorf("refused action started a run: %d runs, %v", len(runs), err)
				}
				h, err := mgr.Storage().GetEntryHealth("Broken.Movie")
				if err != nil || h == nil || h.Status != storage.HealthBroken {
					t.Errorf("refused action changed the broken record: %+v %v", h, err)
				}
			})
		}
	}
}
