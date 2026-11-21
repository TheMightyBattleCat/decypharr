package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A stop that lands while the Arr deletes the broken files must not skip the
// blocklist and search: the Arr has already dropped the files, so the next
// sweep would never see them again. A stop before the delete still makes no
// Arr call at all.
func TestRepairArrFilesFinishesBlocklistAndSearchAfterAStopDuringDelete(t *testing.T) {
	files := []arr.ContentFile{
		{Id: 1, FileId: 101, Name: "dead.mkv", IsBroken: true},     // has a grab record
		{Id: 2, FileId: 102, Name: "imported.mkv", IsBroken: true}, // no grab record
	}
	t.Run("stop during the delete", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fake := &fakeRadarr{historyID: map[string]int{"1": 8}}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				// The Arr deletes the files; the stop lands before its reply.
				cancel()
			}
			fake.ServeHTTP(w, r)
		}))
		defer srv.Close()
		a := arr.New("radarr", srv.URL, "token", false, nil, "", "")
		repair := newTestRepairForClaims(t)
		var mu sync.Mutex
		_, _ = repair.repairArrFiles(ctx, &storage.RepairRun{}, &mu, a, slices.Clone(files), nil)
		if ctx.Err() == nil {
			t.Fatal("the delete handler did not cancel the run")
		}
		var failed []string
		fake.mu.Lock()
		for _, call := range fake.calls {
			if strings.HasPrefix(call, "POST /api/v3/history/failed/") {
				failed = append(failed, call)
			}
		}
		fake.mu.Unlock()
		if want := []string{"POST /api/v3/history/failed/8"}; !slices.Equal(failed, want) {
			t.Fatalf("blocklist calls %v, want %v (calls %v)", failed, want, fake.calls)
		}
		if got := fake.count("POST /api/v3/command"); got != 1 {
			t.Fatalf("search commands = %d, want 1 (calls %v)", got, fake.calls)
		}
	})
	t.Run("stop during the grab lookups", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fake := &fakeRadarr{historyID: map[string]int{"1": 8}}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Query().Get("movieIds") == "2" {
				cancel() // the stop lands on the last file's lookup
			}
			fake.ServeHTTP(w, r)
		}))
		defer srv.Close()
		a := arr.New("radarr", srv.URL, "token", false, nil, "", "")
		repair := newTestRepairForClaims(t)
		var mu sync.Mutex
		if _, cancelled := repair.repairArrFiles(ctx, &storage.RepairRun{}, &mu, a, slices.Clone(files), nil); !cancelled {
			t.Fatal("not reported as cancelled")
		}
		for _, prefix := range []string{"DELETE ", "POST /api/v3/history/failed/", "POST /api/v3/command"} {
			if n := fake.count(prefix); n != 0 {
				t.Fatalf("%q calls after a stop before the delete: %v", prefix, fake.calls)
			}
		}
	})
	t.Run("stop before the delete", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		fake := &fakeRadarr{historyID: map[string]int{"1": 8}}
		srv := httptest.NewServer(fake)
		defer srv.Close()
		a := arr.New("radarr", srv.URL, "token", false, nil, "", "")
		repair := newTestRepairForClaims(t)
		var mu sync.Mutex
		if _, cancelled := repair.repairArrFiles(ctx, &storage.RepairRun{}, &mu, a, slices.Clone(files), nil); !cancelled {
			t.Fatal("not reported as cancelled")
		}
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if len(fake.calls) != 0 {
			t.Fatalf("Arr calls after a stop before the delete: %v", fake.calls)
		}
	})
}
