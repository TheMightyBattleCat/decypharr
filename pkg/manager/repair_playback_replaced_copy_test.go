package manager

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
)

// A manual "Delete & re-search" names the row's download. Once a same-name
// re-grab took the name over, the repair (which resolves by name) refuses
// with ErrPlaybackCopyReplaced before any Arr call and before the per-entry
// cooldown, single and bulk alike; the live copy's own request still reaches
// the Arr right after.
func TestRepairPlaybackFileNowRefusesReplacedCopy(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		name := "single"
		if bulk {
			name = "bulk"
		}
		t.Run(name, func(t *testing.T) {
			config.SetConfigPath(t.TempDir())
			m := newTestManager(t)
			oldHash, newHash, folder, file := addSameNameTwins(t, m)

			var mu sync.Mutex
			var calls []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/health") {
					mu.Lock()
					calls = append(calls, r.Method+" "+r.URL.String())
					mu.Unlock()
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte("[]"))
			}))
			t.Cleanup(srv.Close)
			m.arr = arr.NewStorage()
			m.arr.AddOrUpdate(arr.New("radarr", srv.URL, "token", false, nil, "", ""))
			r := &Repair{manager: m, logger: zerolog.Nop()}

			research := r.RepairPlaybackFileNow
			if bulk {
				research = r.RepairPlaybackFileNowForBulkResearch
			}
			arrCalls := func() []string {
				mu.Lock()
				defer mu.Unlock()
				return append([]string(nil), calls...)
			}

			for _, stale := range []struct{ what, id, file string }{
				{"the replaced copy", oldHash, file},
				{"an unknown download", "gone-hash", file},
				{"a file the name does not serve", newHash, "Other.File.mkv"},
			} {
				err := research(context.Background(), folder, stale.file, stale.id)
				if !errors.Is(err, ErrPlaybackCopyReplaced) {
					t.Errorf("%s: err = %v, want ErrPlaybackCopyReplaced", stale.what, err)
				}
				if c := arrCalls(); len(c) != 0 {
					t.Fatalf("%s: the refused repair called the Arr: %q", stale.what, c)
				}
			}

			// The live copy's request is not held by a cooldown the refusals
			// claimed, and reaches the Arr.
			err := research(context.Background(), folder, file, newHash)
			if errors.Is(err, ErrPlaybackCopyReplaced) {
				t.Fatalf("the live copy's request was refused: %v", err)
			}
			if len(arrCalls()) == 0 {
				t.Fatalf("the live copy's request made no Arr call (err %v)", err)
			}
		})
	}
}
