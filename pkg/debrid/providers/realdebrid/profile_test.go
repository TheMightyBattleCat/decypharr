package realdebrid

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
)

// New's goroutine and the stats collector both call GetProfile. Run with
// -race: the cache must be guarded, and each caller gets its own copy, so
// a caller that changes its profile does not change the cached one.
func TestGetProfileIsSafeAndReturnsCopies(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":7,"username":"user","type":"premium"}`))
	}))
	defer server.Close()
	r := &RealDebrid{Host: server.URL, client: request.New(request.WithMaxRetries(0)), config: config.Debrid{Name: "rd"}, logger: zerolog.Nop()}

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := r.GetProfile()
			if err != nil {
				t.Error(err)
				return
			}
			p.Name = "changed by caller"
		}()
	}
	wg.Wait()

	before := calls.Load()
	p, err := r.GetProfile()
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != before {
		t.Fatalf("cached profile not used: %d more calls", calls.Load()-before)
	}
	if p.Name != "rd" || p.Username != "user" {
		t.Fatalf("cached profile = %+v, want name rd and user user", *p)
	}
}
