package debridlink

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
)

// GetProfile is called by the stats collector and by the slot check at
// once. The cache must be guarded, and each caller must get its own
// copy so one caller's edit is not seen by another.
func TestGetProfileConcurrentCallersGetOwnCopies(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"success":true,"value":{"username":"u","email":"a@b.c","premiumLeft":1900000000,"pts":3}}`)
	}))
	t.Cleanup(server.Close)

	p := testDebridLink(server.URL)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				prof, err := p.GetProfile()
				if err != nil {
					t.Errorf("GetProfile() error = %v", err)
					return
				}
				prof.Username = "edited"
			}
		}()
	}
	wg.Wait()

	prof, err := p.GetProfile()
	if err != nil {
		t.Fatalf("GetProfile() error = %v", err)
	}
	if prof.Username == "edited" {
		t.Fatalf("GetProfile() returned the shared cached pointer; want a copy")
	}
}

func testDebridLink(host string) *DebridLink {
	return &DebridLink{
		Host:   host,
		client: request.New(request.WithMaxRetries(0)),
		config: config.Debrid{Name: "debridlink"},
	}
}
