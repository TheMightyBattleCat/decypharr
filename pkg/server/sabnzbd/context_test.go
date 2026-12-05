package sabnzbd

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

func newAuthenticationTestSABnzbd(t *testing.T) *SABnzbd {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().UseAuth = false

	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	return &SABnzbd{manager: mgr}
}

func TestAuthenticateDoesNotOverwriteArrWithClientCredentials(t *testing.T) {
	s := newAuthenticationTestSABnzbd(t)
	existing := arr.New("sonarr", "http://sonarr:8989", "arr-api-key", false, nil, "", string(arr.SourceAuto))
	s.manager.Arr().AddOrUpdate(existing)

	got, err := s.authenticate("sonarr", "some-user", "some-password")
	if err != nil {
		t.Fatalf("authenticate: %v", err)
	}
	if got.Host != existing.Host || got.Token != existing.Token {
		t.Fatalf("authenticated Arr = host %q token %q, want host %q token %q", got.Host, got.Token, existing.Host, existing.Token)
	}
	stored := s.manager.Arr().Get("sonarr")
	if stored.Host != "http://sonarr:8989" || stored.Token != "arr-api-key" {
		t.Fatalf("stored Arr = host %q token %q, want it unchanged", stored.Host, stored.Token)
	}
}

func TestAuthenticateDiscoversValidatedArrCredentials(t *testing.T) {
	s := newAuthenticationTestSABnzbd(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/health" || r.Header.Get("X-Api-Key") != "arr-api-key" {
			http.Error(w, "unexpected Arr validation request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	got, err := s.authenticate("sonarr", server.URL, "arr-api-key")
	if err != nil {
		t.Fatalf("authenticate: %v", err)
	}
	if got.Host != server.URL || got.Token != "arr-api-key" || got.Source != arr.SourceAuto {
		t.Fatalf("authenticated Arr = %#v", got)
	}
	stored := s.manager.Arr().Get("sonarr")
	if stored == nil || stored.Host != server.URL || stored.Token != "arr-api-key" {
		t.Fatalf("stored Arr = %#v", stored)
	}
}

// healthArr is a fake Arr that counts its health checks. With hang set it
// accepts the request and never answers.
func healthArr(t *testing.T, status int, hang bool) (string, *atomic.Int64) {
	t.Helper()
	calls := &atomic.Int64{}
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if hang {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(func() {
		close(release)
		server.Close()
	})
	return server.URL, calls
}

func TestAuthenticateDoesNotWaitOnAFailingArr(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	unavailableURL, unavailableCalls := healthArr(t, http.StatusServiceUnavailable, false)
	hangingURL, hangingCalls := healthArr(t, http.StatusOK, true)

	for _, tc := range []struct {
		name  string
		url   string
		calls *atomic.Int64
	}{
		{"closed port", closed.URL, nil},
		{"unavailable", unavailableURL, unavailableCalls},
		{"hangs", hangingURL, hangingCalls},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newAuthenticationTestSABnzbd(t)
			done := make(chan error, 1)
			go func() {
				// Three requests together, then three one after another.
				errs := make(chan error, 6)
				call := func() {
					a, err := s.authenticate("sonarr", tc.url, "failing-key")
					if err == nil && (a == nil || a.Host != "") {
						err = fmt.Errorf("unvalidated credentials were adopted: %v", a)
					}
					errs <- err
				}
				var wg sync.WaitGroup
				for range 3 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						call()
					}()
				}
				wg.Wait()
				for range 3 {
					call()
				}
				var failed error
				for range 6 {
					failed = errors.Join(failed, <-errs)
				}
				done <- failed
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("authenticate: %v", err)
				}
			case <-time.After(7 * time.Second):
				t.Fatal("six requests were still waiting on the Arr after 7 s")
			}
			if tc.calls != nil && tc.calls.Load() != 1 {
				t.Fatalf("health calls = %d, want 1", tc.calls.Load())
			}
			if stored := s.manager.Arr().Get("sonarr"); stored != nil {
				t.Fatalf("stored Arr = %#v, want none", stored)
			}
		})
	}
}

func TestAuthenticateDoesNotRecheckTheStoredCredentials(t *testing.T) {
	s := newAuthenticationTestSABnzbd(t)
	url, calls := healthArr(t, http.StatusOK, false)
	s.manager.Arr().AddOrUpdate(arr.New("sonarr", url, "stored-key", false, nil, "", string(arr.SourceAuto)))

	for _, password := range []string{"stored-key", "stored-key "} {
		if _, err := s.authenticate("sonarr", url, password); err != nil {
			t.Fatalf("authenticate: %v", err)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("health calls = %d, want 0", calls.Load())
	}
}
