package arr

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// Every client an Arr uses (shared, manualimport, validate) refuses a
// self-signed Arr unless that Arr's tls_skip_verify is on.
func TestArrVerifiesCertificatesUnlessOptedOut(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/api/v3/manualimport":
			_, _ = w.Write([]byte(`[]`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	calls := map[string]func(a *Arr) error{
		"shared": func(a *Arr) error {
			resp, err := a.RequestCtx(t.Context(), http.MethodGet, "/api/v3/system/status", nil, nil)
			if err == nil {
				resp.Body.Close()
			}
			return err
		},
		"import": func(a *Arr) error {
			_, err := a.Import("abc")
			if err != nil && strings.Contains(err.Error(), "no files found") {
				return nil // reached the Arr, which listed nothing
			}
			return err
		},
		"validate": func(a *Arr) error { return a.Validate() },
	}

	for name, call := range calls {
		// Distinct tokens keep Validate's cache out of the way.
		a := New("radarr", srv.URL, "verify-"+name, false, nil, "", "manual")
		err := call(a)
		if err == nil || !strings.Contains(err.Error(), "x509") {
			t.Errorf("%s: self-signed Arr: err = %v, want an x509 refusal", name, err)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("%d requests carrying the API key reached the self-signed Arr", n)
	}

	for name, call := range calls {
		a := New("radarr", srv.URL, "skip-"+name, false, nil, "", "manual")
		a.TLSSkipVerify = true
		if err := call(a); err != nil {
			t.Errorf("%s: opt-out: %v", name, err)
		}
	}
	if n := hits.Load(); n != int32(len(calls)) {
		t.Fatalf("opt-out reached the Arr %d times, want %d", n, len(calls))
	}
}

// The opt-out set in config survives the build of runtime storage, both at
// start-up and after a settings save.
func TestStorageCarriesTLSSkipVerify(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	arrs := []config.Arr{{Name: "sonarr", Host: "https://sonarr.lan", Token: "k", TLSSkipVerify: true}}
	config.Get().Arrs = arrs
	s := NewStorage()
	if got := s.Get("sonarr"); got == nil || !got.TLSSkipVerify {
		t.Fatalf("NewStorage dropped tls_skip_verify: %+v", got)
	}
	s.SyncFromConfig(arrs, arrs)
	if got := s.Get("sonarr"); got == nil || !got.TLSSkipVerify {
		t.Fatalf("SyncFromConfig dropped tls_skip_verify: %+v", got)
	}
}
