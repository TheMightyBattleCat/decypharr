package request

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// A server whose certificate no CA signed must be refused unless the caller
// opts out; the opt-out reaches it.
func TestClientVerifiesCertificatesByDefault(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var hits atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	get := func(opts ...ClientOption) (*http.Response, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer secret")
		return New(append([]ClientOption{WithMaxRetries(0)}, opts...)...).Do(req)
	}

	for name, opts := range map[string][]ClientOption{
		"default":        nil,
		"verify ordered": {WithSkipTLSVerify(false)},
	} {
		resp, err := get(opts...)
		if err == nil {
			drainAndClose(resp.Body)
			t.Fatalf("%s: a self-signed server was accepted", name)
		}
		if !strings.Contains(err.Error(), "x509") {
			t.Errorf("%s: error %q does not name the certificate failure", name, err)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("%d requests carrying the key reached the self-signed server", n)
	}

	resp, err := get(WithSkipTLSVerify(true))
	if err != nil {
		t.Fatalf("opt-out: %v", err)
	}
	drainAndClose(resp.Body)
	if resp.StatusCode != http.StatusOK || hits.Load() != 1 {
		t.Fatalf("opt-out: status %d, hits %d", resp.StatusCode, hits.Load())
	}
}
