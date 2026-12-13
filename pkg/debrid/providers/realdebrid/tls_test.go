package realdebrid

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
)

// The main, repair and download-key clients send the API key only to a
// provider whose certificate verifies, unless the debrid's tls_skip_verify
// is on.
func TestClientsVerifyProviderCertificate(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var keyed atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			keyed.Add(1)
		}
		_, _ = w.Write([]byte(`{"id":1,"username":"u"}`))
	}))
	defer srv.Close()
	// The provider's host is fixed, so reach the fake through the debrid's
	// proxy setting: every CONNECT is spliced to the self-signed server.
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		upstream, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			upstream.Close()
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n")
		go func() { _, _ = io.Copy(upstream, conn); upstream.Close() }()
		_, _ = io.Copy(conn, upstream)
		conn.Close()
	}))
	defer proxy.Close()

	clients := func(r *RealDebrid) map[string]*request.Client {
		return map[string]*request.Client{
			"main":         r.client,
			"repair":       r.repairClient,
			"download key": r.accountsManager.Current().Client(),
		}
	}

	build := func(skip bool) *RealDebrid {
		r, err := New(config.Debrid{Name: "rd", Provider: "realdebrid", APIKey: "key", DownloadAPIKeys: []string{"dl-key"}, TLSSkipVerify: skip, Proxy: proxy.URL}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	r := build(false)
	for name, c := range clients(r) {
		if _, err := r.getClientProfile(c); err == nil || !strings.Contains(err.Error(), "x509") {
			t.Errorf("%s: self-signed provider: err = %v, want an x509 refusal", name, err)
		}
	}
	if n := keyed.Load(); n != 0 {
		t.Fatalf("%d keyed calls reached the self-signed provider", n)
	}

	r = build(true)
	for name, c := range clients(r) {
		if _, err := r.getClientProfile(c); err != nil {
			t.Errorf("%s: opt-out: %v", name, err)
		}
	}
	// New also fetches the profile in the background, so at least three.
	if n := keyed.Load(); n < 3 {
		t.Fatalf("opt-out: %d keyed calls, want at least 3", n)
	}
}
