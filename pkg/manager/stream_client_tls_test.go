package manager

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// File bytes come only from a download host whose certificate verifies: a
// self-signed host is refused before it serves anything.
func TestStreamClientVerifiesDownloadHost(t *testing.T) {
	var served atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		_, _ = w.Write([]byte("not the file"))
	}))
	defer srv.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/dl/file.mkv", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := newStreamClient().Do(req)
	if err == nil {
		resp.Body.Close()
		t.Fatal("the stream client read from a self-signed download host")
	}
	if !strings.Contains(err.Error(), "x509") {
		t.Errorf("err = %v, want an x509 refusal", err)
	}
	if n := served.Load(); n != 0 {
		t.Fatalf("the self-signed host served %d requests", n)
	}
}
