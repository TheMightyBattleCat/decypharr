package webdav

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/manager"
)

// A client sees the status and headers while the first bytes of the file are
// still being fetched: a player's connect timeout does not wait for the
// slowest article of the first read.
func TestResponseHeadersArriveBeforeTheFirstBytes(t *testing.T) {
	const body = "0123456789"
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		h := &Handler{}
		meta := &manager.StreamMetadata{
			Header: http.Header{
				"Content-Length": {"10"},
				"Content-Range":  {"bytes 0-9/100"},
			},
			StatusCode:    http.StatusPartialContent,
			ContentLength: 10,
		}
		if err := h.handleSuccessfulResponse(w, meta, 0, 9); err != nil {
			return
		}
		// The first read of the file, slow.
		select {
		case <-release:
		case <-time.After(2 * time.Second):
		}
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)

	began := time.Now()
	resp, err := srv.Client().Get(srv.URL)
	took := time.Since(began)
	// Only now let the first read finish.
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if took > 200*time.Millisecond {
		t.Errorf("headers took %v, want them before the first bytes are read", took)
	}
	if resp.StatusCode != http.StatusPartialContent {
		t.Errorf("status %d, want 206", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Range"); got != "bytes 0-9/100" {
		t.Errorf("Content-Range %q", got)
	}
	if resp.ContentLength != 10 {
		t.Errorf("Content-Length %d, want 10", resp.ContentLength)
	}
	got, err := io.ReadAll(resp.Body)
	if err != nil || string(got) != body {
		t.Errorf("body %q, err %v", got, err)
	}
}
