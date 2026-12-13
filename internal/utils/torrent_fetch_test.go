package utils

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOpenMagnetHttpURLTellsFetchFailureFromBadLink(t *testing.T) {
	old := downloadTimeout
	downloadTimeout = 200 * time.Millisecond
	defer func() { downloadTimeout = old }()

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/silent":
			<-release
		case "/stall":
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte("d"))
			w.(http.Flusher).Flush()
			<-release
		case "/dropped":
			panic(http.ErrAbortHandler)
		case "/to-magnet":
			http.Redirect(w, r, "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567", http.StatusFound)
		case "/busy":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/down":
			w.WriteHeader(http.StatusBadGateway)
		case "/gone":
			w.WriteHeader(http.StatusNotFound)
		default:
			_, _ = w.Write([]byte("<html>not a torrent</html>"))
		}
	}))
	defer srv.Close()
	defer close(release)

	for name, tt := range map[string]struct {
		link  string
		fetch bool
	}{
		"no response":        {srv.URL + "/silent", true},
		"body stalls":        {srv.URL + "/stall", true},
		"connection dropped": {srv.URL + "/dropped", true},
		"redirect to magnet": {srv.URL + "/to-magnet", false},
		"html body":          {srv.URL + "/page", false},
		"unknown scheme":     {"httpx://example.invalid/a.torrent", false},
		"rate limited":       {srv.URL + "/busy", true},
		"server error":       {srv.URL + "/down", true},
		"not found":          {srv.URL + "/gone", false},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := OpenMagnetHttpURL(context.Background(), tt.link, false)
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := errors.Is(err, ErrTorrentFetch); got != tt.fetch {
				t.Fatalf("fetch failure = %t, want %t (%v)", got, tt.fetch, err)
			}
		})
	}
}
