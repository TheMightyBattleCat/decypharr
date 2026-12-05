package arr

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// stallingArr answers the response headers and part of a body, then never
// finishes it, the way a hung Arr holds a list call.
func stallingArr(t *testing.T, sendHeaders bool) *httptest.Server {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sendHeaders {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `[{"id":1,`)
			w.(http.Flusher).Flush()
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	return srv
}

func shortenArrDeadlines(t *testing.T, d time.Duration) {
	t.Helper()
	oldRead, oldWrite := arrReadTimeout, arrWriteTimeout
	arrReadTimeout, arrWriteTimeout = d, d
	t.Cleanup(func() { arrReadTimeout, arrWriteTimeout = oldRead, oldWrite })
}

// An Arr that sends headers and then stalls the body must fail the call at
// the deadline, not hold the caller for ever.
func TestRequestCtxStalledBodyFailsAtDeadline(t *testing.T) {
	shortenArrDeadlines(t, 300*time.Millisecond)
	srv := stallingArr(t, true)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		var out []map[string]any
		_, err := a.RequestCtx(context.Background(), http.MethodGet, "api/v3/series", nil, &out)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("stalled list call returned no error")
		}
		if el := time.Since(start); el > 3*time.Second {
			t.Fatalf("stalled list call took %v, want about the 300ms deadline", el)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stalled list call still running after 10s: no per-call deadline")
	}
}

// A write to an Arr that accepts and never answers fails at its deadline
// (the transport alone waits 30 s for headers on every attempt).
func TestRequestCtxSilentArrFailsWriteAtDeadline(t *testing.T) {
	shortenArrDeadlines(t, 300*time.Millisecond)
	srv := stallingArr(t, false)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := a.RequestCtx(context.Background(), http.MethodPost, "api/v3/command", map[string]string{"name": "x"}, nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("call to a silent Arr returned no error")
		}
		if el := time.Since(start); el > 3*time.Second {
			t.Fatalf("call to a silent Arr took %v, want about the 300ms deadline", el)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("call to a silent Arr still running after 20s: no per-call deadline")
	}
}

func countingArr(t *testing.T, status int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

// A 500 on a list call is retried once: two calls, not six over 31 s.
func TestRequestCtxListCallRetriesA500Once(t *testing.T) {
	srv, hits := countingArr(t, http.StatusInternalServerError)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")

	var out []map[string]any
	resp, err := a.RequestCtx(context.Background(), http.MethodGet, "api/v3/series", nil, &out)
	if err == nil && resp != nil && resp.StatusCode < 300 {
		t.Fatalf("500 answered as success: %v", resp.Status)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("list call on a 500 made %d calls, want 2 (one retry)", got)
	}
}

// A command POST is not safe to send twice: a 500 is not retried.
func TestRequestCtxCommandPostIsNotRetried(t *testing.T) {
	srv, hits := countingArr(t, http.StatusInternalServerError)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")

	resp, err := a.RequestCtx(context.Background(), http.MethodPost, "api/v3/command", map[string]string{"name": "x"}, nil)
	if err == nil && resp != nil {
		resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("status %d, want the Arr's 500", resp.StatusCode)
		}
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("command POST on a 500 made %d calls, want 1", got)
	}
}

// A body handed back to the caller (no result to decode) stays readable
// after the call returns: the deadline ends when the caller closes it.
func TestRequestCtxReturnedBodyReadableAfterReturn(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	const body = `{"id":7,"name":"ManualImport"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		w.(http.Flusher).Flush()
		time.Sleep(100 * time.Millisecond) // body arrives after the call returned
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")

	resp, err := a.RequestCtx(context.Background(), http.MethodPost, "api/v3/command", map[string]string{"name": "x"}, nil)
	if err != nil {
		t.Fatalf("RequestCtx: %v", err)
	}
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading the returned body: %v", err)
	}
	if string(got) != body {
		t.Fatalf("body = %q, want %q", got, body)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
