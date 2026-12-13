package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// Concurrent requests with no webhook_token configured share the warn-once
// flags. Run with -race to check the flags themselves.
func TestHandleArrWebhook_NoTokenWarningsUnderConcurrency(t *testing.T) {
	if config.Get().WebhookToken != "" {
		t.Fatal("test needs no webhook_token configured")
	}

	var logs bytes.Buffer
	s := &Server{logger: zerolog.New(zerolog.SyncWriter(&logs))}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 16 {
		body := `{"eventType":"Test"}`
		if i%2 == 1 {
			body = `{"eventType":"MovieFileDelete"}`
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rec := httptest.NewRecorder()
			s.handleArrWebhook(rec, httptest.NewRequest(http.MethodPost, "/webhooks/arr", strings.NewReader(body)))
			if rec.Code != http.StatusOK {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
			}
		}()
	}
	close(start)
	wg.Wait()

	// At most once: an earlier test in the package may have used up either one.
	for _, warning := range []string{"accepts any request", "file delete ignored, no webhook_token"} {
		if n := strings.Count(logs.String(), warning); n > 1 {
			t.Errorf("warning %q logged %d times, want at most 1", warning, n)
		}
	}
}
