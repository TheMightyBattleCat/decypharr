package notifications

import (
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// lineWriter hands each log line to a channel.
type lineWriter chan string

func (w lineWriter) Write(p []byte) (int, error) {
	w <- string(bytes.TrimSpace(p))
	return len(p), nil
}

// A send that fails must not write the webhook token or the callback key into
// the log; the line still names the host.
func TestFailedSendLogsNoSecret(t *testing.T) {
	const token = "discord-webhook-token-SECRET"
	const key = "callback-key-SECRET"

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := ln.Addr().String()
	_ = ln.Close()

	denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"message": "Invalid Webhook Token"}`, http.StatusUnauthorized)
	}))
	defer denied.Close()

	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://"+closed+r.URL.RequestURI(), http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()

	for _, c := range []struct {
		name              string
		webhook, callback string
		want              []string
	}{
		{
			name:     "unreachable",
			webhook:  "http://" + closed + "/api/webhooks/123456/" + token,
			callback: "http://" + closed + "/hook?key=" + key,
			want:     []string{"http://" + closed + "/api/webhooks/123456/***", "http://" + closed + "/hook?key=***"},
		},
		{
			name:     "versioned path with a suffix",
			webhook:  "http://" + closed + "/api/v10/webhooks/123456/" + token + "/slack?wait=true",
			callback: "http://" + closed + "/hook?token=" + key,
			want:     []string{"http://" + closed + "/api/v10/webhooks/123456/***", "http://" + closed + "/hook?token=***"},
		},
		{
			name:     "webhook of another shape",
			webhook:  "http://" + closed + "/services/" + token,
			callback: "http://" + closed + "/hook?apikey=" + key,
			want:     []string{"http://" + closed + "/***", "http://" + closed + "/hook?apikey=***"},
		},
		{
			name:     "webhook with nothing after its first element",
			webhook:  "http://" + closed + "/webhooks/" + token,
			callback: "http://" + closed + "/hook?key=" + key,
			want:     []string{"http://" + closed + "/***\\\""},
		},
		{
			name:     "redirect to an unreachable host",
			webhook:  redirect.URL + "/api/webhooks/123456/" + token,
			callback: redirect.URL + "/hook?key=" + key,
			want:     []string{"http://" + closed + "/api/webhooks/123456/***", "http://" + closed + "/hook?key=***"},
		},
		{
			name:     "URL that does not parse",
			webhook:  "http://bad host/api/webhooks/123456/" + token,
			callback: "http://bad host/hook?key=" + key,
			want:     []string{"http://bad host"},
		},
		{
			name:     "refused by the endpoint",
			webhook:  denied.URL + "/api/webhooks/123456/" + token,
			callback: denied.URL + "/hook?key=" + key,
			want:     []string{"401 Unauthorized", "Invalid Webhook Token"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			lines := make(lineWriter, 2)
			svc := New(&config.Notifications{Enabled: true, WebhookURL: c.webhook, CallbackURL: c.callback}, zerolog.New(lines))
			svc.Notify(Event{Type: config.EventDownloadFailed, Status: "error", Message: "m"})

			var logs strings.Builder
			for range 2 {
				select {
				case line := <-lines:
					logs.WriteString(line + "\n")
				case <-time.After(10 * time.Second):
					t.Fatalf("want two failure lines, got:\n%s", logs.String())
				}
			}
			got := logs.String()
			for _, secret := range []string{token, key} {
				if strings.Contains(got, secret) {
					t.Errorf("%s is in the log:\n%s", secret, got)
				}
			}
			for _, want := range c.want {
				if !strings.Contains(got, want) {
					t.Errorf("log lacks %q:\n%s", want, got)
				}
			}
		})
	}
}
