package notifications

import (
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	json "github.com/bytedance/sonic"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// sink is a stand-in for a webhook endpoint. It records each callback
// message it receives and, while held, does not answer.
type sink struct {
	mu       sync.Mutex
	messages []string
	srv      *httptest.Server
	release  func()
}

func newSink(t *testing.T, held bool) *sink {
	t.Helper()
	hold := make(chan struct{})
	s := &sink{release: sync.OnceFunc(func() { close(hold) })}
	if !held {
		s.release()
	}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var p CallbackPayload
		_ = json.Unmarshal(body, &p)
		s.mu.Lock()
		s.messages = append(s.messages, p.Event+" "+p.Message)
		s.mu.Unlock()
		<-hold
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(s.srv.Close)
	t.Cleanup(s.release) // runs before Close, which waits for the handlers
	return s
}

func (s *sink) received() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.messages...)
}

func waitFor(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

func TestNotifyHungEndpointKeepsGoroutinesFlat(t *testing.T) {
	discord, callback := newSink(t, true), newSink(t, true)
	svc := New(&config.Notifications{Enabled: true, WebhookURL: discord.srv.URL, CallbackURL: callback.srv.URL}, zerolog.Nop())

	before := runtime.NumGoroutine()
	start := time.Now()
	for range 200 {
		svc.Notify(Event{Type: config.EventDownloadComplete, Status: "success", Message: "m"})
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("200 Notify calls took %s with both endpoints hung", took)
	}
	if !waitFor(5*time.Second, func() bool { return len(discord.received()) > 0 && len(callback.received()) > 0 }) {
		t.Fatal("an endpoint received nothing")
	}
	time.Sleep(300 * time.Millisecond)
	// One send per notifier costs a few goroutines (client and server side).
	if grown := runtime.NumGoroutine() - before; grown > 30 {
		t.Errorf("goroutines grew by %d while the endpoints hung", grown)
	}
	if d, c := len(discord.received()), len(callback.received()); d != 1 || c != 1 {
		t.Errorf("requests in flight: discord %d callback %d, want 1 each", d, c)
	}
}

func TestNotifySendsEachEventOncePerNotifier(t *testing.T) {
	events := []config.NotificationEvent{
		config.EventDownloadComplete, config.EventDownloadFailed, config.EventRepairComplete,
		config.EventRepairFailed, config.EventPar2RepairComplete, config.EventPrecacheReady,
	}
	discord, callback := newSink(t, false), newSink(t, false)
	svc := New(&config.Notifications{Enabled: true, WebhookURL: discord.srv.URL, CallbackURL: callback.srv.URL}, zerolog.Nop())
	// Two rounds: the second finds the senders idle again.
	for round := 1; round <= 2; round++ {
		for _, ev := range events {
			svc.Notify(Event{Type: ev, Status: "success", Message: "m"})
		}
		want := round * len(events)
		if !waitFor(5*time.Second, func() bool { return len(discord.received()) >= want && len(callback.received()) >= want }) {
			t.Fatalf("round %d: discord %d callback %d, want %d each", round, len(discord.received()), len(callback.received()), want)
		}
	}
	time.Sleep(200 * time.Millisecond)
	if n := len(discord.received()); n != 2*len(events) {
		t.Errorf("discord received %d, want %d", n, 2*len(events))
	}
	got := callback.received()
	if len(got) != 2*len(events) {
		t.Fatalf("callback received %d, want %d", len(got), 2*len(events))
	}
	for i, msg := range got {
		if want := string(events[i%len(events)]) + " m"; msg != want {
			t.Errorf("callback message %d = %q, want %q", i, msg, want)
		}
	}
}
