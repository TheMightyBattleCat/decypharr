package manager

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/notifications"
)

// heldCallback is a callback endpoint that counts what it receives and answers
// nothing until released.
func heldCallback(t *testing.T) (url string, received *atomic.Int32, release func()) {
	t.Helper()
	hold := make(chan struct{})
	release = sync.OnceFunc(func() { close(hold) })
	received = &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		received.Add(1)
		<-hold
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(release) // runs before Close, which waits for the handlers
	return srv.URL, received, release
}

// queuedNotifications returns a service with one send hung on the endpoint and
// nine more events waiting behind it.
func queuedNotifications(t *testing.T, url string, received *atomic.Int32) *notifications.Service {
	t.Helper()
	svc := notifications.New(&config.Notifications{Enabled: true, CallbackURL: url}, zerolog.Nop())
	for i := range 10 {
		svc.Notify(notifications.Event{Type: config.EventDownloadComplete, Status: "success", Message: strconv.Itoa(i)})
	}
	deadline := time.Now().Add(5 * time.Second)
	for received.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the first event was not sent")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return svc
}

func TestStopSendsQueuedNotifications(t *testing.T) {
	url, received, release := heldCallback(t)
	m := &Manager{logger: zerolog.Nop(), Notifications: queuedNotifications(t, url, received)}
	time.AfterFunc(100*time.Millisecond, release)

	if err := m.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if n := received.Load(); n != 10 {
		t.Errorf("sent %d events before Stop returned, want 10", n)
	}
}

func TestResetRetiresTheOldNotificationService(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	m, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = m.Stop() })

	url, received, release := heldCallback(t)
	old := queuedNotifications(t, url, received)
	m.Notifications = old

	if err := m.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if m.Notifications == old {
		t.Fatal("Reset kept the old notification service")
	}
	release()
	time.Sleep(300 * time.Millisecond)
	if n := received.Load(); n != 1 {
		t.Errorf("the old service sent %d events, want only the one in flight at Reset", n)
	}
}
