package notifications

import (
	"bytes"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func notifyNumbered(svc *Service, from, to int) {
	for i := from; i < to; i++ {
		svc.Notify(Event{Type: config.EventDownloadComplete, Status: "success", Message: strconv.Itoa(i)})
	}
}

// holdFirstSend returns a service whose callback endpoint is hung on event 0,
// so everything notified afterwards has to queue.
func holdFirstSend(t *testing.T, logger zerolog.Logger) (*Service, *sink) {
	t.Helper()
	callback := newSink(t, true)
	svc := New(&config.Notifications{Enabled: true, CallbackURL: callback.srv.URL}, logger)
	notifyNumbered(svc, 0, 1)
	if !waitFor(5*time.Second, func() bool { return len(callback.received()) == 1 }) {
		t.Fatal("the first event was not sent")
	}
	return svc, callback
}

func TestFullQueueDropsOldestAndWarnsOnce(t *testing.T) {
	interval := dropWarnInterval
	dropWarnInterval = 100 * time.Millisecond
	t.Cleanup(func() { dropWarnInterval = interval })

	logs := &lockedBuffer{}
	svc, callback := holdFirstSend(t, zerolog.New(logs))
	notifyNumbered(svc, 1, 200)

	const warning = "Notification queue full"
	if !waitFor(5*time.Second, func() bool { return strings.Contains(logs.String(), warning) }) {
		t.Fatalf("no drop warning: %s", logs.String())
	}
	time.Sleep(3 * dropWarnInterval)
	wantDropped := 199 - queueSize
	if got := logs.String(); strings.Count(got, warning) != 1 || !strings.Contains(got, `"dropped":`+strconv.Itoa(wantDropped)+`,`) {
		t.Errorf("want one warning counting %d drops, got: %s", wantDropped, got)
	}

	callback.release()
	waitFor(5*time.Second, func() bool { return len(callback.received()) >= 1+queueSize })
	time.Sleep(200 * time.Millisecond)
	got := callback.received()
	if len(got) != 1+queueSize {
		t.Fatalf("received %d events, want %d", len(got), 1+queueSize)
	}
	for i, msg := range got[1:] {
		if want := string(config.EventDownloadComplete) + " " + strconv.Itoa(200-queueSize+i); msg != want {
			t.Fatalf("queued event %d = %q, want %q", i, msg, want)
		}
	}
}

func TestStopDrainsTheQueue(t *testing.T) {
	svc, callback := holdFirstSend(t, zerolog.Nop())
	notifyNumbered(svc, 1, 10)
	time.AfterFunc(100*time.Millisecond, callback.release)

	svc.Stop()
	if n := len(callback.received()); n != 10 {
		t.Errorf("sent %d events before Stop returned, want 10", n)
	}
	notifyNumbered(svc, 10, 11)
	time.Sleep(200 * time.Millisecond)
	if n := len(callback.received()); n != 10 {
		t.Errorf("an event notified after Stop was sent (%d received)", n)
	}
}

func TestStopAbandonsAHungQueue(t *testing.T) {
	wait := stopWait
	stopWait = 200 * time.Millisecond
	t.Cleanup(func() { stopWait = wait })

	logs := &lockedBuffer{}
	svc, callback := holdFirstSend(t, zerolog.New(logs))
	notifyNumbered(svc, 1, 10)

	stopped := make(chan struct{})
	go func() {
		svc.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return while a send was hung")
	}
	if got := logs.String(); !strings.Contains(got, `"dropped":9,`) {
		t.Errorf("want the 9 abandoned events logged, got: %s", got)
	}
	callback.release()
	time.Sleep(200 * time.Millisecond)
	if n := len(callback.received()); n != 1 {
		t.Errorf("abandoned events were sent: %d received, want 1", n)
	}
}

func TestReloadDiscardsEventsQueuedForTheOldURL(t *testing.T) {
	svc, old := holdFirstSend(t, zerolog.Nop())
	notifyNumbered(svc, 1, 10)

	replacement := newSink(t, false)
	svc.Reload(&config.Notifications{Enabled: true, CallbackURL: replacement.srv.URL})
	old.release()
	notifyNumbered(svc, 10, 11)

	waitFor(5*time.Second, func() bool { return len(replacement.received()) >= 1 })
	time.Sleep(200 * time.Millisecond)
	if o, n := len(old.received()), len(replacement.received()); o != 1 || n != 1 {
		t.Errorf("old URL received %d, new URL %d, want 1 each", o, n)
	}
}
