package notifications

import (
	"sync"
	"time"

	"github.com/rs/zerolog"
)

// queueSize is how many events may wait for one notifier. When a queue is
// full, the oldest waiting event is dropped.
const queueSize = 64

// dropWarnInterval is how long dropped events are counted before one warning
// reports them.
var dropWarnInterval = time.Minute

// worker sends one notifier's events, one at a time. Its goroutine runs only
// while there is something to send, so an idle service holds none and a
// service that is replaced without Stop leaves nothing behind.
type worker struct {
	notifier Notifier
	logger   zerolog.Logger
	wg       *sync.WaitGroup // the sending goroutines of the whole service

	mu      sync.Mutex
	pending []Event
	running bool
	closed  bool
	dropped int // drops not yet reported
}

// push queues an event without ever blocking on the notifier.
func (w *worker) push(event Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	if len(w.pending) >= queueSize {
		w.pending[0] = Event{}
		w.pending = w.pending[1:]
		w.dropped++
		if w.dropped == 1 {
			time.AfterFunc(dropWarnInterval, w.reportDrops)
		}
	}
	w.pending = append(w.pending, event)
	if !w.running {
		w.running = true
		w.wg.Add(1)
		go w.run()
	}
}

// run sends the queued events and returns once the queue is empty.
func (w *worker) run() {
	defer w.wg.Done()
	for {
		w.mu.Lock()
		if len(w.pending) == 0 {
			w.running = false
			w.mu.Unlock()
			return
		}
		event := w.pending[0]
		w.pending[0] = Event{}
		w.pending = w.pending[1:]
		w.mu.Unlock()
		w.send(event)
	}
}

func (w *worker) send(event Event) {
	if err := w.notifier.Send(event); err != nil {
		w.logger.Error().
			Err(err).
			Str("notifier", w.notifier.Name()).
			Str("event", string(event.Type)).
			Msg("Failed to send notification")
		return
	}
	w.logger.Trace().
		Str("notifier", w.notifier.Name()).
		Str("event", string(event.Type)).
		Msg("Notification sent successfully")
}

// close stops the worker taking new events. What is already queued is still
// sent unless abandon is called.
func (w *worker) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
}

// abandon discards the queued events. A send already in flight is left to end
// at its own timeout. It returns how many events it discarded.
func (w *worker) abandon() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	discarded := len(w.pending)
	w.closed = true
	w.pending = nil
	return discarded
}

// reportDrops logs how many events were dropped since the last report.
func (w *worker) reportDrops() {
	w.mu.Lock()
	dropped := w.dropped
	w.dropped = 0
	w.mu.Unlock()
	if dropped == 0 {
		return
	}
	w.logger.Warn().
		Str("notifier", w.notifier.Name()).
		Int("dropped", dropped).
		Msg("Notification queue full, dropped the oldest events")
}
