package notifications

import (
	"sync"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// Service manages and dispatches notifications to all configured notifiers
type Service struct {
	config  *config.Notifications
	workers []*worker // one per notifier
	logger  zerolog.Logger
	mu      sync.RWMutex
	sending sync.WaitGroup
	stopped bool
}

// stopWait is how long Stop lets the queued events drain.
var stopWait = 2 * time.Second

// New creates a new notification service based on the provided configuration
func New(cfg *config.Notifications, logger zerolog.Logger) *Service {
	s := &Service{
		config: cfg,
		logger: logger.With().Str("component", "notifications").Logger(),
	}

	// Initialize notifiers based on config
	s.initNotifiers()

	return s
}

// initNotifiers sets up all configured notifiers
func (s *Service) initNotifiers() {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Events still queued for replaced notifiers are not sent to old URLs.
	for _, w := range s.workers {
		w.abandon()
	}
	s.workers = nil

	if s.stopped || !s.config.Enabled {
		return
	}

	// Add Discord notifier if webhook URL is configured
	if s.config.WebhookURL != "" {
		s.addNotifier(NewDiscord(s.config.WebhookURL))
	}

	// Add Callback notifier if callback URL is configured
	if s.config.CallbackURL != "" {
		s.addNotifier(NewCallback(s.config.CallbackURL))
	}
}

func (s *Service) addNotifier(n Notifier) {
	s.workers = append(s.workers, &worker{notifier: n, logger: s.logger, wg: &s.sending})
}

// Notify queues an event for each enabled notifier and returns without waiting
// for it to be sent. Each notifier sends its events in order, one at a time.
func (s *Service) Notify(event Event) {
	if !s.IsEventEnabled(event.Type) {
		return
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, w := range s.workers {
		w.push(event)
	}
}

// Stop takes no more events and waits up to stopWait for the queued ones to be
// sent, then abandons whatever is left.
func (s *Service) Stop() {
	s.mu.Lock()
	s.stopped = true
	workers := s.workers
	s.mu.Unlock()

	for _, w := range workers {
		w.close()
	}
	drained := make(chan struct{})
	go func() {
		s.sending.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(stopWait):
		for _, w := range workers {
			if n := w.abandon(); n > 0 {
				s.logger.Warn().
					Str("notifier", w.notifier.Name()).
					Int("dropped", n).
					Msg("Stopping, dropped notifications not yet sent")
			}
		}
	}
	for _, w := range workers {
		w.reportDrops()
	}
}

// IsEventEnabled checks if a specific event type is enabled for notifications
func (s *Service) IsEventEnabled(eventType config.NotificationEvent) bool {
	return s.config.IsEventEnabled(eventType)
}

// IsEnabled returns whether notifications are globally enabled
func (s *Service) IsEnabled() bool {
	return s.config.Enabled && len(s.workers) > 0
}

// Reload reinitialized notifiers based on current config
func (s *Service) Reload(cfg *config.Notifications) {
	s.config = cfg
	s.initNotifiers()
}
