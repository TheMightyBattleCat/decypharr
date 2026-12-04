package manager

import (
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// A read-ahead that starts nothing - pre-cache paused, or no usenet client
// yet - gives back the marks Observe claimed for it. Kept, they left the
// file without a read-ahead or a walk for precacheTriggeredTTL after Resume.
func TestReadAheadNotStartedGivesBackItsMarks(t *testing.T) {
	cases := []struct {
		name   string
		client *usenet.Usenet
		pause  func(p *Precache, paused bool)
	}{
		{"global pause", &usenet.Usenet{}, func(p *Precache, paused bool) { p.SetPaused(paused) }},
		{"file pause", &usenet.Usenet{}, func(p *Precache, paused bool) { p.SetKeyPaused("h", "film.mkv", paused) }},
		{"no usenet client", nil, func(*Precache, bool) {}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config.SetConfigPath(t.TempDir())
			withPrecacheReadAhead(t)
			p := NewPrecache(&Manager{usenet: tc.client})
			tc.pause(p, true)
			entry := &storage.Entry{InfoHash: "h", Name: "Film.2020"}

			p.Observe(entry, "film.mkv", 500, 1000)
			p.burstWG.Wait()

			p.mu.Lock()
			_, triggered := p.triggered["h:film.mkv"]
			_, walked := p.walked["h:film.mkv"]
			p.mu.Unlock()
			if triggered || walked {
				t.Fatalf("marks kept for a read-ahead that never started: triggered %v, walked %v", triggered, walked)
			}
		})
	}
}
