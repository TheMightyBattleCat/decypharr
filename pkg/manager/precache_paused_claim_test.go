package manager

import (
	"testing"
	"time"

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

// A file a walk already burst, played while pre-cache is paused, used to
// claim its walk mark and run a walk whose episodes the pause all skipped,
// so playing it again after Resume did not move the walk on. The paused
// play now gives the mark back, and the play after Resume runs the walk.
func TestPlayedBurstDuringPauseWalksAfterResume(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	withPrecacheReadAhead(t)
	p := NewPrecache(&Manager{})
	calls := make(chan int64, 4)
	p.playedBurst = func(_ *storage.Entry, _ string, from int64) { calls <- from }

	entry := &storage.Entry{InfoHash: "h", Name: "Show.S01E02"}
	p.triggered["h:e02.mkv"] = time.Now() // burst by the walk

	p.SetPaused(true)
	p.Observe(entry, "e02.mkv", 950, 1000)
	p.burstWG.Wait()
	select {
	case <-calls:
		t.Fatal("walk ran while pre-cache was paused")
	case <-time.After(50 * time.Millisecond):
	}
	walked := func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		_, ok := p.walked["h:e02.mkv"]
		return ok
	}
	for deadline := time.Now().Add(time.Second); walked(); {
		if time.Now().After(deadline) {
			t.Fatal("walk mark kept by a play during the pause")
		}
		time.Sleep(5 * time.Millisecond)
	}

	p.SetPaused(false)
	p.Observe(entry, "e02.mkv", 960, 1000)
	select {
	case from := <-calls:
		if from != 960 {
			t.Fatalf("walk from = %d, want the playhead 960", from)
		}
	case <-time.After(time.Second):
		t.Fatal("playing the file after Resume did not run the walk")
	}
}
