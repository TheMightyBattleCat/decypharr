package reader

import (
	"context"
	"testing"

	"github.com/sirrobot01/decypharr/internal/nntp"
)

// A client's playback read asks for an NNTP connection slot at
// PriorityHigh, so it is served ahead of sweep, PAR2 and precache work
// waiting for the same provider. Background reads keep their priority.
func TestPlaybackReadWaitsForASlotAtHighPriority(t *testing.T) {
	bg := context.Background()
	play := ContextForPlayback(bg)
	cases := []struct {
		name string
		ctx  context.Context
		want nntp.Priority
	}{
		{"client playback", play, nntp.PriorityHigh},
		{"mount playback buffer", ContextForBufferedPlayback(play), nntp.PriorityHigh},
		{"background read", bg, nntp.PriorityNormal},
		{"verification read", ContextWithoutPadding(play), nntp.PriorityNormal},
		{"precache burst", ContextForBurstDownload(play), nntp.PriorityNormal},
		{"urgent repair kept", nntp.WithPriority(play, nntp.PriorityUrgent), nntp.PriorityUrgent},
	}
	for _, tc := range cases {
		if got := nntp.PriorityFrom(withPlaybackPriority(tc.ctx)); got != tc.want {
			t.Errorf("%s: priority %d, want %d", tc.name, got, tc.want)
		}
	}
}
