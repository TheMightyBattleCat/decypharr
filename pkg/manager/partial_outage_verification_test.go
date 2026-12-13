package manager

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// A partial outage: provider 1 (127.0.0.1) holds every article, provider 2
// (localhost) lacks one article of the file. While provider 1 refuses
// connections, the sweep's STAT check passes (provider 2 has the sampled
// articles) and ffprobe's verification read reaches the missing article:
// provider 2 says 430 and provider 1 is never asked. That 430 is no evidence
// the article is gone, so the read must fail as a plain read failure (which
// checkConfirmed ends inconclusive after two), not trip the dead-segment
// signal that makes it a broken verdict the sweep heals. When both providers
// answer 430 the signal still trips. A playback read in the partial case
// pads in its own buffer only (see the test below).
func TestPartialOutageVerificationReadIsNotADeadSegment(t *testing.T) {
	for _, tc := range []struct {
		name          string
		refuseFirst   bool // provider 1 refuses connections
		firstAlso430  bool // provider 1 lacks the article too
		wantDetected  bool
		wantRead430   bool
		wantReadError bool
	}{
		{name: "control_both_up", wantDetected: false},
		{name: "first_provider_refuses", refuseFirst: true, wantDetected: false, wantRead430: false, wantReadError: true},
		{name: "control_both_430", firstAlso430: true, wantDetected: true, wantRead430: true, wantReadError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			servers, fx := newP2eEnv(t, 2)
			h := newP2eHarness(t, servers[0], fx, "partial-outage-"+tc.name)
			servers[1].reset()
			f := fx.posted[0]
			k := 2
			servers[1].set(f.ids[k], p2eNotFound)
			if tc.firstAlso430 {
				servers[0].set(f.ids[k], p2eNotFound)
			}
			if tc.refuseFirst {
				servers[0].refuse.Store(true)
				servers[0].dropConns()
			}

			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()

			statErr := h.u.CheckFile(ctx, h.nzbID, f.name)

			sig := usenet.NewDeadSegmentSignal()
			vctx := usenet.ContextWithDeadSignal(usenet.ContextForVerificationRead(ctx), sig)
			var buf bytes.Buffer
			readErr := h.u.Stream(vctx, h.nzbID, f.name, 0, int64(len(f.data))-1, &buf)

			t.Logf("%s: CheckFile=%v read_err=%v (430=%v) read=%d/%d dead_signal=%v srv1=%+v srv2=%+v",
				tc.name, statErr, readErr, nntp.IsArticleNotFoundError(readErr), buf.Len(), len(f.data), sig.Detected(),
				servers[0].counts(), servers[1].counts())

			if !tc.firstAlso430 && statErr != nil {
				t.Errorf("CheckFile = %v, want nil (the sweep's STAT step passes, so ffprobe reads the file)", statErr)
			}
			if sig.Detected() != tc.wantDetected {
				t.Errorf("dead signal detected=%v, want %v", sig.Detected(), tc.wantDetected)
			}
			if (readErr != nil) != tc.wantReadError {
				t.Errorf("verification read err = %v, want an error: %v", readErr, tc.wantReadError)
			}
			if got := nntp.IsArticleNotFoundError(readErr); got != tc.wantRead430 {
				t.Errorf("verification read error is a 430 = %v, want %v (err %v)", got, tc.wantRead430, readErr)
			}
			if pending := pendingFor(t, h, f.name); pending != 0 {
				t.Errorf("verification read recorded %d dead segments in the overlay, want 0", pending)
			}
		})
	}
}

// A playback read in the same partial outage gets the file with zeros for
// the article (padding, so the player keeps going) in its own buffer only:
// the provider that gave no answer may hold it, so nothing is recorded in
// the overlay and the verdict stays clean. Before, the pad was recorded as
// a dead segment and queued a repair (and, past the caps, failed the file).
func TestPartialOutagePlaybackReadPadsWithoutARecord(t *testing.T) {
	servers, fx := newP2eEnv(t, 2)
	h := newP2eHarness(t, servers[0], fx, "partial-outage-playback")
	servers[1].reset()
	f := fx.posted[0]
	servers[1].set(f.ids[2], p2eNotFound)
	servers[0].refuse.Store(true)
	servers[0].dropConns()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var buf bytes.Buffer
	err := h.u.Stream(ctx, h.nzbID, f.name, 0, int64(len(f.data))-1, &buf)
	verdict := h.u.OverlayVerdict(h.nzbID, f.name)
	t.Logf("playback read: err=%v (430=%v partial=%v) read=%d/%d verdict=%v pending=%d",
		err, nntp.IsArticleNotFoundError(err), nntp.IsPartialNotFound(err), buf.Len(), len(f.data), verdict, pendingFor(t, h, f.name))
	if err != nil || buf.Len() != len(f.data) {
		t.Fatalf("playback read err = %v, %d of %d bytes: want the whole file, padded", err, buf.Len(), len(f.data))
	}
	zeros := 0
	for i, b := range buf.Bytes() {
		if b == f.data[i] {
			continue
		}
		if b != 0 {
			t.Fatalf("byte %d is %#x, file has %#x: neither the file's nor padding", i, b, f.data[i])
		}
		zeros++
	}
	if zeros == 0 {
		t.Error("the read has no padding where the article is missing")
	}
	if verdict != overlay.VerdictClean {
		t.Errorf("overlay verdict %v, want clean: a partial answer decides nothing", verdict)
	}
	if pending := pendingFor(t, h, f.name); pending != 0 {
		t.Errorf("overlay holds %d dead segments after the playback read, want 0", pending)
	}
}
