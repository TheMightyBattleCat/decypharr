package usenet

// A stored message ID that cannot be sent (white space, a control character
// or a non-ASCII byte, from a record stored before NZB IDs were cleaned) is
// asked of no provider. The sweep's damage sample counts its segment as a
// dead article, as playback does, not as a fetch nobody answered.

import (
	"context"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

func TestDamageSampleCountsUnsendableMessageIDAsDead(t *testing.T) {
	config.SetConfigPath(t.TempDir())

	port := serveYencArticle(t, 500, 1)
	probe, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), time.Second)
	if err != nil {
		t.Fatalf("dial fake server: %v", err)
	}
	_ = probe.Close()

	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: port, MaxConnections: 2, Priority: 1}},
		MaxConnections: 2,
	}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	u := &Usenet{nntp: client, logger: zerolog.New(io.Discard)}

	segments := make([]SegmentRef, 8)
	for i := range segments {
		segments[i] = SegmentRef{Index: i, MessageID: "seg" + strconv.Itoa(i) + "@test"}
	}
	segments[5].MessageID = "seg 5@test"

	ctx, cancel := context.WithTimeout(ContextForVerificationRead(context.Background()), 10*time.Second)
	defer cancel()
	res := SampleFileDamage(ctx, segments, nil, u.sampleFetchBody, SampleOpts{SampleSize: len(segments)})

	if res.SegmentsUnanswered != 0 {
		t.Errorf("SegmentsUnanswered = %d, want 0: the unsendable ID is a dead article, not an unanswered fetch", res.SegmentsUnanswered)
	}
	if res.SegmentsFailed != 1 || res.SegmentsPassed != len(segments)-1 {
		t.Errorf("failed %d, passed %d; want 1 and %d", res.SegmentsFailed, res.SegmentsPassed, len(segments)-1)
	}
	if res.Verdict == VerdictClean {
		t.Errorf("verdict %q: a file with a segment no provider can serve read as clean", res.Verdict)
	}
}
