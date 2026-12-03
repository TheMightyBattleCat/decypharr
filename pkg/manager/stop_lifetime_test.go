package manager

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// Precache.Stop ends a read-ahead burst it started and waits for it: the
// burst runs against a server that never answers BODY, so before the fix it
// sat in the stalled fetch (up to the connection's 60 s idle timeout) after
// Stop had returned, and then went on to queue repair on the stopped
// instance. A read past the threshold after Stop starts no burst. Also when
// the read comes before Start: the WebDAV server is up while the manager is
// still starting its workers, and a burst on no service context would make
// Stop wait out its whole budget.
func TestPrecacheStopEndsReadAheadBurst(t *testing.T) {
	t.Run("started", func(t *testing.T) { testPrecacheStopEndsReadAheadBurst(t, true) })
	t.Run("before Start", func(t *testing.T) { testPrecacheStopEndsReadAheadBurst(t, false) })
}

func testPrecacheStopEndsReadAheadBurst(t *testing.T, started bool) {
	const (
		article = 1000
		nzbID   = "stop-burst"
		name    = "stall.mkv"
		size    = 3 * article
	)
	p2eStartClock(t)
	srv, err := newP2eServer()
	if err != nil {
		t.Fatalf("fake server: %v", err)
	}
	t.Cleanup(srv.close)

	file := storage.NZBFile{Name: name, Size: size, FileType: storage.NZBFileTypeMedia}
	for i := range 3 {
		id := p2eMsgID(name, i+1)
		data := make([]byte, article)
		srv.addArticle(&p2eArticle{id: id, data: data, body: p2eYenc(name, size, i+1, 3, int64(i*article), data)})
		srv.set(id, p2eStall)
		file.Segments = append(file.Segments, storage.NZBSegment{
			Number: i + 1, MessageID: id, Bytes: article,
			StartOffset: int64(i * article), EndOffset: int64((i+1)*article - 1),
		})
	}

	par2, _ := newTestPar2Repair(t)
	m := par2.manager
	cfg := config.Get()
	oldUsenet, oldRepair := cfg.Usenet, cfg.Repair
	enabled := true
	cfg.Repair.PrecacheReadAhead = &enabled
	cfg.Usenet = config.Usenet{
		Providers:                []config.UsenetProvider{{Host: "127.0.0.1", Port: srv.port(), MaxConnections: 2, Priority: 1}},
		MaxConnections:           2,
		ProcessingMaxConnections: 2,
		DiskBufferPath:           t.TempDir(),
	}
	t.Cleanup(func() { cfg.Usenet, cfg.Repair = oldUsenet, oldRepair })
	u, err := usenet.New()
	if err != nil {
		t.Fatalf("usenet.New: %v", err)
	}
	t.Cleanup(func() { _ = u.Close() })
	m.usenet = u
	if err := u.AddNZBForTest(&storage.NZB{ID: nzbID, Name: "Show", Files: []storage.NZBFile{file}}); err != nil {
		t.Fatalf("AddNZBForTest: %v", err)
	}

	p := NewPrecache(m)
	if started {
		// What Start links the service context to, without its poll loops.
		svc, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		context.AfterFunc(svc, p.cancel)
	}
	entry := &storage.Entry{InfoHash: nzbID, Name: "Show", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{name: {Name: name, Size: size}}}
	start := int64(size * (p.cfg().ThresholdPercent() + 1) / 100)

	p.Observe(entry, name, start, size)
	for deadline := time.Now().Add(10 * time.Second); srv.bodyStalled.Load() == 0; {
		if time.Now().After(deadline) {
			t.Fatalf("the burst never reached the stalled article (BODY %d, inflight %v)", srv.cmdBody.Load(), p.InflightHas(nzbID, name))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !p.InflightHas(nzbID, name) {
		t.Fatal("burst not in flight while its BODY is stalled")
	}

	stopped := make(chan struct{})
	go func() { p.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop still waiting 2 s after it was called: the burst did not end on cancel")
	}
	// Give a burst Stop did not wait for a moment to show itself.
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && p.InflightHas(nzbID, name); {
		time.Sleep(20 * time.Millisecond)
	}
	if p.InflightHas(nzbID, name) {
		t.Fatal("the read-ahead burst is still running 1 s after Stop returned")
	}

	// After Stop, a read past the threshold starts nothing.
	p.untrigger(nzbID + ":" + name)
	bodies := srv.cmdBody.Load()
	p.Observe(entry, name, start, size)
	time.Sleep(300 * time.Millisecond)
	if p.InflightHas(nzbID, name) || srv.cmdBody.Load() != bodies {
		t.Fatalf("a read after Stop started a burst (inflight %v, BODY %d → %d)", p.InflightHas(nzbID, name), bodies, srv.cmdBody.Load())
	}
}

// streamedRetryFixture is a Manager whose repairStreamedFailure gets a
// retryable outcome on every attempt: the file is streamed, its overlay
// verdict is Failed (so policy wants a re-grab) and the test holds the
// entry's re-grab claim. Attempts are counted from the log line each writes.
type streamedRetryFixture struct {
	m       *Manager
	cancel  context.CancelFunc
	logs    *syncBuf
	release func()
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) attempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Count(s.b.String(), "Streamed file has damage past the pad caps")
}

func newStreamedRetryFixture(t *testing.T) *streamedRetryFixture {
	t.Helper()
	const (
		nzbID = "h"
		file  = "e.rar"
	)
	_, repair := newTestPar2Repair(t)
	m := repair.manager
	m.par2Repair = nil
	m.activeStreams = xsync.NewMap[string, *ActiveStream]()
	logs := &syncBuf{}
	m.logger = zerolog.New(logs)
	var cancel context.CancelFunc
	m.ctx, cancel = context.WithCancel(context.Background())
	t.Cleanup(cancel)

	store, err := overlay.NewStore(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatalf("overlay.NewStore: %v", err)
	}
	m.usenet = usenet.NewWithOverlayForTest(store)
	store.Decide(nzbID, file, 0, "dead@x", 1000, 10_000, 10)
	if v := m.usenet.OverlayVerdict(nzbID, file); v != overlay.VerdictFailed {
		t.Fatalf("setup: overlay verdict %v, want failed", v)
	}

	e := &storage.Entry{InfoHash: nzbID, Name: "Show", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{file: {Name: file, InfoHash: nzbID, Size: 10_000, AddedOn: time.Now()}}}
	if err := m.storage.AddOrUpdate(e); err != nil {
		t.Fatalf("store entry: %v", err)
	}
	m.TrackStream(e, file, "DFS")

	release, ok := repair.handlers.TryAcquireRegrab(nzbID)
	if !ok {
		t.Fatal("setup: re-grab claim not acquired")
	}
	t.Cleanup(release)

	cfg := config.Get()
	old := cfg.Repair
	cfg.Repair.Enabled, cfg.Repair.AutoRepair, cfg.Repair.RepairOnPlaybackFailure = true, true, true
	t.Cleanup(func() { cfg.Repair = old })
	return &streamedRetryFixture{m: m, cancel: cancel, logs: logs, release: release}
}

// A stop during the wait between attempts ends repairStreamedFailure at
// once, with no further attempt. Before the fix the wait was a time.Sleep
// nothing interrupted, and each attempt ran on context.Background().
func TestRepairStreamedFailureEndsOnStop(t *testing.T) {
	f := newStreamedRetryFixture(t)
	oldEvery, oldFor := streamedFailureRetryEvery, streamedFailureRetryFor
	streamedFailureRetryEvery, streamedFailureRetryFor = time.Hour, 2*time.Hour
	t.Cleanup(func() { streamedFailureRetryEvery, streamedFailureRetryFor = oldEvery, oldFor })

	done := make(chan struct{})
	go func() { f.m.repairStreamedFailure("h", "Show", "e.rar"); close(done) }()
	for deadline := time.Now().Add(5 * time.Second); f.logs.attempts() == 0; {
		if time.Now().After(deadline) {
			t.Fatal("first attempt never logged")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-done:
		t.Fatalf("returned after the first attempt without waiting; logs: %s", f.logs.b.String())
	case <-time.After(100 * time.Millisecond):
	}

	f.cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("repairStreamedFailure still waiting 1 s after the stop")
	}
	if n := f.logs.attempts(); n != 1 {
		t.Fatalf("%d attempts, want 1: the stop must end the loop without another", n)
	}
}

// Started after the stop, repairStreamedFailure makes no attempt at all.
// The control: with the context live the same call makes its attempt.
func TestRepairStreamedFailureNoAttemptAfterStop(t *testing.T) {
	f := newStreamedRetryFixture(t)
	oldFor := streamedFailureRetryFor
	streamedFailureRetryFor = 0 // one attempt, then the deadline has passed
	t.Cleanup(func() { streamedFailureRetryFor = oldFor })

	f.m.repairStreamedFailure("h", "Show", "e.rar")
	if n := f.logs.attempts(); n != 1 {
		t.Fatalf("control: %d attempts with the context live, want 1", n)
	}

	f.cancel()
	f.m.repairStreamedFailure("h", "Show", "e.rar")
	if n := f.logs.attempts(); n != 1 {
		t.Fatalf("%d attempts in all, want 1: a call after the stop must make none", n)
	}
}
