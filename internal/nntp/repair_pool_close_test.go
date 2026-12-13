package nntp

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// A BatchStat whose chunks are still queued when the client closes returns
// at once with the closed-pool error on every unanswered article, though the
// caller's context is still live, and leaves no goroutine behind. Before,
// Stop dropped the queued chunks without answering them, so the call ran on
// until its caller's context ended and its wait goroutine stayed for good.
func TestBatchStatQueuedAtCloseReturnsAtOnce(t *testing.T) {
	s := startFakeNNTP(t, 0)
	p := config.UsenetProvider{Host: "127.0.0.1", Port: s.port(), Priority: 1, MaxConnections: 4}
	c := &Client{pools: map[string]*ProviderPool{}, providers: []config.UsenetProvider{p}, logger: zerolog.Nop()}
	c.pools[p.Host] = &ProviderPool{slots: make(chan struct{}, p.MaxConnections), max: p.MaxConnections, config: p}
	// Over its hard quota: no worker takes a chunk, so they all stay queued.
	c.bw = quotaTracker(p.Host, 100, 100, 10)
	c.statHomes = c.statHomePools()
	c.repairPool = c.newRepairPool(100)

	before := countBatchStatGoroutines()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type out struct {
		res *BatchStatResult
		err error
	}
	done := make(chan out, 1)
	go func() {
		res, err := c.BatchStatComplete(ctx, ids("closing", 32))
		done <- out{res, err}
	}()
	time.Sleep(200 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("BatchStat returned before Close although no worker could take its chunks")
	default:
	}
	_ = c.Close()

	var got out
	select {
	case got = <-done:
	case <-time.After(3 * time.Second):
		t.Errorf("BatchStat with a live context still running 3 s after Close")
		cancel()
		got = <-done
	}
	deadline := time.Now().Add(2 * time.Second)
	for countBatchStatGoroutines() > before && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if left := countBatchStatGoroutines() - before; left > 0 {
		t.Errorf("%d goroutine(s) left in batchStat after the call returned and the client closed", left)
	}
	if t.Failed() {
		return
	}
	if got.res == nil {
		t.Fatalf("BatchStat after Close: no result, err %v", got.err)
	}
	if got.res.FoundCount != 0 || len(got.res.Results) != 32 {
		t.Fatalf("result: found %d, %d results; want 0 found, 32 results", got.res.FoundCount, len(got.res.Results))
	}
	for _, r := range got.res.Results {
		if !errors.Is(r.Error, errRepairPoolClosed) {
			t.Fatalf("%s: err = %v, want errRepairPoolClosed", r.MessageID, r.Error)
		}
	}
	if s.stats.Load() != 0 {
		t.Fatalf("provider over its hard quota served %d STATs", s.stats.Load())
	}
}

// A task still queued when the pool stops is answered once with
// errRepairPoolClosed; a Submit after Stop is refused and not answered.
func TestRepairPoolStopAnswersQueuedTasks(t *testing.T) {
	p := &RepairPool{tasks: make(chan repairTask, 4), quit: make(chan struct{})} // no workers
	var errs []error
	record := func(_ []StatResult, err error) { errs = append(errs, err) }
	for range 3 {
		if err := p.Submit(context.Background(), []string{"a@test"}, nil, record); err != nil {
			t.Fatalf("Submit before Stop: %v", err)
		}
	}
	p.Stop()
	if len(errs) != 3 {
		t.Fatalf("done ran %d times for 3 queued tasks, want 3", len(errs))
	}
	for _, err := range errs {
		if !errors.Is(err, errRepairPoolClosed) {
			t.Fatalf("queued task answered with %v, want errRepairPoolClosed", err)
		}
	}
	if err := p.Submit(context.Background(), []string{"b@test"}, nil, record); !errors.Is(err, errRepairPoolClosed) {
		t.Fatalf("Submit after Stop: %v, want errRepairPoolClosed", err)
	}
	p.Stop()
	if len(errs) != 3 {
		t.Fatalf("done ran %d times, want 3 (refused Submit and second Stop answer nothing)", len(errs))
	}
}

// countBatchStatGoroutines counts goroutines running a closure of batchStat
// (its wait for the chunks' answers).
func countBatchStatGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "batchStat.func") {
			count++
		}
	}
	return count
}
