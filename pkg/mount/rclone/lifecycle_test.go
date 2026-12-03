//go:build !windows

package rclone

// rcd's lifecycle: relaunch after it dies, a mount that survives one failed
// health check, a remount when rcd loses the mount, and a shutdown that
// unmounts through rcd before it stops it. Uses the fake rcd and RC server
// from manager_test.go.

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func (rc *fakeRC) servedCount(cmd string) int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	n := 0
	for _, c := range rc.served {
		if c == cmd {
			n++
		}
	}
	return n
}

func (e *fakeRcloneEnv) hasLine(prefix string, pid int) bool {
	for _, l := range e.lines() {
		if l == prefix+" "+strconv.Itoa(pid) {
			return true
		}
	}
	return false
}

// TestRcloneRelaunchedAfterItDies: rcd is killed (OOM killer, crash). A new
// rcd is launched and mounted within a bounded time, once.
func TestRcloneRelaunchedAfterItDies(t *testing.T) {
	e := newFakeRcloneEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	m := e.start(t, ctx)
	_ = syscall.Kill(e.pids()[0], syscall.SIGKILL)
	if !waitFor(5*time.Second, func() bool { e.rc.mu.Lock(); defer e.rc.mu.Unlock(); return e.rc.dead }) {
		t.Fatal("rc endpoint not dead after the kill")
	}
	m.performMountHealthCheck() // the 30 s ticker's call

	recovered := waitFor(12*time.Second, func() bool {
		return len(e.pids()) == 2 && e.rc.servedCount("mount/mount") == 2 && m.IsMounted()
	})
	if !recovered {
		t.Fatalf("no relaunch and remount within 12 s: launches %d, IsMounted %v, rc %s", len(e.pids()), m.IsMounted(), e.rc.summary())
	}
	if err := m.Refresh([]string{"__all__"}); err != nil {
		t.Errorf("Refresh after the relaunch: %v", err)
	}
	// Later checks find it healthy: no further launch or mount.
	m.performMountHealthCheck()
	m.performMountHealthCheck()
	time.Sleep(time.Second)
	if n := len(e.pids()); n != 2 {
		t.Errorf("%d rcd launches, want 2", n)
	}
	if n := e.rc.count("mount/mount"); n != 2 {
		t.Errorf("%d mount/mount requests, want 2", n)
	}
}

// TestRcloneOneFailedHealthCheckKeepsMount: one failed check (a WebDAV
// hiccup) changes nothing: the mount is still known, refreshes work, and
// Stop unmounts through rcd.
func TestRcloneOneFailedHealthCheckKeepsMount(t *testing.T) {
	e := newFakeRcloneEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	m := e.start(t, ctx)

	// Both the old and the new check command fail for this one check.
	e.rc.set(func(rc *fakeRC) {
		rc.fail["operations/list"] = http.StatusBadRequest
		rc.fail["mount/listmounts"] = http.StatusBadRequest
	})
	m.performMountHealthCheck()
	e.rc.set(func(rc *fakeRC) { clear(rc.fail) })
	time.Sleep(1500 * time.Millisecond) // past any recovery started by the failure
	m.performMountHealthCheck()         // the next tick: healthy again

	if !m.IsMounted() {
		t.Error("one failed health check left the mount marked as gone")
	}
	if err := m.Refresh([]string{"__all__"}); err != nil {
		t.Errorf("Refresh after one failed check: %v", err)
	}
	if n := e.rc.count("mount/mount"); n != 1 {
		t.Errorf("%d mount/mount requests, want 1 (no remount for one failure)", n)
	}
	if n := e.rc.count("mount/unmount"); n != 0 {
		t.Errorf("%d mount/unmount requests before Stop, want 0", n)
	}
	if err := m.Stop(); err != nil {
		t.Errorf("Stop: %v", err)
	}
	if n := e.rc.servedCount("mount/unmount"); n != 1 {
		t.Errorf("Stop: %d mount/unmount answered, want 1; rc %s", n, e.rc.summary())
	}
}

// TestRcloneRCErrorsAloneNeverUnmount: rcd stops answering RC requests for
// several checks while the mount point still answers. Nothing is unmounted,
// by rcd or by force, and the mount is still known.
func TestRcloneRCErrorsAloneNeverUnmount(t *testing.T) {
	e := newFakeRcloneEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	m := e.start(t, ctx)

	e.rc.set(func(rc *fakeRC) {
		rc.fail["operations/list"] = http.StatusBadRequest
		rc.fail["mount/listmounts"] = http.StatusBadRequest
	})
	for range 3 {
		m.performMountHealthCheck()
	}
	time.Sleep(1500 * time.Millisecond) // past any recovery started by the failures
	e.rc.set(func(rc *fakeRC) { clear(rc.fail) })

	if n := e.rc.count("mount/unmount"); n != 0 {
		t.Errorf("%d mount/unmount requests after RC errors alone, want 0", n)
	}
	if got := strings.TrimSpace(readFile(e.umntLog)); got != "" {
		t.Errorf("force unmount ran: %q", got)
	}
	if !m.IsMounted() {
		t.Error("RC errors alone marked the mount as gone")
	}
	if err := m.Refresh([]string{"__all__"}); err != nil {
		t.Errorf("Refresh: %v", err)
	}
	if n := e.rc.count("mount/mount"); n != 1 {
		t.Errorf("%d mount/mount requests, want 1", n)
	}
}

// TestRcloneRemountsWhenRcdLosesTheMount: rcd keeps running but no longer
// lists the mount. Two failed checks in a row mount it again through the
// same rcd.
func TestRcloneRemountsWhenRcdLosesTheMount(t *testing.T) {
	e := newFakeRcloneEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	m := e.start(t, ctx)

	e.rc.set(func(rc *fakeRC) { clear(rc.mounts) })
	m.performMountHealthCheck()
	if n := e.rc.count("mount/mount"); n != 1 {
		t.Fatalf("remounted after one failed check: %d mount/mount", n)
	}
	m.performMountHealthCheck()
	if n := e.rc.servedCount("mount/mount"); n != 2 {
		t.Fatalf("%d mount/mount answered after two failed checks, want 2; rc %s", n, e.rc.summary())
	}
	e.rc.mu.Lock()
	listed := e.rc.mounts[e.mnt]
	e.rc.mu.Unlock()
	if !listed || !m.IsMounted() {
		t.Errorf("after the remount: rcd lists the mount %v, IsMounted %v", listed, m.IsMounted())
	}
	if n := len(e.pids()); n != 1 {
		t.Errorf("%d rcd launches, want 1", n)
	}
	if err := m.Refresh([]string{"__all__"}); err != nil {
		t.Errorf("Refresh after the remount: %v", err)
	}
}

// TestRcloneShutdownOrder: main cancels the service context Start was given,
// then stops the manager. rcd must still be running to unmount, then get
// SIGINT, and nothing relaunches it.
func TestRcloneShutdownOrder(t *testing.T) {
	e := newFakeRcloneEnv(t)
	wctx, wcancel := context.WithCancel(context.Background())
	defer wcancel()
	e.watch(wctx)
	svcCtx, cancelSvc := context.WithCancel(context.Background())
	m := e.start(t, svcCtx)
	pid := e.pids()[0]

	cancelSvc()
	time.Sleep(time.Second)
	if !processAlive(pid) {
		t.Fatalf("cancelling the service context ended rcd before Stop: %q", e.lines())
	}

	t0 := time.Now()
	err := m.Stop()
	took := time.Since(t0)
	if err != nil {
		t.Errorf("Stop: %v", err)
	}
	if took > time.Second {
		t.Errorf("Stop took %s, want under 1 s", took)
	}
	if n := e.rc.servedCount("mount/unmount"); n != 1 {
		t.Errorf("%d mount/unmount answered by a live rcd, want 1; rc %s", n, e.rc.summary())
	}
	if !e.hasLine("sigint", pid) {
		t.Errorf("rcd got no SIGINT: %q", e.lines())
	}
	if processAlive(pid) {
		t.Errorf("rcd %d alive after Stop", pid)
	}
	if m.serverStarted.Load() || m.IsMounted() {
		t.Errorf("after Stop: serverStarted %v, IsMounted %v", m.serverStarted.Load(), m.IsMounted())
	}
	// A health check after Stop, and the relaunch backoff, launch nothing.
	m.performMountHealthCheck()
	time.Sleep(6 * time.Second)
	if n := len(e.pids()); n != 1 {
		t.Errorf("%d rcd launches after Stop, want 1: %q", n, e.lines())
	}
}

// TestRcloneStopKillsSignalIgnoringRcd: an rcd that ignores SIGINT and
// SIGTERM is killed within Stop's bound.
func TestRcloneStopKillsSignalIgnoringRcd(t *testing.T) {
	e := newFakeRcloneEnv(t)
	if err := writeFile(e.modeFile, "ignore"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	m := e.start(t, ctx)
	pid := e.pids()[0]
	t0 := time.Now()
	err := m.Stop()
	took := time.Since(t0)
	if err != nil {
		t.Errorf("Stop: %v", err)
	}
	if processAlive(pid) || took > 12*time.Second {
		t.Errorf("Stop left rcd alive (%v) or took %s: %q", processAlive(pid), took, e.lines())
	}
	if !e.hasLine("ignored", pid) {
		t.Errorf("SIGINT not sent: %q", e.lines())
	}
}

// TestRcloneHealthCheckRace: failing health checks while readers ask whether
// the mount is up (the Stats page, the refresh after every import). Run
// with -race.
func TestRcloneHealthCheckRace(t *testing.T) {
	e := newFakeRcloneEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	m := e.start(t, ctx)
	// Old and new check commands fail, and rcd loses the mount, so checks
	// write the mount state while the readers run.
	e.rc.set(func(rc *fakeRC) {
		rc.fail["operations/list"] = http.StatusBadRequest
		clear(rc.mounts)
	})
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = m.IsMounted()
				if info := m.getMountInfo(); info != nil {
					_ = info.Mounted
					_ = info.Error
				}
			}
		}()
	}
	for range 5 {
		m.performMountHealthCheck()
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func readFile(path string) string {
	b, _ := os.ReadFile(path)
	return string(b)
}

func writeFile(path, s string) error {
	return os.WriteFile(path, []byte(strings.TrimSpace(s)), 0o644)
}
