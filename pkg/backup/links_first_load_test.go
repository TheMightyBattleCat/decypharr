package backup

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
)

// gatedArr holds the first links check inside its walk until the test
// releases it.
type gatedArr struct {
	fakeArr
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (f *gatedArr) RootFolders(ctx context.Context) ([]arr.RootFolder, error) {
	if f.calls.Add(1) == 1 {
		close(f.entered)
		<-f.release
	}
	return f.fakeArr.RootFolders(ctx)
}

func gatedLinkService(t *testing.T) (*BackupService, *gatedArr, *linkEnv) {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	e := newLinkEnv(t)
	fa, src := e.arrSrc()
	ga := &gatedArr{fakeArr: *fa, entered: make(chan struct{}), release: make(chan struct{})}
	src.Client = ga
	svc := NewService(Deps{
		Config: func() config.Backup { return config.Backup{} },
		FS:     e.fs, Lookup: e.lk, MountRoot: func() string { return e.mount },
		Arrs:       func() []ArrSource { return []ArrSource{src} },
		ExtraRoots: func() []string { return []string{e.movies, e.unused, e.tv + "/"} },
	})
	return svc, ga, e
}

type listResult struct {
	page LinksPage
	err  error
}

func listAsync(ctx context.Context, svc *BackupService, state LinkState) <-chan listResult {
	ch := make(chan listResult, 1)
	go func() {
		p, err := svc.ListLinks(ctx, LinksQuery{State: state})
		ch <- listResult{p, err}
	}()
	return ch
}

// startTwoReads starts a read that runs the first check, then a second one
// while that check is still held.
func startTwoReads(t *testing.T, svc *BackupService, ga *gatedArr) (first, second <-chan listResult) {
	t.Helper()
	first = listAsync(context.Background(), svc, LinkTargetGone)
	<-ga.entered
	second = listAsync(context.Background(), svc, LinkEntryGone)
	select {
	case r := <-second:
		close(ga.release)
		<-first
		t.Fatalf("the second read answered while the first check ran: total %d, err %v", r.page.Total, r.err)
	case <-time.After(200 * time.Millisecond):
	}
	return first, second
}

// The Links page reads two states at once. On a fresh start both answer from
// the one check the first read started.
func TestParallelLinkReadsShareTheFirstCheck(t *testing.T) {
	svc, ga, _ := gatedLinkService(t)
	first, second := startTwoReads(t, svc, ga)
	close(ga.release)
	for _, c := range []struct {
		ch    <-chan listResult
		state LinkState
		total int
	}{{first, LinkTargetGone, 1}, {second, LinkEntryGone, 2}} {
		r := <-c.ch
		if r.err != nil || r.page.Total != c.total {
			t.Errorf("%s: total %d, err %v; want %d, nil", c.state, r.page.Total, r.err, c.total)
		}
	}
	st, err := svc.LinksStatus(context.Background())
	if err != nil || len(st.Trend) != 1 {
		t.Errorf("checks recorded = %d, %v; want 1", len(st.Trend), err)
	}
}

// A read waiting on a check that fails runs its own and reports that error.
func TestParallelLinkReadsWhenTheFirstCheckFails(t *testing.T) {
	svc, ga, e := gatedLinkService(t)
	closed := true
	svc.deps.Lookup = closableLookup{fakeLookup: e.lk, closed: &closed}
	first, second := startTwoReads(t, svc, ga)
	close(ga.release)
	for _, ch := range []<-chan listResult{first, second} {
		if r := <-ch; !errors.Is(r.err, ErrDatabaseUnreadable) {
			t.Errorf("err = %v; want database not readable", r.err)
		}
	}
}

// A waiting read gives up with its request.
func TestWaitingLinkReadStopsWithItsRequest(t *testing.T) {
	svc, ga, _ := gatedLinkService(t)
	first := listAsync(context.Background(), svc, LinkTargetGone)
	<-ga.entered
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := svc.ListLinks(ctx, LinksQuery{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v; want the request's deadline", err)
	}
	close(ga.release)
	if r := <-first; r.err != nil {
		t.Errorf("first read: %v", r.err)
	}
}

// Asking for a second check while one runs is still refused as busy, but says
// that it is a link check that is running.
func TestSecondLinkCheckSaysALinkCheckIsRunning(t *testing.T) {
	svc, ga, _ := gatedLinkService(t)
	first := listAsync(context.Background(), svc, LinkTargetGone)
	<-ga.entered
	_, err := svc.LinksCheck(context.Background())
	if !errors.Is(err, ErrBusy) || !strings.Contains(err.Error(), "link check is already running") {
		t.Errorf("err = %v; want a busy error naming the link check", err)
	}
	close(ga.release)
	<-first
}
