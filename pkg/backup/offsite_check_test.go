package backup

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// remoteCheckEnv is offsiteEnv with the remote already holding this
// repository, and the local files the copy holds.
func remoteCheckEnv(t *testing.T) (*testEnv, *fakeRclone, []string, []string) {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	e, f := offsiteEnv(t)
	mine, err := os.ReadFile(filepath.Join(e.repo.Dir(), "repo.json"))
	if err != nil {
		t.Fatal(err)
	}
	f.repoJSON = mine
	blobs, snaps, _, err := e.repo.offsiteFiles(context.Background())
	if err != nil || len(blobs) < 2 || len(snaps) != 1 {
		t.Fatalf("files: %v %v %v", blobs, snaps, err)
	}
	return e, f, blobs, snaps
}

// runUpload starts an upload the way the page does and waits for it, and
// for any remote check after it, to end.
func runUpload(t *testing.T, e *testEnv) {
	t.Helper()
	if err := e.svc.StartUpload(); err != nil {
		t.Fatal(err)
	}
	waitOffsiteIdle(t, e)
}

func waitOffsiteIdle(t *testing.T, e *testEnv) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.svc.offMu.Lock()
		running := e.svc.offRunning
		e.svc.offMu.Unlock()
		if !running {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the off-box copy never finished")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// reuploadArgs returns the arguments of the copy whose list is exactly
// files, or nil.
func (f *fakeRclone) reuploadArgs(files ...string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, l := range f.copied {
		if slices.Equal(l, files) {
			return f.copyArgs[i]
		}
	}
	return nil
}

func (f *fakeRclone) checks(mode string) [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.checkLists[mode]
}

func offsiteCheckStatus(t *testing.T, e *testEnv) *OffsiteCheck {
	t.Helper()
	st, err := e.svc.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Offsite == nil || st.Offsite.Check == nil {
		t.Fatalf("the Backups page shows no remote check: %+v", st.Offsite)
	}
	return st.Offsite.Check
}

// A blob truncated in place on the remote differs in size: the check finds
// it and uploads it again over the damaged copy.
func TestOffsiteCheckUploadsARemoteBlobTruncatedInPlaceAgain(t *testing.T) {
	e, f, blobs, snaps := remoteCheckEnv(t)
	victim := blobs[len(blobs)/2]
	f.checkBad = map[string][]string{"--size-only": {victim}}
	runUpload(t, e)

	sized := f.checks("--size-only")
	if len(sized) != 1 || !slices.Equal(sized[0], append(append([]string{}, blobs...), snaps...)) {
		t.Fatalf("the size check should cover every blob and manifest once: %v", sized)
	}
	if dl := f.checks("--download"); len(dl) != 1 || slices.Contains(dl[0], victim) || len(dl[0]) != len(blobs)-1 {
		t.Fatalf("the download sample should be the other blobs: %v", dl)
	}
	args := f.reuploadArgs(victim)
	if args == nil {
		t.Fatalf("the damaged blob was not uploaded again: %v", f.copied)
	}
	if !slices.Contains(args, "--ignore-times") || slices.Contains(args, "--ignore-existing") {
		t.Fatalf("the upload again must overwrite the remote copy: %v", args)
	}
	verbs := f.verbs()
	if verbs[len(verbs)-1] != "copy" || !slices.Contains(verbs, "check") {
		t.Fatalf("calls %v: the upload again comes after the checks", verbs)
	}

	c := offsiteCheckStatus(t, e)
	if !c.OK || c.Damaged != 1 || c.Reuploaded != 1 || c.Files != len(blobs)+1 ||
		c.Sampled != len(blobs)-1 || c.SampledBytes == 0 || c.Remote != "bk:decypharr" || c.At.IsZero() {
		t.Fatalf("check on the page: %+v", c)
	}
	if len(c.Problems) != 1 || !strings.Contains(c.Problems[0], victim) {
		t.Fatalf("the page should name the damaged file: %v", c.Problems)
	}
	if b, err := os.ReadFile(filepath.Join(e.repo.Dir(), "index", offsiteCheckFile)); err != nil || !strings.Contains(strings.Join(strings.Fields(string(b)), ""), `"reuploaded":1`) {
		t.Fatalf("the check result is not kept: %v %s", err, b)
	}
}

// Bytes damaged in place keep the size; only the downloaded sample finds
// them, and the upload again must not skip a file of the same size.
func TestOffsiteCheckSampleFindsSameSizeDamage(t *testing.T) {
	e, f, blobs, _ := remoteCheckEnv(t)
	victim := blobs[0]
	f.checkBad = map[string][]string{"--download": {victim}}
	runUpload(t, e)
	args := f.reuploadArgs(victim)
	if args == nil || !slices.Contains(args, "--ignore-times") || slices.Contains(args, "--ignore-existing") {
		t.Fatalf("same-size damage not uploaded again over the remote copy: %v (copies %v)", args, f.copied)
	}
	if c := offsiteCheckStatus(t, e); !c.OK || c.Damaged != 1 || c.Reuploaded != 1 {
		t.Fatalf("check on the page: %+v", c)
	}
}

// When the local file is the damaged side, it must not replace the remote
// copy: the check fails and names it.
func TestOffsiteCheckNeverUploadsADamagedLocalFile(t *testing.T) {
	e, f, blobs, snaps := remoteCheckEnv(t)
	victim := blobs[0]
	p := filepath.Join(e.repo.Dir(), filepath.FromSlash(victim))
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, make([]byte, fi.Size()), 0o600); err != nil {
		t.Fatal(err)
	}
	// The manifest differs too, and is intact locally.
	f.checkBad = map[string][]string{"--size-only": {victim, snaps[0]}}
	runUpload(t, e)

	f.mu.Lock()
	for i, l := range f.copied {
		// The upload's own copy never overwrites (--ignore-existing).
		if slices.Contains(l, victim) && !slices.Contains(f.copyArgs[i], "--ignore-existing") {
			f.mu.Unlock()
			t.Fatalf("a damaged local blob was uploaded over the remote one: %v", f.copied)
		}
	}
	f.mu.Unlock()
	if f.reuploadArgs(snaps[0]) == nil {
		t.Fatalf("the intact manifest should still go again: %v", f.copied)
	}
	c := offsiteCheckStatus(t, e)
	if c.OK || c.Damaged != 2 || c.Reuploaded != 1 || !strings.Contains(c.Error, "damaged in the local backup folder") {
		t.Fatalf("check on the page: %+v", c)
	}
	found := false
	for _, pr := range c.Problems {
		found = found || (strings.Contains(pr, victim) && strings.Contains(pr, "not uploaded"))
	}
	if !found {
		t.Fatalf("the page should name the local damage: %v", c.Problems)
	}
	failed := false
	for _, ev := range e.events() {
		failed = failed || ev == config.EventBackupFailed
	}
	if !failed {
		t.Fatal("a failed remote check should send a failure notice")
	}
}

// A file rclone could not compare (a download that failed) is not known to
// be damaged: it is not uploaded again, but the check fails and names it.
func TestOffsiteCheckDoesNotUploadAFileItCouldNotCompare(t *testing.T) {
	e, f, blobs, _ := remoteCheckEnv(t)
	victim := blobs[0]
	f.checkErr = map[string][]string{"--download": {victim}}
	runUpload(t, e)
	f.mu.Lock()
	for i, l := range f.copied {
		if slices.Contains(l, victim) && !slices.Contains(f.copyArgs[i], "--ignore-existing") {
			f.mu.Unlock()
			t.Fatalf("a file that could not be compared was uploaded over the remote one: %v", f.copied)
		}
	}
	f.mu.Unlock()
	c := offsiteCheckStatus(t, e)
	if c.OK || c.Damaged != 0 || c.Reuploaded != 0 || !strings.Contains(c.Error, "could not compare") {
		t.Fatalf("check on the page: %+v", c)
	}
	if len(c.Problems) != 1 || !strings.Contains(c.Problems[0], victim) {
		t.Fatalf("the page should name the file: %v", c.Problems)
	}
}

// The sample stops at offsiteSampleBytes, but always holds one blob.
func TestOffsiteCheckSampleIsBoundedInBytes(t *testing.T) {
	e, f, blobs, _ := remoteCheckEnv(t)
	old := offsiteSampleBytes
	t.Cleanup(func() { offsiteSampleBytes = old })

	var total int64
	for _, b := range blobs {
		fi, err := os.Stat(filepath.Join(e.repo.Dir(), filepath.FromSlash(b)))
		if err != nil {
			t.Fatal(err)
		}
		total += fi.Size()
	}
	offsiteSampleBytes = 1
	c := e.svc.checkRemoteOnce(context.Background())
	if c == nil || !c.OK || c.Sampled != 1 {
		t.Fatalf("a tiny bound still downloads one blob: %+v", c)
	}
	offsiteSampleBytes = total / 2
	c = e.svc.checkRemoteOnce(context.Background())
	if c == nil || !c.OK || c.Sampled == 0 || c.Sampled >= len(blobs) || c.SampledBytes > total/2 {
		t.Fatalf("sample over the bound (%d of %d bytes): %+v", c.SampledBytes, total/2, c)
	}
	dl := f.checks("--download")
	if len(dl) != 2 || len(dl[0]) != 1 || len(dl[1]) != c.Sampled {
		t.Fatalf("download lists: %v", dl)
	}
}

// The remote is checked after an upload when the local check asked for it
// or the last remote check is a week old; an upload that failed keeps the
// request for the next one.
func TestOffsiteRemoteCheckRunsWeeklyAndAfterTheLocalCheck(t *testing.T) {
	e, f, _, _ := remoteCheckEnv(t)
	sized := func() int { return len(f.checks("--size-only")) }

	runUpload(t, e)
	if sized() != 1 {
		t.Fatalf("never checked: the first upload checks, got %d", sized())
	}
	runUpload(t, e)
	if sized() != 1 {
		t.Fatalf("checked again within the week: %d", sized())
	}
	e.advance(offsiteCheckEvery)
	runUpload(t, e)
	if sized() != 2 {
		t.Fatalf("a week later the upload should check: %d", sized())
	}

	// The local check asks for one; a failed upload keeps the request.
	f.mu.Lock()
	f.failVerbs = map[string]bool{"copy": true}
	f.mu.Unlock()
	e.svc.fireCheck()
	waitOffsiteIdle(t, e)
	if sized() != 2 {
		t.Fatalf("checked a remote the upload failed on: %d", sized())
	}
	f.mu.Lock()
	f.failVerbs = nil
	f.mu.Unlock()
	runUpload(t, e)
	if sized() != 3 {
		t.Fatalf("the local check's request was lost: %d", sized())
	}
	runUpload(t, e)
	if sized() != 3 {
		t.Fatalf("the request should be used up: %d", sized())
	}
}
