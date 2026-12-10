package manager

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A partial answer reaches every probe registered for the file when it
// happens, each time it happens, and a probe that registers later does not
// start with it: unlike a dead segment it is no fact about the file.
func TestDeadSignalHubForwardsPartialAnswersToCurrentProbesOnly(t *testing.T) {
	const hash, name = "partial-hub", "f.mkv"
	a, b := NewDeadSegmentSignal(), NewDeadSegmentSignal()
	registerDeadSignal(hash, name, a)
	defer unregisterDeadSignal(hash, name, a)

	DeadSignalForVerificationRead(hash, name).TripPartial()
	if !a.PartialSeen() {
		t.Fatal("a probe registered when the partial answer came did not see it")
	}

	registerDeadSignal(hash, name, b)
	defer unregisterDeadSignal(hash, name, b)
	if b.PartialSeen() {
		t.Fatal("a probe registered after the partial answer started with it")
	}
	DeadSignalForVerificationRead(hash, name).TripPartial()
	if !b.PartialSeen() {
		t.Fatal("a second partial answer did not reach the probe registered since the first")
	}
	if a.Detected() || b.Detected() {
		t.Fatal("a partial answer tripped the dead-segment latch")
	}
}

// importGateLogs gives d a debug logger and returns what it wrote.
func importGateLogs(d *Downloader) *bytes.Buffer {
	var logs bytes.Buffer
	d.logger = zerolog.New(&logs).Level(zerolog.DebugLevel)
	return &logs
}

func fastImportBackoffs(t *testing.T) {
	t.Helper()
	saved := ffprobeImportRetryBackoffs
	ffprobeImportRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { ffprobeImportRetryBackoffs = saved })
}

// A read that failed because a news server gave no answer for part of the
// file (the reader trips the probe's partial latch) is admitted unverified
// after the first pass: no back-off, no further passes.
func TestVerifyImportFile_PartialAnswerAdmitsAtOnce(t *testing.T) {
	fastImportBackoffs(t)
	const hash, name = "partial-answer", "f.mkv"
	f, runs := failingFFProbe(t, outageStderr, 1000)
	// The reader serving the probe's read gets a partial answer: it trips
	// the signal the WebDAV handler hands it for this file.
	f.mintToken = func(infoHash, file string, _ time.Duration) (string, func()) {
		DeadSignalForVerificationRead(infoHash, file).TripPartial()
		return "tok", func() {}
	}
	d := &Downloader{}
	logs := importGateLogs(d)

	ok, conclusive, reason := d.verifyImportFile(t.Context(), f, &storage.Entry{Name: "E"}, name, hash,
		expectedRuntime{Seconds: 3600, Bytes: 4 << 30})
	if !ok || conclusive || reason != "" {
		t.Fatalf("got ok=%v conclusive=%v reason=%q, want admitted but unverified", ok, conclusive, reason)
	}
	if got := runs(); got != 2 {
		t.Fatalf("ffprobe ran %d times, want one pass (a read and its retry) and no more", got)
	}
	if strings.Contains(logs.String(), "retrying before admitting") {
		t.Fatalf("the gate backed off for a partial answer:\n%s", logs)
	}
	if !strings.Contains(logs.String(), "no answer from a news server") {
		t.Fatalf("no line says why the file was admitted at once:\n%s", logs)
	}
}

// A read that failed with no partial answer seen keeps the back-off, and the
// message says the read failed, not that it timed out.
func TestVerifyImportFile_ReadFailureSaysReadFailed(t *testing.T) {
	fastImportBackoffs(t)
	f, runs := failingFFProbe(t, outageStderr, 1000)
	d := &Downloader{}
	logs := importGateLogs(d)

	ok, conclusive, _ := d.verifyImportFile(t.Context(), f, &storage.Entry{Name: "E"}, "f.mkv", "read-failed",
		expectedRuntime{Seconds: 3600, Bytes: 4 << 30})
	if !ok || conclusive {
		t.Fatalf("got ok=%v conclusive=%v, want admitted but unverified", ok, conclusive)
	}
	if want := 2 * (1 + ffprobeImportInconclusiveRetries); runs() != want {
		t.Fatalf("ffprobe ran %d times, want %d (every pass backed off and retried)", runs(), want)
	}
	if n := strings.Count(logs.String(), "verification inconclusive (read failed); retrying"); n != ffprobeImportInconclusiveRetries {
		t.Fatalf("%d retry line(s) say \"read failed\", want %d:\n%s", n, ffprobeImportInconclusiveRetries, logs)
	}
	if strings.Contains(logs.String(), "cold-read timeout") {
		t.Fatalf("a failed read was reported as a timeout:\n%s", logs)
	}
}

// A probe that ran out of time is still backed off and retried, and the
// message still says "cold-read timeout".
func TestVerifyImportFile_TimeoutBacksOffAsColdReadTimeout(t *testing.T) {
	fastImportBackoffs(t)
	dir := t.TempDir()
	counter := filepath.Join(dir, "count")
	script := "#!/bin/sh\n" +
		"n=$(cat " + counter + " 2>/dev/null || echo 0)\n" +
		"echo $((n+1)) > " + counter + "\n" +
		"exec sleep 10\n"
	bin := filepath.Join(dir, "ffprobe")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	f := &ffprobeChecker{binPath: bin, timeout: 200 * time.Millisecond, baseURL: "http://127.0.0.1:1/", logger: zerolog.Nop()}
	d := &Downloader{}
	logs := importGateLogs(d)

	ok, conclusive, _ := d.verifyImportFile(t.Context(), f, &storage.Entry{Name: "E"}, "f.mkv", "timeout",
		expectedRuntime{Seconds: 3600, Bytes: 1 << 20})
	if !ok || conclusive {
		t.Fatalf("got ok=%v conclusive=%v, want admitted but unverified", ok, conclusive)
	}
	b, _ := os.ReadFile(counter)
	if got, want := strings.TrimSpace(string(b)), strconv.Itoa(1+ffprobeImportInconclusiveRetries); got != want {
		t.Fatalf("ffprobe ran %s times, want %s (1 + %d retries)", got, want, ffprobeImportInconclusiveRetries)
	}
	if n := strings.Count(logs.String(), "verification inconclusive (cold-read timeout); retrying"); n != ffprobeImportInconclusiveRetries {
		t.Fatalf("%d retry line(s) say \"cold-read timeout\", want %d:\n%s", n, ffprobeImportInconclusiveRetries, logs)
	}
}
