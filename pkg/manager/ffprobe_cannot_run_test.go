package manager

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// modeFFProbe writes a fake ffprobe that behaves as the word in its mode
// file says, and logs one line per run with its first argument:
//
//	ok       "-version" and probes succeed (a healthy 1-hour video)
//	abort    the dyld line, then SIGABRT (macOS, a shared library gone)
//	exit127  glibc's loader line, exit 127
//	corrupt  "Invalid data found when processing input", exit 1
//	probeabort  "-version" succeeds, every probe aborts as "abort"
func modeFFProbe(t *testing.T, mode string) (bin string, setMode func(string), runs func() []string) {
	t.Helper()
	dir := t.TempDir()
	modeFile := filepath.Join(dir, "mode")
	logFile := filepath.Join(dir, "runs")
	setMode = func(m string) {
		if err := os.WriteFile(modeFile, []byte(m), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	setMode(mode)
	script := "#!/bin/sh\n" +
		"echo \"$1\" >> '" + logFile + "'\n" +
		"mode=$(cat '" + modeFile + "')\n" +
		"if [ \"$mode\" = probeabort ]; then\n" +
		"  if [ \"$1\" = -version ]; then echo 'ffprobe version 7.1'; exit 0; fi\n" +
		"  mode=abort\n" +
		"fi\n" +
		"case $mode in\n" +
		"abort) echo 'dyld[1]: Library not loaded: /opt/homebrew/opt/jpeg-xl/lib/libjxl.0.11.dylib' >&2; kill -ABRT $$ ;;\n" +
		"exit127) echo 'ffprobe: error while loading shared libraries: libjxl.so.0.11: cannot open shared object file: No such file or directory' >&2; exit 127 ;;\n" +
		"corrupt) echo 'episode.mkv: Invalid data found when processing input' >&2; exit 1 ;;\n" +
		"esac\n" +
		"if [ \"$1\" = -version ]; then echo 'ffprobe version 7.1'; exit 0; fi\n" +
		"cat <<'EOF'\n" + `{"format":{"duration":"3600.000000"},"streams":[{"codec_type":"video"},{"codec_type":"audio"}]}` + "\nEOF\n"
	bin = filepath.Join(dir, "ffprobe")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	runs = func() []string {
		b, _ := os.ReadFile(logFile)
		return strings.Fields(string(b))
	}
	return bin, setMode, runs
}

func modeChecker(bin string) *ffprobeChecker {
	return &ffprobeChecker{
		binPath:      bin,
		timeout:      5 * time.Second,
		baseURL:      "http://127.0.0.1:1/",
		logger:       zerolog.Nop(),
		tailIntactFn: func(context.Context, string, string, time.Duration) bool { return true },
	}
}

var cannotRunExpected = expectedRuntime{Seconds: 3600, Bytes: 4 << 30}

// A probe that died before reaching the file (killed by a signal, or exit
// 127 with the loader's message) is no verdict on the file: healthy but not
// verified, noted inconclusive, and later files skip the binary. Broken here
// rejected good imports and let the sweep delete good releases.
func TestFFProbeThatCannotRunIsInconclusive(t *testing.T) {
	for _, mode := range []string{"abort", "exit127"} {
		t.Run(mode, func(t *testing.T) {
			bin, _, runs := modeFFProbe(t, mode)
			f := modeChecker(bin)
			cause := &unverifiedCause{}
			ok, reason, conclusive, _ := f.checkConfirmed(contextWithUnverifiedCause(context.Background(), cause),
				"Some.Movie.2021", "movie.mkv", cannotRunExpected, true, nil, nil)
			if !ok || conclusive || reason != "" {
				t.Fatalf("ok=%v conclusive=%v reason=%q, want healthy and inconclusive (the probe never reached the file)", ok, conclusive, reason)
			}
			if cause.reason != unverifiedInconclusive {
				t.Errorf("cause %q, want %q", cause.reason, unverifiedInconclusive)
			}
			before := len(runs())

			// The next file of the run skips ffprobe and notes no cause, so
			// the sweep brake does not count it as a failed read.
			cause2 := &unverifiedCause{}
			ok, reason, conclusive, _ = f.checkConfirmed(contextWithUnverifiedCause(context.Background(), cause2),
				"Other.Movie.2021", "other.mkv", cannotRunExpected, true, nil, nil)
			if !ok || conclusive || reason != "" {
				t.Fatalf("second file: ok=%v conclusive=%v reason=%q, want healthy and inconclusive", ok, conclusive, reason)
			}
			if n := len(runs()); n != before {
				t.Errorf("ffprobe ran %d more time(s) for the second file, want it skipped", n-before)
			}
			if cause2.reason != "" {
				t.Errorf("second file noted cause %q, want none", cause2.reason)
			}
		})
	}
}

// A container ffprobe ran on and could not parse is still broken, and does
// not turn the checker off.
func TestFFProbeCorruptContainerStaysConclusive(t *testing.T) {
	bin, _, runs := modeFFProbe(t, "corrupt")
	f := modeChecker(bin)
	ok, reason, conclusive, _ := f.checkConfirmed(context.Background(), "Some.Movie.2021", "movie.mkv", cannotRunExpected, true, nil, nil)
	if ok || !conclusive || !strings.HasPrefix(reason, ffprobeReasonUnreadable) {
		t.Fatalf("ok=%v conclusive=%v reason=%q, want a conclusive unreadable verdict", ok, conclusive, reason)
	}
	// The next file still runs ffprobe.
	before := len(runs())
	f.check(context.Background(), "Other.Movie.2021", "other.mkv", cannotRunExpected, true, nil)
	if len(runs()) == before {
		t.Errorf("a corrupt container turned ffprobe off for the next file")
	}
}

// A binary removed after the checker was built cannot start: no verdict.
func TestFFProbeBinaryGoneIsInconclusive(t *testing.T) {
	f := modeChecker(filepath.Join(t.TempDir(), "ffprobe"))
	ok, reason, conclusive, _ := f.check(context.Background(), "Some.Movie.2021", "movie.mkv", cannotRunExpected, true, nil)
	if !ok || conclusive || reason != "" {
		t.Fatalf("ok=%v conclusive=%v reason=%q, want healthy and inconclusive", ok, conclusive, reason)
	}
}

// A binary on PATH that fails "-version" gives no checker, as a missing one
// does; a working one gives a checker.
func TestBuildFFProbeCheckerRefusesABinaryThatCannotRun(t *testing.T) {
	for _, mode := range []string{"abort", "exit127"} {
		bin, _, _ := modeFFProbe(t, mode)
		cfg := &config.Config{}
		cfg.Repair.FFProbePath = bin
		if c := buildFFProbeChecker(cfg, nil, zerolog.Nop(), time.Minute); c != nil {
			t.Errorf("%s: built a checker for a binary that cannot run", mode)
		}
	}
	bin, _, _ := modeFFProbe(t, "ok")
	cfg := &config.Config{}
	cfg.Repair.FFProbePath = bin
	if c := buildFFProbeChecker(cfg, nil, zerolog.Nop(), time.Minute); c == nil {
		t.Errorf("no checker for a working binary")
	}
}

// The import gate's checker lives for the whole process: once the binary
// runs again it is used again, checked with "-version" at most once per
// interval.
func TestFFProbeCannotRunRecheck(t *testing.T) {
	bin, setMode, runs := modeFFProbe(t, "probeabort")
	f := modeChecker(bin)
	if ok, _, conclusive, _ := f.check(context.Background(), "A", "a.mkv", cannotRunExpected, true, nil); !ok || conclusive {
		t.Fatalf("aborting probe: ok=%v conclusive=%v", ok, conclusive)
	}
	if !f.cannotRun.Load() {
		t.Fatalf("checker not marked unable to run")
	}
	setMode("ok")
	before := len(runs())
	f.check(context.Background(), "B", "b.mkv", cannotRunExpected, true, nil)
	if n := len(runs()); n != before {
		t.Fatalf("ran ffprobe %d time(s) inside the recheck interval", n-before)
	}
	f.recheckMu.Lock()
	f.lastRecheck = time.Now().Add(-ffprobeRecheckInterval - time.Second)
	f.recheckMu.Unlock()
	ok, _, _, _ := f.check(context.Background(), "C", "c.mkv", cannotRunExpected, true, nil)
	got := runs()[before:]
	if len(got) != 2 || got[0] != "-version" {
		t.Fatalf("runs after the interval %v, want -version then the probe", got)
	}
	if !ok || f.cannotRun.Load() {
		t.Errorf("ok=%v cannotRun=%v, want the checker usable again", ok, f.cannotRun.Load())
	}
}

// The import gate admits a file at once when the binary cannot run: a retry
// gets the same answer, and its back-off held every import for 90 s.
func TestVerifyImportFileAdmitsAtOnceWhenFFProbeCannotRun(t *testing.T) {
	bin, _, runs := modeFFProbe(t, "probeabort")
	f := modeChecker(bin)
	d := &Downloader{logger: zerolog.Nop()}
	start := time.Now()
	ok, conclusive, reason := d.verifyImportFile(context.Background(), f, &storage.Entry{Name: "E"}, "f.mkv", "abort-hash", cannotRunExpected)
	if !ok || conclusive || reason != "" {
		t.Fatalf("ok=%v conclusive=%v reason=%q, want admitted but unverified", ok, conclusive, reason)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("took %v, want no retry back-off", took)
	}
	if n := len(runs()); n != 1 {
		t.Errorf("ffprobe ran %d times, want 1", n)
	}
}
