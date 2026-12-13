//go:build !windows

package rclone

// The rclone mount manager against a fake `rclone` first on PATH (a shell
// script that logs its pid, arguments and RC environment) and an httptest
// server standing in for its RC endpoint on the configured port. `umount` and
// `fusermount` are stubs ahead of the real ones, so nothing here can unmount
// anything. Config, data and the mount path live under t.TempDir().

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

type fakeRC struct {
	mu     sync.Mutex
	calls  []string
	auths  []string        // Authorization header of every request
	dead   bool            // rcd gone: every command fails at once
	fail   map[string]int  // command → status answered instead of 200
	mounts map[string]bool // mount points rcd holds (listmounts)
	served []string        // commands answered 200, in order
	srv    *httptest.Server
	port   string
}

func newFakeRC(t *testing.T) *fakeRC {
	t.Helper()
	rc := &fakeRC{fail: map[string]int{}, mounts: map[string]bool{}}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rc.port = strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	rc.srv = httptest.NewUnstartedServer(http.HandlerFunc(rc.serve))
	rc.srv.Listener.Close()
	rc.srv.Listener = ln
	rc.srv.Start()
	t.Cleanup(rc.srv.Close)
	return rc
}

func (rc *fakeRC) serve(w http.ResponseWriter, r *http.Request) {
	cmd := strings.TrimPrefix(r.URL.Path, "/")
	var args struct {
		MountPoint string `json:"mountPoint"`
	}
	b, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(b, &args)
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.calls = append(rc.calls, cmd)
	rc.auths = append(rc.auths, r.Header.Get("Authorization"))
	code := rc.fail[cmd]
	if rc.dead {
		code = http.StatusBadRequest // fails at once: 400 is not retried
	}
	if code != 0 {
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"error":"injected"}`))
		return
	}
	rc.served = append(rc.served, cmd)
	switch cmd {
	case "core/version":
		_, _ = w.Write([]byte(`{"version":"v1.68.0"}`))
		return
	case "mount/mount":
		rc.mounts[args.MountPoint] = true
	case "mount/unmount":
		delete(rc.mounts, args.MountPoint)
	case "mount/listmounts":
		list := []map[string]string{}
		for mp := range rc.mounts {
			list = append(list, map[string]string{"Fs": FSName, "MountPoint": mp, "MountedOn": "2026-12-03T00:00:00Z"})
		}
		out, _ := json.Marshal(map[string]any{"mountPoints": list})
		_, _ = w.Write(out)
		return
	}
	_, _ = w.Write([]byte(`{}`))
}

func (rc *fakeRC) count(cmd string) int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	n := 0
	for _, c := range rc.calls {
		if c == cmd {
			n++
		}
	}
	return n
}

func (rc *fakeRC) set(f func(rc *fakeRC)) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	f(rc)
}

func (rc *fakeRC) summary() string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	m := map[string]int{}
	for _, c := range rc.calls {
		m[c]++
	}
	return fmt.Sprint(m)
}

type fakeRcloneEnv struct {
	rc       *fakeRC
	dir      string
	mnt      string
	procLog  string
	envLog   string
	umntLog  string
	modeFile string
}

// The fake rcd logs its launch, its RC environment and the signals it gets.
// Mode "ignore" ignores SIGINT and SIGTERM.
const fakeRcloneScript = `#!/bin/sh
printf '%s\n' "$RCLONE_RC_USER" "$RCLONE_RC_PASS" "$RCLONE_LOG_LEVEL" > "$FAKE_RC_ENV_LOG"
mode=$(cat "$FAKE_RC_MODE_FILE" 2>/dev/null)
case "$mode" in
ignore) trap 'echo "ignored $$" >> "$FAKE_RC_PROC_LOG"' INT TERM ;;
*) trap 'echo "sigint $$" >> "$FAKE_RC_PROC_LOG"; exit 0' INT; trap 'echo "sigterm $$" >> "$FAKE_RC_PROC_LOG"; exit 0' TERM ;;
esac
# Logged once the traps are in place: tests signal rcd as soon as they see it.
echo "start $$ $*" >> "$FAKE_RC_PROC_LOG"
while :; do sleep 0.1; done
`

func newFakeRcloneEnv(t *testing.T) *fakeRcloneEnv {
	t.Helper()
	e := &fakeRcloneEnv{rc: newFakeRC(t), dir: t.TempDir()}
	data := filepath.Join(e.dir, "data")
	bin := filepath.Join(e.dir, "bin")
	e.mnt = filepath.Join(e.dir, "mnt")
	e.procLog = filepath.Join(e.dir, "proc.log")
	e.umntLog = filepath.Join(e.dir, "umount.log")
	e.envLog = filepath.Join(e.dir, "env.log")
	e.modeFile = filepath.Join(e.dir, "mode")
	for _, d := range []string{data, bin} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.HasPrefix(e.mnt, e.dir) {
		t.Fatalf("mount path %s outside the temp dir", e.mnt)
	}
	if err := os.WriteFile(filepath.Join(bin, "rclone"), []byte(fakeRcloneScript), 0o755); err != nil {
		t.Fatal(err)
	}
	stub := "#!/bin/sh\necho \"$(basename \"$0\") $*\" >> \"$FAKE_RC_UMOUNT_LOG\"\nexit 1\n"
	for _, n := range []string{"umount", "fusermount", "fusermount3"} {
		if err := os.WriteFile(filepath.Join(bin, n), []byte(stub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_RC_PROC_LOG", e.procLog)
	t.Setenv("FAKE_RC_ENV_LOG", e.envLog)
	t.Setenv("FAKE_RC_UMOUNT_LOG", e.umntLog)
	t.Setenv("FAKE_RC_MODE_FILE", e.modeFile)
	cfg := map[string]any{
		"port": "18999", "bind_address": "127.0.0.1",
		"mount": map[string]any{"type": "rclone", "mount_path": e.mnt, "rclone": map[string]any{"port": e.rc.port}},
	}
	raw, _ := json.Marshal(cfg)
	if err := os.WriteFile(filepath.Join(data, "config.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	config.Reset()
	config.SetConfigPath(data)
	t.Cleanup(config.Reset)
	if got := config.Get().Mount.MountPath; got != e.mnt {
		t.Fatalf("config mount path %q, want %q", got, e.mnt)
	}
	return e
}

func (e *fakeRcloneEnv) lines() []string {
	b, _ := os.ReadFile(e.procLog)
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

func (e *fakeRcloneEnv) pids() []int {
	var out []int
	for _, l := range e.lines() {
		f := strings.Fields(l)
		if len(f) >= 2 && f[0] == "start" {
			p, _ := strconv.Atoi(f[1])
			out = append(out, p)
		}
	}
	return out
}

// rcEnv is the RC user, password and RCLONE_LOG_LEVEL rcd was launched with.
func (e *fakeRcloneEnv) rcEnv() (user, pass, logLevel string) {
	b, _ := os.ReadFile(e.envLog)
	f := append(strings.Split(string(b), "\n"), "", "", "")
	return f[0], f[1], f[2]
}

func processAlive(pid int) bool { return pid > 0 && syscall.Kill(pid, 0) == nil }

// watch turns the RC endpoint dead once every fake rcd has exited.
func (e *fakeRcloneEnv) watch(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			ps := e.pids()
			alive := false
			for _, p := range ps {
				if processAlive(p) {
					alive = true
				}
			}
			if len(ps) > 0 {
				e.rc.set(func(rc *fakeRC) {
					rc.dead = !alive
					if rc.dead {
						clear(rc.mounts) // a dead rcd holds no mounts
					}
				})
			}
		}
	}()
}

func waitFor(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return cond()
}

func (e *fakeRcloneEnv) start(t *testing.T, ctx context.Context) *Manager {
	t.Helper()
	m := NewManager(nil)
	if m == nil {
		t.Fatal("NewManager returned nil")
	}
	t.Cleanup(func() {
		m.cancel()
		for _, p := range e.pids() {
			_ = syscall.Kill(p, syscall.SIGKILL)
		}
		// Wait for Start's goroutine to reap the process.
		waitFor(5*time.Second, func() bool {
			for _, p := range e.pids() {
				if processAlive(p) {
					return false
				}
			}
			return true
		})
	})
	if err := m.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !waitFor(15*time.Second, func() bool { return e.rc.count("mount/mount") > 0 && m.IsMounted() && len(e.pids()) > 0 }) {
		t.Fatalf("no mount after 15 s: rc %s, proc %q", e.rc.summary(), e.lines())
	}
	return m
}

// TestRCServerIsLoopbackOnlyWithCredentials: rcd listens on loopback only and
// requires a random user and password, and every RC request sends them.
func TestRCServerIsLoopbackOnlyWithCredentials(t *testing.T) {
	e := newFakeRcloneEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	m := e.start(t, ctx)
	if err := m.Refresh([]string{"__all__"}); err != nil {
		t.Errorf("Refresh: %v", err)
	}
	launch := e.lines()[0]
	// The unmount request on its own: Stop also reaps the process, which is
	// not what this test is about.
	m.stopMount(context.Background())

	args := strings.Fields(launch)
	flag := func(name string) string {
		if i := slices.Index(args, name); i >= 0 && i+1 < len(args) {
			return args[i+1]
		}
		return ""
	}
	if got, want := flag("--rc-addr"), "127.0.0.1:"+e.rc.port; got != want {
		t.Errorf("--rc-addr %q, want %q", got, want)
	}
	if slices.Contains(args, "--rc-no-auth") {
		t.Error("rcd launched with --rc-no-auth")
	}
	user, pass, _ := e.rcEnv()
	for name, v := range map[string]string{"RCLONE_RC_USER": user, "RCLONE_RC_PASS": pass} {
		if b, err := hex.DecodeString(v); err != nil || len(b) != 32 {
			t.Errorf("%s is not 32 hex-encoded bytes (length %d)", name, len(v))
		}
	}
	if slices.Contains(args, "--rc-user") || slices.Contains(args, "--rc-pass") {
		t.Error("rcd launched with RC credentials in its arguments")
	}
	if pass != "" && strings.Contains(launch, pass) {
		t.Error("the RC password is in rcd's arguments")
	}
	if user == pass {
		t.Error("user and password are the same value")
	}

	want := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	e.rc.mu.Lock()
	defer e.rc.mu.Unlock()
	for i, got := range e.rc.auths {
		if got != want {
			t.Errorf("RC request %s did not carry the launch credentials", e.rc.calls[i])
		}
	}
	for _, cmd := range []string{"core/version", "config/create", "mount/mount", "vfs/refresh", "mount/unmount"} {
		if !slices.Contains(e.rc.calls, cmd) {
			t.Errorf("no %s request seen", cmd)
		}
	}
}

// TestRCServerNeverLogsAtDebug: at DEBUG rclone prints the options it reads
// from the environment, the RC password included.
func TestRCServerNeverLogsAtDebug(t *testing.T) {
	e := newFakeRcloneEnv(t)
	config.Get().Mount.Rclone.LogLevel = "DEBUG"
	t.Setenv("RCLONE_LOG_LEVEL", "DEBUG")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e.watch(ctx)
	e.start(t, ctx)

	args := strings.Fields(e.lines()[0])
	if i := slices.Index(args, "--log-level"); i < 0 || i+1 >= len(args) || args[i+1] != "INFO" {
		t.Errorf("want --log-level INFO, got %q", args)
	}
	if _, _, level := e.rcEnv(); level == "DEBUG" {
		t.Error("rcd inherited RCLONE_LOG_LEVEL=DEBUG")
	}
}
