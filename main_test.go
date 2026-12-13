package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// runMainEnv makes the test binary run main() with its arguments, so the
// tests below drive the real program.
const runMainEnv = "DECYPHARR_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) == "1" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func mainCommand(env []string, args ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], args...)
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "ENABLE_PPROF=") {
			cmd.Env = append(cmd.Env, e)
		}
	}
	cmd.Env = append(cmd.Env, runMainEnv+"=1")
	cmd.Env = append(cmd.Env, env...)
	return cmd
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
}

// startApp runs the program with pprof enabled on pprofAddr and waits until
// the app answers and the pprof listener has been announced.
func startApp(t *testing.T, pprofAddr string) (appURL string, out *lockedBuffer) {
	t.Helper()
	dir := t.TempDir()
	port := freePort(t)
	cfg, err := json.Marshal(map[string]any{
		"bind_address":    "127.0.0.1",
		"port":            port,
		"url_base":        "/",
		"log_level":       "info",
		"use_auth":        false,
		"download_folder": filepath.Join(dir, "downloads"),
		"usenet": map[string]any{"providers": []map[string]any{{
			"host": "127.0.0.1", "port": 1, "username": "u", "password": "p", "max_connections": 1,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), cfg, 0o600); err != nil {
		t.Fatal(err)
	}

	out = &lockedBuffer{}
	cmd := mainCommand([]string{"ENABLE_PPROF=1"}, "--config", dir, "--pprof", pprofAddr)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	appURL = "http://127.0.0.1:" + port
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(appURL + "/version")
		if err == nil {
			resp.Body.Close()
			if strings.Contains(out.String(), "Starting pprof server") {
				return appURL, out
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("decypharr did not start\n%s", out.String())
	return "", nil
}

func TestPprofDefaultAddressIsLoopback(t *testing.T) {
	out, err := mainCommand(nil, "-h").CombinedOutput()
	if err != nil {
		t.Fatalf("-h: %v\n%s", err, out)
	}
	_, help, found := strings.Cut(string(out), "pprof server address")
	if !found {
		t.Fatalf("no pprof flag in the help:\n%s", out)
	}
	help, _, _ = strings.Cut(help, "\n")
	if !strings.Contains(help, `(default "127.0.0.1:6060")`) {
		t.Fatalf("pprof flag help = %q, want the default 127.0.0.1:6060", help)
	}
}

func TestPprofLoopbackOnly(t *testing.T) {
	for addr, want := range map[string]bool{
		defaultPprofAddr:   true,
		"localhost:6060":   true,
		"127.1.2.3:6060":   true,
		"[::1]:6060":       true,
		":6060":            false,
		"0.0.0.0:6060":     false,
		"[::]:6060":        false,
		"192.0.2.1:6060":   false,
		"example.org:6060": false,
		"6060":             false,
	} {
		if got := pprofLoopbackOnly(addr); got != want {
			t.Errorf("pprofLoopbackOnly(%q) = %v, want %v", addr, got, want)
		}
	}
}

func TestPprofWarnsOffLoopbackAndStaysOffTheAppPort(t *testing.T) {
	// A documentation address: not loopback, and no machine has it, so the
	// listener fails and nothing is exposed while the test runs.
	const exposed = "192.0.2.1:6060"
	const warning = "pprof listens on " + exposed + " with no authentication"
	appURL, out := startApp(t, exposed)
	if n := strings.Count(out.String(), warning); n != 1 {
		t.Errorf("warning %q logged %d times, want 1\n%s", warning, n, out.String())
	}

	client := &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/goroutine"} {
		resp, err := client.Get(appURL + path)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("app port %s: %d, want 404", path, resp.StatusCode)
		}
	}
}

func TestPprofOnLoopbackDoesNotWarn(t *testing.T) {
	_, out := startApp(t, "127.0.0.1:"+freePort(t))
	if strings.Contains(out.String(), "with no authentication") {
		t.Errorf("loopback pprof address warned\n%s", out.String())
	}
}

// A store that cannot be opened stops the start with exit code 1 and a single
// line naming the failure, not a recovered panic with a goroutine stack.
func TestDamagedStoreStopsTheStartWithOneLine(t *testing.T) {
	dir := t.TempDir()
	cfg, err := json.Marshal(map[string]any{
		"bind_address":    "127.0.0.1",
		"port":            freePort(t),
		"use_auth":        false,
		"download_folder": filepath.Join(dir, "downloads"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), cfg, 0o600); err != nil {
		t.Fatal(err)
	}
	// Storage logs through the config of this process.
	config.SetConfigPath(dir)
	dbDir := filepath.Join(dir, "db")
	strg, err := storage.NewStorage(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := strg.Close(); err != nil {
		t.Fatal(err)
	}
	damaged := filepath.Join(dbDir, "entries.db")
	f, err := os.OpenFile(damaged, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	// A zero tail alone is dropped as an unfinished write; the byte after it
	// makes the file damaged.
	_, werr := f.Write(append(make([]byte, 64), 1))
	if err := errors.Join(werr, f.Close()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := mainCommand(nil, "--config", dir)
	var stdout, stderr lockedBuffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stop := context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })
	defer stop()
	err = cmd.Wait()

	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("exit = %v, want code 1\nstdout: %s\nstderr: %s", err, stdout.String(), stderr.String())
	}
	msg := stderr.String()
	if !strings.HasPrefix(msg, "decypharr could not start: ") || strings.Count(msg, "\n") != 1 {
		t.Errorf("stderr = %q, want one line starting %q", msg, "decypharr could not start: ")
	}
	for _, want := range []string{damaged, "Restore the db folder from a backup, then start Decypharr again"} {
		if !strings.Contains(msg, want) {
			t.Errorf("stderr = %q, want it to contain %q", msg, want)
		}
	}
	all := stdout.String() + msg
	for _, unwanted := range []string{"panic", "goroutine ", ".go:", "Stop Decypharr"} {
		if strings.Contains(all, unwanted) {
			t.Errorf("output contains %q\nstdout: %s\nstderr: %s", unwanted, stdout.String(), msg)
		}
	}
}
