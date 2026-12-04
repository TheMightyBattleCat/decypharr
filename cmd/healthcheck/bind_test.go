package main

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

const runMainEnv = "HEALTHCHECK_TEST_RUN_MAIN"

// TestMain lets a test run the healthcheck as its own process: main ends in
// os.Exit, and its exit code is what Docker reads.
func TestMain(m *testing.M) {
	if dir := os.Getenv(runMainEnv); dir != "" {
		os.Args = []string{os.Args[0], "--config", dir}
		main()
	}
	os.Exit(m.Run())
}

func lanIPv4(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && !n.IP.IsLoopback() && !n.IP.IsLinkLocalUnicast() {
			return n.IP.String()
		}
	}
	t.Skip("no non-loopback IPv4 address here")
	return ""
}

// A server bound to one address does not answer on localhost, so the
// healthcheck has to dial the address it is bound to.
func TestHealthcheckReachesAServerBoundToOneAddress(t *testing.T) {
	ip := lanIPv4(t)
	ln, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
	if err != nil {
		t.Skipf("cannot listen on a non-loopback address: %v", err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	_ = srv.Listener.Close()
	srv.Listener = ln
	srv.Start()
	defer srv.Close()

	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := json.Marshal(map[string]any{"bind_address": ip, "port": port, "use_auth": false})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.json"), cfg, 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0])
	// Environment settings of the machine running the tests must not apply.
	cmd.Env = []string{runMainEnv + "=" + dir, "HOME=" + dir}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("healthcheck of a running server: %v\n%s", err, out)
	}
}
