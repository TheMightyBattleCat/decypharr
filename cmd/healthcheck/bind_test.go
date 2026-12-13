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
	healthcheckAgainst(t, ln, ip)
}

// A link-local IPv6 address is only complete with its zone.
func TestHealthcheckReachesAServerBoundToAZonedAddress(t *testing.T) {
	ln, bind := listenLinkLocal(t)
	healthcheckAgainst(t, ln, bind)
}

// listenLinkLocal listens on the first link-local IPv6 address that takes a
// listener, and returns it with its zone.
func listenLinkLocal(t *testing.T) (net.Listener, string) {
	t.Helper()
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, iface := range ifaces {
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			n, ok := a.(*net.IPNet)
			if !ok || n.IP.To4() != nil || !n.IP.IsLinkLocalUnicast() {
				continue
			}
			bind := n.IP.String() + "%" + iface.Name
			if ln, err := net.Listen("tcp", net.JoinHostPort(bind, "0")); err == nil {
				return ln, bind
			}
		}
	}
	t.Skip("cannot listen on a link-local IPv6 address here")
	return nil, ""
}

// healthcheckAgainst serves on ln and runs the healthcheck, as its own
// process, with bind as the configured bind address.
func healthcheckAgainst(t *testing.T, ln net.Listener, bind string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	_ = srv.Listener.Close()
	srv.Listener = ln
	srv.Start()
	defer srv.Close()

	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := json.Marshal(map[string]any{"bind_address": bind, "port": port, "use_auth": false})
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
