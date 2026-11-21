package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/stats"
)

// holdPort listens on a free 127.0.0.1 port until the test ends.
func holdPort(t *testing.T) (net.Listener, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln, strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
}

// freePort returns a 127.0.0.1 port nothing listens on.
func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	_ = ln.Close()
	return port
}

// A port already in use at start must stop Start with an error at once, so
// the process exits and the service manager restarts it, instead of
// running on with no UI, API or download-client endpoint.
func TestStartReturnsErrorWhenPortIsTaken(t *testing.T) {
	_, port := holdPort(t)
	dir := t.TempDir()
	cfg := fmt.Sprintf(`{"bind_address":"127.0.0.1","port":"%s"}`, port)
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	config.Reset()
	config.SetConfigPath(dir)
	t.Cleanup(config.Reset)

	s := &Server{router: chi.NewRouter(), logger: zerolog.Nop(), stats: &stats.Collector{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Start(ctx) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), port) {
			t.Fatalf("Start returned %v, want a listen error naming port %s", err, port)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start kept running with no listener")
	}
}

// restoreListen puts the bind address and port back when the test ends.
func restoreListen(t *testing.T) {
	t.Helper()
	live := config.Get()
	bind, port := live.BindAddress, live.Port
	t.Cleanup(func() {
		_, _ = config.Update(func(c *config.Config) error {
			c.BindAddress, c.Port = bind, port
			return nil
		})
	})
}

// saveListen posts a settings save that moves the server to bind/port.
func saveListen(t *testing.T, s *Server, bind, port string) *httptest.ResponseRecorder {
	t.Helper()
	body := fmt.Sprintf(`{"bind_address":%q,"port":%q}`, bind, port)
	rec := httptest.NewRecorder()
	s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config", strings.NewReader(body)))
	return rec
}

// persistedListen reads bind_address and port back from config.json.
func persistedListen(t *testing.T) (string, string) {
	t.Helper()
	raw, err := os.ReadFile(config.Get().JsonFile())
	if err != nil {
		if os.IsNotExist(err) {
			return "", ""
		}
		t.Fatal(err)
	}
	var c struct {
		BindAddress string `json:"bind_address"`
		Port        string `json:"port"`
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	return c.BindAddress, c.Port
}

// The port and bind address are restart settings: a save the server could
// not listen on would leave it unreachable, Settings page included. Such a
// save is refused with the reason and the config stays as it was.
func TestHandleUpdateConfig_RefusesAnAddressItCannotListenOn(t *testing.T) {
	restoreListen(t)
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	// Start from a known saved address.
	start := freePort(t)
	if rec := saveListen(t, s, "127.0.0.1", start); rec.Code != http.StatusOK {
		t.Fatalf("baseline save: status %d, body %s", rec.Code, rec.Body.String())
	}

	_, held := holdPort(t)
	cases := []struct{ name, bind, port, want string }{
		{"port 0", "127.0.0.1", "0", "1-65535"},
		{"port 70000", "127.0.0.1", "70000", "1-65535"},
		{"not a number", "127.0.0.1", "80a", "1-65535"},
		{"port in use", "127.0.0.1", held, "cannot listen on 127.0.0.1:" + held},
		{"address not on this host", "192.0.2.1", start, "cannot listen on 192.0.2.1:"},
		{"address not on this host, new port", "192.0.2.1", freePort(t), "cannot listen on 192.0.2.1:"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := saveListen(t, s, tc.bind, tc.port)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), tc.want) {
				t.Fatalf("status %d, body %q; want 400 mentioning %q", rec.Code, rec.Body.String(), tc.want)
			}
			if c := config.Get(); c.BindAddress != "127.0.0.1" || c.Port != start {
				t.Errorf("live config changed to %s:%s", c.BindAddress, c.Port)
			}
			if b, p := persistedListen(t); b != "127.0.0.1" || p != start {
				t.Errorf("config.json changed to %s:%s", b, p)
			}
		})
	}

	// A free port is saved.
	next := freePort(t)
	if rec := saveListen(t, s, "127.0.0.1", next); rec.Code != http.StatusOK {
		t.Fatalf("save to a free port: status %d, body %s", rec.Code, rec.Body.String())
	}
	if b, p := persistedListen(t); b != "127.0.0.1" || p != next {
		t.Errorf("config.json = %s:%s, want 127.0.0.1:%s", b, p, next)
	}
}

// A save that keeps the address the server already listens on must not try
// to bind it again: the running server holds it, so the try would fail.
func TestHandleUpdateConfig_UnchangedAddressIsNotRebound(t *testing.T) {
	restoreListen(t)
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}

	_, held := holdPort(t) // stands in for the running server
	if _, err := config.Update(func(c *config.Config) error {
		c.BindAddress, c.Port = "127.0.0.1", held
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if rec := saveListen(t, s, "127.0.0.1", held); rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s", rec.Code, rec.Body.String())
	}
}

// A save that changes only the bind address keeps the port the running
// server holds. On Linux a wildcard listener conflicts with any address on
// that port, so trying the new address on the same port would refuse the
// save; the address is tried alone. The test listener on exactly the new
// address and port stands in for that overlap.
func TestHandleUpdateConfig_BindAddressChangeKeepingThePortIsSaved(t *testing.T) {
	restoreListen(t)
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}

	_, held := holdPort(t)
	if _, err := config.Update(func(c *config.Config) error {
		c.BindAddress, c.Port = "0.0.0.0", held
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if rec := saveListen(t, s, "127.0.0.1", held); rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s", rec.Code, rec.Body.String())
	}
	if b, p := persistedListen(t); b != "127.0.0.1" || p != held {
		t.Errorf("config.json = %s:%s, want 127.0.0.1:%s", b, p, held)
	}
}

// An IPv6 bind address works with or without brackets.
func TestStartListensOnBracketedIPv6Address(t *testing.T) {
	probe, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	port := strconv.Itoa(probe.Addr().(*net.TCPAddr).Port)
	_ = probe.Close()

	dir := t.TempDir()
	cfg := fmt.Sprintf(`{"bind_address":"[::1]","port":"%s"}`, port)
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	config.Reset()
	config.SetConfigPath(dir)
	t.Cleanup(config.Reset)

	r := chi.NewRouter()
	r.Get("/ping", func(w http.ResponseWriter, req *http.Request) {})
	s := &Server{router: r, logger: zerolog.Nop(), stats: &stats.Collector{}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Start(ctx) }()
	defer func() { cancel(); <-done }()
	for i := 0; i < 100; i++ {
		select {
		case err := <-done:
			done <- err
			t.Fatalf("Start returned %v", err)
		default:
		}
		resp, err := http.Get("http://[::1]:" + port + "/ping")
		if err == nil {
			_ = resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("server did not come up on [::1]")
}
