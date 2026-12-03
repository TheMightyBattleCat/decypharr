//go:build linux || darwin

package server

// Settings and credential saves through the real handlers with the
// disk full, then a restart (config.Reset + a fresh load of the same folder).
// The saves run in a child process (the test binary re-run with -run) that
// lowers the soft RLIMIT_FSIZE for the request: a write past the limit fails
// with EFBIG, the error path a full disk's ENOSPC takes.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"golang.org/x/crypto/bcrypt"
)

const fullDiskChildEnv = "AUTH_FULLDISK_CHILD"

func fullDiskFileSum(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		return "missing"
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8]) + "/" + strconv.Itoa(len(b))
}

func fullDiskLimit(t *testing.T, cur uint64) func() {
	t.Helper()
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &lim); err != nil {
		t.Fatal(err)
	}
	cut := lim
	cut.Cur = cur
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &cut); err != nil {
		t.Fatal(err)
	}
	return func() { _ = syscall.Setrlimit(syscall.RLIMIT_FSIZE, &lim) }
}

func fullDiskPost(s *Server, h http.HandlerFunc, path, body string) (int, string) {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec.Code, strings.TrimSpace(rec.Body.String())
}

// TestFailedSavesKeepCredentials: per limit, the child sets credentials
// (admin / old-pass), then with the disk full saves a settings change, a new
// password and "disable authentication". The parent reloads the folder the
// way the next start does.
func TestFailedSavesKeepCredentials(t *testing.T) {
	if os.Getenv(fullDiskChildEnv) != "" {
		t.Skip("parent only")
	}
	// 64: both files' writes fail. 1024: auth.json (about 200 bytes) fits,
	// config.json (several KB) does not, as when the disk has one free block.
	for _, limit := range []string{"64", "1024"} {
		t.Run("limit="+limit, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestFailedSavesKeepCredentialsChild$", "-test.v", "-test.timeout=5m")
			cmd.Env = append(os.Environ(), fullDiskChildEnv+"=1", "FULLDISK_DIR="+dir, "FULLDISK_LIMIT="+limit)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("child failed: %v\n%s", err, out)
			}
			before, final := map[string]string{}, map[string]string{}
			for _, line := range strings.Split(string(out), "\n") {
				if i := strings.Index(line, "FULLDISK "); i >= 0 {
					rest := strings.TrimSpace(line[i+len("FULLDISK "):])
					t.Log(rest)
					if strings.HasPrefix(rest, "before ") {
						f := strings.Fields(rest)
						before[f[1]] = f[2]
					}
					if strings.HasPrefix(rest, "final ") {
						f := strings.Fields(rest)
						final[f[1]] = f[2]
					}
				}
			}
			// final: the files as the failed saves left them, before the
			// child's cleanup (which saves config.json once more).
			for _, name := range []string{"config.json", "auth.json"} {
				if final[name] != before[name] {
					t.Errorf("%s changed by saves that all answered with an error: before %s, after %s", name, before[name], final[name])
				}
			}
			// Restart: a fresh load of the same folder.
			config.Reset()
			config.SetConfigPath(dir)
			t.Cleanup(func() { config.Reset() })
			cfg := config.Get()
			if cfg.DownloadFolder != "/tmp/fulldisk-old" {
				t.Errorf("after restart download_folder = %q, want the last saved /tmp/fulldisk-old", cfg.DownloadFolder)
			}
			auth := cfg.GetAuth()
			oldOK, newOK := false, false
			if auth != nil && auth.Password != "" {
				oldOK = bcrypt.CompareHashAndPassword([]byte(auth.Password), []byte("old-pass")) == nil
				newOK = bcrypt.CompareHashAndPassword([]byte(auth.Password), []byte("new-pass")) == nil
			}
			t.Logf("after restart: use_auth=%v needs_auth(register open)=%v user=%q old-pass=%v new-pass=%v",
				cfg.UseAuth, cfg.NeedsAuth(), func() string {
					if auth == nil {
						return ""
					}
					return auth.Username
				}(), oldOK, newOK)
			if cfg.NeedsAuth() {
				t.Errorf("after restart /register is open (use_auth on, no credentials), though every credential save answered with an error")
			}
			if !oldOK {
				t.Errorf("after restart the old password no longer logs in, though every credential save answered with an error")
			}
		})
	}
}

func TestFailedSavesKeepCredentialsChild(t *testing.T) {
	if os.Getenv(fullDiskChildEnv) == "" {
		t.Skip("child only")
	}
	dir := os.Getenv("FULLDISK_DIR")
	limit, _ := strconv.ParseUint(os.Getenv("FULLDISK_LIMIT"), 10, 64)
	config.Reset()
	config.SetConfigPath(dir)
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}

	code, body := fullDiskPost(s, s.handleUpdateConfig, "/api/config", `{"download_folder":"/tmp/fulldisk-old"}`)
	if code != http.StatusOK {
		t.Fatalf("baseline settings save: %d %s", code, body)
	}
	code, body = fullDiskPost(s, s.handleUpdateAuth, "/api/update-auth", `{"username":"admin","password":"old-pass","confirm_password":"old-pass"}`)
	if code != http.StatusOK {
		t.Fatalf("baseline credential save: %d %s", code, body)
	}
	cfgPath, authPath := filepath.Join(dir, "config.json"), filepath.Join(dir, "auth.json")
	fmt.Printf("FULLDISK before config.json %s\n", fullDiskFileSum(t, cfgPath))
	fmt.Printf("FULLDISK before auth.json %s\n", fullDiskFileSum(t, authPath))

	steps := []struct {
		name string
		h    http.HandlerFunc
		path string
		body string
	}{
		{"settings save", s.handleUpdateConfig, "/api/config", `{"download_folder":"/tmp/fulldisk-new"}`},
		{"new password", s.handleUpdateAuth, "/api/update-auth", `{"username":"admin","password":"new-pass","confirm_password":"new-pass"}`},
		{"disable auth", s.handleUpdateAuth, "/api/update-auth", `{"username":"","password":""}`},
	}
	for _, st := range steps {
		restore := fullDiskLimit(t, limit)
		code, body := fullDiskPost(s, st.h, st.path, st.body)
		restore()
		live := config.Get()
		fmt.Printf("FULLDISK %s: answer %d %q; live: download_folder=%s use_auth=%v; config.json %s auth.json %s\n",
			st.name, code, body, live.DownloadFolder, live.UseAuth, fullDiskFileSum(t, cfgPath), fullDiskFileSum(t, authPath))
		if code == http.StatusOK {
			t.Errorf("%s answered 200 on a full disk", st.name)
		}
	}
	fmt.Printf("FULLDISK final config.json %s\n", fullDiskFileSum(t, cfgPath))
	fmt.Printf("FULLDISK final auth.json %s\n", fullDiskFileSum(t, authPath))
	if leftovers, _ := filepath.Glob(filepath.Join(dir, "*.tmp-*")); len(leftovers) != 0 {
		t.Errorf("failed saves left temp files: %v", leftovers)
	}
}
