package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestLoadTightensReadableConfigFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no Unix file modes on Windows")
	}
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	Reset()
	t.Cleanup(Reset)
	var lines []string
	saved := fileModeLog
	fileModeLog = func(level, msg string) { lines = append(lines, level+" "+msg) }
	t.Cleanup(func() { fileModeLog = saved })

	dir := t.TempDir()
	SetConfigPath(dir)
	files := map[string]string{
		"config.json": `{"port":"8282","use_auth":true}`,
		"auth.json":   `{"username":"admin","password":"$2a$10$abcdefghijklmnopqrstuuJ0e6f9mXyV8l0bNw5mFQK8m6q3v1Y2a","api_token":"tok-old"}`,
	}
	for name, data := range files {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
		// WriteFile's mode is cut by the umask; set it outright.
		if err := os.Chmod(path, 0644); err != nil {
			t.Fatal(err)
		}
	}

	if got := Get().Port; got != "8282" {
		t.Fatalf("port = %q, config did not load", got)
	}
	for name := range files {
		st, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if mode := st.Mode().Perm(); mode != 0600 {
			t.Errorf("%s mode after the first start = %o, want 600", name, mode)
		}
		var logged int
		for _, line := range lines {
			if strings.HasPrefix(line, "INFO ") && strings.Contains(line, filepath.Join(dir, name)) {
				logged++
			}
		}
		if logged != 1 {
			t.Errorf("%s: %d tightened lines, want 1 (%q)", name, logged, lines)
		}
	}

	lines = nil
	Reset()
	SetConfigPath(dir)
	Get()
	if len(lines) != 0 {
		t.Errorf("second start logged %q, want nothing", lines)
	}
}
