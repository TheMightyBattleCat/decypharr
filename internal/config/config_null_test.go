package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A config.json that is not a JSON object is refused with the same message as
// any other bad JSON, and the file is left as it was.
func TestLoadConfigRefusesNonObjectDocument(t *testing.T) {
	old := GetMainPath()
	defer SetConfigPath(old)
	for _, body := range []string{"null", " null\n", "[]", "1", `"x"`, ""} {
		t.Run(fmt.Sprintf("%q", body), func(t *testing.T) {
			dir := t.TempDir()
			SetConfigPath(dir)
			path := filepath.Join(dir, "config.json")
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			var err error
			func() {
				defer func() {
					if p := recover(); p != nil {
						t.Fatalf("loadConfig panicked: %v", p)
					}
				}()
				err = (&Config{}).loadConfig()
			}()
			if err == nil || !strings.Contains(err.Error(), "is not valid JSON") ||
				!strings.Contains(err.Error(), "fix it or restore it from a backup") {
				t.Fatalf("loadConfig error = %v, want the not-valid-JSON message", err)
			}
			if got, readErr := os.ReadFile(path); readErr != nil || string(got) != body {
				t.Fatalf("config.json = %q (%v), want it unchanged", got, readErr)
			}
			if _, statErr := os.Stat(filepath.Join(dir, "auth.json")); !os.IsNotExist(statErr) {
				t.Fatalf("auth.json was created (stat: %v)", statErr)
			}
		})
	}
}
