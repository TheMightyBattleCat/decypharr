package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// An auth.json that is not a JSON object stops the start as damaged, and is
// not written over with a new login.
func TestLoadConfigRefusesNonObjectAuthFile(t *testing.T) {
	old := GetMainPath()
	defer SetConfigPath(old)
	for _, body := range []string{"null", " null\n", "[]", `"x"`} {
		t.Run(body, func(t *testing.T) {
			dir := t.TempDir()
			SetConfigPath(dir)
			path := filepath.Join(dir, "auth.json")
			for name, data := range map[string]string{"config.json": `{"use_auth":true}`, "auth.json": body} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			c := &Config{}
			err := c.loadConfig()
			if err == nil {
				t.Errorf("loadConfig accepted it: NeedsAuth=%v", c.NeedsAuth())
			} else if !strings.Contains(err.Error(), "auth.json is unreadable") ||
				!strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "fix it or remove it") {
				t.Errorf("loadConfig error = %v", err)
			}
			if got, readErr := os.ReadFile(path); readErr != nil || string(got) != body {
				t.Errorf("auth.json = %q (%v), want it unchanged", got, readErr)
			}
		})
	}
}

// A valid auth.json still loads, and a missing one is still the first start.
func TestLoadAuthFileValidAndMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	auth, exists, err := loadAuthFile(path)
	if err != nil || exists || auth == nil || auth.Username != "" {
		t.Fatalf("missing file: auth=%v exists=%v err=%v", auth, exists, err)
	}
	if err := os.WriteFile(path, []byte("\n {\"username\":\"u\",\"password\":\"p\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	auth, exists, err = loadAuthFile(path)
	if err != nil || !exists || auth.Username != "u" || auth.Password != "p" {
		t.Fatalf("valid file: auth=%v exists=%v err=%v", auth, exists, err)
	}
}
