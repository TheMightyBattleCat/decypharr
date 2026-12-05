package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A value of the wrong type in valid JSON is reported with its key and the
// expected type, never with the value itself, and the file is left as it was.
// Broken JSON keeps the "not valid JSON" message.
func TestLoadConfigNamesWronglyTypedKey(t *testing.T) {
	old := GetMainPath()
	defer SetConfigPath(old)
	tests := []struct {
		name, file, body, want string
	}{
		{"provider port as string", "config.json",
			`{"usenet":{"providers":[{"host":"h","port":"119","password":"s3cret"}]}}`,
			"config.json: usenet.providers.port must be a whole number, found a string"},
		{"string as number", "config.json", `{"log_level":5}`,
			"config.json: log_level must be a string, found a number"},
		{"fraction for a whole number", "config.json",
			`{"usenet":{"providers":[{"port":119.5}]}}`,
			"config.json: usenet.providers.port must be a whole number, found a number"},
		{"string as bool", "config.json", `{"use_auth":"s3cret"}`,
			"config.json: use_auth must be true or false, found a string"},
		{"object as list", "config.json", `{"debrids":{}}`,
			"config.json: debrids must be a list, found an object"},
		{"syntax error", "config.json", `{"log_level":"s3cret",}`,
			"config.json is not valid JSON"},
		{"syntax error after a wrong type", "config.json", `{"use_auth":"yes",`,
			"config.json is not valid JSON"},
		{"auth wrong type", "auth.json", `{"username":5}`,
			"auth.json: username must be a string, found a number"},
		{"auth syntax error", "auth.json", `{"username":"s3cret"`,
			"auth.json is not valid JSON"},
		{"auth not an object", "auth.json", `["s3cret"]`,
			"auth.json is not valid JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			SetConfigPath(dir)
			if tt.file != "config.json" {
				if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(dir, tt.file)
			if err := os.WriteFile(path, []byte(tt.body), 0o600); err != nil {
				t.Fatal(err)
			}
			err := (&Config{}).loadConfig()
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "fix it or") {
				t.Fatalf("loadConfig error = %v, want %q", err, tt.want)
			}
			if msg := strings.ReplaceAll(err.Error(), dir, ""); strings.Contains(msg, "s3cret") || strings.Contains(msg, "119") {
				t.Fatalf("loadConfig error quotes a file value: %v", err)
			}
			if got, readErr := os.ReadFile(path); readErr != nil || string(got) != tt.body {
				t.Fatalf("%s = %q (%v), want it unchanged", tt.file, got, readErr)
			}
		})
	}
}
