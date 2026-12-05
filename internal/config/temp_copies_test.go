package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoadRemovesTempCopiesLeftByKilledSaves(t *testing.T) {
	dir := t.TempDir()
	SetConfigPath(dir)
	t.Cleanup(func() { SetConfigPath("") })

	var lines []string
	saved := fileModeLog
	fileModeLog = func(level, msg string) { lines = append(lines, level+" "+msg) }
	t.Cleanup(func() { fileModeLog = saved })

	plant := func(name string, modTime time.Time) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, modTime, modTime); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-time.Hour)
	removed := []string{"config.json.tmp-111", "auth.json.tmp-222"}
	for _, name := range removed {
		plant(name, old)
	}
	kept := map[string]time.Time{
		// Written after this process started.
		"config.json.tmp-333": time.Now().Add(time.Second),
		// A save in the server may still own this one when the
		// healthcheck loads the folder.
		"auth.json.tmp-444": time.Now().Add(-30 * time.Second),
		// Not a temp copy of either file.
		"config.json.bak":  old,
		"other.json.tmp-5": old,
	}
	for name, modTime := range kept {
		plant(name, modTime)
	}

	if err := (&Config{}).loadConfig(); err != nil {
		t.Fatal(err)
	}

	for _, name := range removed {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s was not removed (stat error: %v)", name, err)
		}
	}
	for name := range kept {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s was removed: %v", name, err)
		}
	}
	if !slices.ContainsFunc(lines, func(l string) bool {
		return strings.HasPrefix(l, "INFO removed 2 temp file(s)")
	}) {
		t.Errorf("no INFO line with the count, got %q", lines)
	}
}
