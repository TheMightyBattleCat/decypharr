//go:build !windows

package config

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
)

// actAsBindMount makes every rename answer EBUSY, as renaming over a file
// bind-mounted on its own does, so writeFileAtomic takes its in-place path.
// before, when set, runs first (after the temp file is written).
func actAsBindMount(t *testing.T, before func()) {
	t.Helper()
	old := renameFile
	renameFile = func(string, string) error {
		if before != nil {
			before()
		}
		return &os.LinkError{Op: "rename", Err: syscall.EBUSY}
	}
	t.Cleanup(func() { renameFile = old })
}

func tempsLeft(t *testing.T, dir string) []string {
	t.Helper()
	left, _ := filepath.Glob(filepath.Join(dir, "*.tmp-*"))
	return left
}

// Through a single-file bind mount a save still lands whole, whether the new
// content is longer or shorter than the old.
func TestBindMountSaveWritesNewContent(t *testing.T) {
	actAsBindMount(t, nil)
	for _, tc := range []struct{ name, old, new string }{
		{"longer", `{"a":1}`, `{"a":1,"b":"` + strings.Repeat("x", 500) + `"}`},
		{"shorter", `{"a":1,"b":"` + strings.Repeat("x", 500) + `"}`, `{"a":2}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.json")
			if err := os.WriteFile(path, []byte(tc.old), 0600); err != nil {
				t.Fatal(err)
			}
			if err := writeFileAtomic(path, []byte(tc.new), 0600); err != nil {
				t.Fatalf("save through the bind mount: %v", err)
			}
			got, _ := os.ReadFile(path)
			if string(got) != tc.new {
				t.Fatalf("file holds %d bytes %q, want the new content (%d bytes)", len(got), got, len(tc.new))
			}
			if left := tempsLeft(t, dir); len(left) != 0 {
				t.Fatalf("temp files left: %v", left)
			}
		})
	}
}

// When the new length cannot be reserved the save fails and the file keeps
// its old content byte for byte.
func TestBindMountSaveWithoutSpaceKeepsOldFile(t *testing.T) {
	actAsBindMount(t, nil)
	oldReserve := reserveSpace
	reserveSpace = func(*os.File, int64) error { return syscall.ENOSPC }
	t.Cleanup(func() { reserveSpace = oldReserve })

	dir := t.TempDir()
	path := filepath.Join(dir, "auth.json")
	old := []byte(`{"username":"admin","password":"hash","api_token":"tok"}`)
	if err := os.WriteFile(path, old, 0600); err != nil {
		t.Fatal(err)
	}
	err := writeFileAtomic(path, []byte(`{"username":"admin","password":"other","api_token":"`+strings.Repeat("t", 200)+`"}`), 0600)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("save error = %v, want ENOSPC", err)
	}
	got, _ := os.ReadFile(path)
	if !bytes.Equal(got, old) {
		t.Fatalf("auth.json changed by the failed save: %d bytes %q", len(got), got)
	}
	if left := tempsLeft(t, dir); len(left) != 0 {
		t.Fatalf("temp files left: %v", left)
	}
}

const (
	bindMountOldSize   = 100
	bindMountLimit     = 150
	bindMountNewSize   = 300
	bindMountResultEnv = "bind-mount-result"
)

// A save through a single-file bind mount on a full disk (RLIMIT_FSIZE between
// the old and the new size, set after the temp file is written) fails and
// leaves the old file whole. Needs fallocate, so the check runs on Linux.
func TestBindMountSaveOnFullDiskKeepsOldFile(t *testing.T) {
	if os.Getenv(atomicWriteChildEnv) != "" {
		t.Skip("parent only")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	old := bytes.Repeat([]byte("o"), bindMountOldSize)
	if err := os.WriteFile(path, old, 0600); err != nil {
		t.Fatal(err)
	}
	out := runAtomicWriteChild(t, "TestBindMountSaveOnFullDiskChild", dir)
	result, _ := os.ReadFile(filepath.Join(dir, bindMountResultEnv))
	got, _ := os.ReadFile(path)
	t.Logf("save error in the child: %q; config.json after: %d bytes", result, len(got))
	if runtime.GOOS != "linux" {
		t.Skipf("no space reservation on %s; child: %s", runtime.GOOS, lastLines(out, 3))
	}
	if len(result) == 0 || string(result) == "<nil>" {
		t.Fatalf("save past the limit answered success; child: %s", lastLines(out, 3))
	}
	if !bytes.Equal(got, old) {
		t.Fatalf("config.json cut by the failed save: %d bytes (old %d, new %d)", len(got), bindMountOldSize, bindMountNewSize)
	}
	if left := tempsLeft(t, dir); len(left) != 0 {
		t.Fatalf("temp files left: %v", left)
	}
}

func TestBindMountSaveOnFullDiskChild(t *testing.T) {
	if os.Getenv(atomicWriteChildEnv) == "" {
		t.Skip("child only")
	}
	dir := os.Getenv("ATOMICWRITE_DIR")
	actAsBindMount(t, func() { atomicWriteLimitFileSize(t, bindMountLimit) })
	err := writeFileAtomic(filepath.Join(dir, "config.json"), bytes.Repeat([]byte("n"), bindMountNewSize), 0600)
	// Only the errno: the full message holds the temp path and could pass
	// the limit itself.
	msg := "<nil>"
	var errno syscall.Errno
	if errors.As(err, &errno) {
		msg = "errno " + errno.Error()
	} else if err != nil {
		msg = "error"
	}
	if werr := os.WriteFile(filepath.Join(dir, bindMountResultEnv), []byte(msg), 0600); werr != nil {
		t.Fatal(werr)
	}
}
