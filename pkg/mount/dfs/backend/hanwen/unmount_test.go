//go:build linux || (darwin && amd64)

package hanwen

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
)

// writeMountinfo writes a mount table listing a root file system and the
// given mount points, escaped as the kernel writes them.
func writeMountinfo(t *testing.T, mounts ...string) string {
	t.Helper()
	table := "22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw\n"
	for _, m := range mounts {
		table += "90 22 0:50 / " + strings.ReplaceAll(m, " ", `\040`) +
			" rw,nosuid,nodev shared:2 - fuse.decypharr decypharr rw\n"
	}
	file := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(file, []byte(table), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestAfterUnmountForcesOnlyWhenStillMounted(t *testing.T) {
	mountPath := t.TempDir() // the directory stays after an unmount
	for _, tc := range []struct {
		name       string
		unmountErr error
		mountinfo  string
		force      bool
	}{
		{"clean unmount", nil, writeMountinfo(t), false},
		{"no mount table", nil, filepath.Join(t.TempDir(), "missing"), false},
		{"still listed", nil, writeMountinfo(t, mountPath), true},
		{"unmount failed", errors.New("device busy"), writeMountinfo(t), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logged bytes.Buffer
			var commands []string
			b := &Backend{
				config:        &config.FuseConfig{MountPath: mountPath},
				logger:        zerolog.New(&logged),
				mountinfoPath: tc.mountinfo,
				runCommand: func(_ context.Context, args ...string) error {
					commands = append(commands, strings.Join(args, " "))
					return nil
				},
			}

			b.afterUnmount(context.Background(), tc.unmountErr)

			if !tc.force {
				if len(commands) != 0 || logged.Len() != 0 {
					t.Fatalf("commands %q, log %q: want neither", commands, logged.String())
				}
				return
			}
			if len(commands) == 0 || !strings.Contains(logged.String(), `"level":"warn"`) {
				t.Fatalf("commands %q, log %q: want a warning and a force unmount", commands, logged.String())
			}
			if tc.unmountErr != nil && !strings.Contains(logged.String(), tc.unmountErr.Error()) {
				t.Fatalf("log %q does not give the unmount error", logged.String())
			}
		})
	}
}

func TestIsMountPoint(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	plain, spaced := filepath.Join(dir, "plain"), filepath.Join(dir, "my mount")
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	table := writeMountinfo(t, plain, spaced)

	for path, want := range map[string]bool{
		plain:                         true,
		plain + "/":                   true,
		spaced:                        true,
		filepath.Join(link, "plain"):  true, // symlinked parent
		filepath.Join(dir, "other"):   false,
		filepath.Join(plain, "below"): false,
	} {
		if mounted, known := isMountPoint(table, path); mounted != want || !known {
			t.Errorf("isMountPoint(%q) = %v, %v; want %v, true", path, mounted, known, want)
		}
	}
	if mounted, known := isMountPoint(filepath.Join(dir, "missing"), plain); mounted || known {
		t.Errorf("unreadable table = %v, %v; want false, false", mounted, known)
	}
}
