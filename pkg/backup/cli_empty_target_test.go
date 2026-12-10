//go:build !windows

package backup_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
)

const cliChildArgsEnv = "BACKUP_TEST_CLI_ARGS"

// TestCLIChild runs one backup command when another test starts it as a
// process of its own: the log file's folder is chosen once per process.
func TestCLIChild(t *testing.T) {
	args := os.Getenv(cliChildArgsEnv)
	if args == "" {
		t.Skip("run by other tests")
	}
	if code, out, e := runCLI(strings.Split(args, "\n")...); code != 0 {
		t.Fatalf("%d %q %q", code, out, e)
	}
}

// A restore into an empty folder leaves only what the snapshot or archive
// holds: no default config.json, auth.json or logs/.
func TestCLIRestoreIntoEmptyFolderAddsNoDefaults(t *testing.T) {
	config.Reset()
	t.Cleanup(config.Reset)
	repoDir, id := cliRepo(t)
	repo, err := backup.OpenRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	svc := backup.NewService(backup.Deps{
		DataDir:  t.TempDir(),
		Config:   func() config.Backup { return config.Backup{Dir: repoDir} },
		OpenRepo: func(string) (backup.Repo, error) { return repo, nil },
	})
	archive := filepath.Join(t.TempDir(), "db.tar.zst")
	if err := os.WriteFile(archive, downloadBytes(t, svc, id, backup.ComponentDB), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name   string
		args   []string
		config string // the config.json expected afterwards, "" for none
	}{
		{"repository", []string{"restore", "--repo", repoDir, "--snapshot", id}, `{"port":"8282"}`},
		{"archive", []string{"restore", "--file", archive}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "restored")
			tmp := t.TempDir()
			args := append(slices.Clone(tc.args), "--config", data)
			cmd := exec.Command(os.Args[0], "-test.run=^TestCLIChild$")
			cmd.Env = append(os.Environ(), cliChildArgsEnv+"="+strings.Join(args, "\n"), "TMPDIR="+tmp)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("restore: %v\n%s", err, out)
			}

			if !backup.PostRestoreHoldActive(data) {
				t.Fatal("the database was not restored")
			}
			got, _ := os.ReadFile(filepath.Join(data, "config.json"))
			if string(got) != tc.config {
				t.Errorf("config.json = %q, want %q", got, tc.config)
			}
			for _, pat := range []string{"config.json.before-restore-*", "auth.json", "logs"} {
				if m, _ := filepath.Glob(filepath.Join(data, pat)); len(m) != 0 {
					t.Errorf("the restore left %v", m)
				}
			}
			if m, _ := filepath.Glob(filepath.Join(tmp, "decypharr-restore-config-*")); len(m) != 0 {
				t.Errorf("temp config folder left behind: %v", m)
			}
		})
	}
}
