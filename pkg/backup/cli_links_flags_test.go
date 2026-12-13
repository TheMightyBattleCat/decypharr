//go:build !windows

package backup

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// linksAndConfigSnapshot copies the autoEnv snapshot under a new id with a
// config component added, so a restore that is not narrowed to the links
// would also write config.json.
func (a *autoEnv) linksAndConfigSnapshot(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	repo, err := OpenRepo(a.repoDir)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := repo.ReadSnapshot(ctx, a.snapshotID(t))
	if err != nil {
		t.Fatal(err)
	}
	ref, _, err := repo.PutBlob(ctx, strings.NewReader(`{"port":"8282"}`), CompressDefault)
	if err != nil {
		t.Fatal(err)
	}
	both := *snap
	both.ID = "20261001-130000-both"
	both.CreatedAt = snap.CreatedAt.Add(1)
	both.Components = map[Component]ComponentEntry{
		ComponentLinks:  snap.Components[ComponentLinks],
		ComponentConfig: {Files: map[string]string{"config.json": ref.SHA256}},
	}
	if err := repo.WriteSnapshot(ctx, &both); err != nil {
		t.Fatal(err)
	}
	return both.ID
}

func writeOldConfig(t *testing.T, data string) string {
	t.Helper()
	p := filepath.Join(data, "config.json")
	if err := os.WriteFile(p, []byte("old-config"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func assertConfigUntouched(t *testing.T, cfgPath string) {
	t.Helper()
	if b, _ := os.ReadFile(cfgPath); string(b) != "old-config" {
		t.Fatalf("config.json = %q", b)
	}
	if m, _ := filepath.Glob(cfgPath + ".before-restore-*"); len(m) != 0 {
		t.Fatalf("config.json was moved aside: %v", m)
	}
}

// "--links-plan" and "--links-apply" with no --only restore only the links,
// even from a snapshot that also holds a config.
func TestCLILinksFlagsAloneSkipOtherComponents(t *testing.T) {
	a := newAutoEnv(t, config.BackupAutoRecreate{})
	id := a.linksAndConfigSnapshot(t)
	data := t.TempDir()
	cfgPath := writeOldConfig(t, data)

	code, out, e := a.runCLI(t, "restore", "--repo", a.repoDir, "--snapshot", id, "--config", data, "--links-plan")
	if code != 0 || !strings.Contains(out, "link plan written") {
		t.Fatalf("plan: %d %q %q", code, out, e)
	}
	if _, err := os.Stat(filepath.Join(data, "links-plan-"+id+".json")); err != nil {
		t.Fatal("no plan file written")
	}
	if a.exists(a.e4) || a.exists(a.e5) {
		t.Fatal("--links-plan created links")
	}
	assertConfigUntouched(t, cfgPath)

	code, out, e = a.runCLI(t, "restore", "--repo", a.repoDir, "--snapshot", id, "--config", data, "--links-apply")
	if code != 0 || !strings.Contains(out, "links: 2 created") {
		t.Fatalf("apply: %d %q %q", code, out, e)
	}
	if !a.exists(a.e4) || !a.exists(a.e5) {
		t.Fatal("--links-apply did not create the links")
	}
	assertConfigUntouched(t, cfgPath)
	if PendingRestoreExists(data) || PostRestoreHoldActive(data) {
		t.Fatal("a links flag ran the database restore")
	}
}

// With --only naming other components too, a links flag adds the links step
// to that restore.
func TestCLILinksFlagWithOnlyRestoresBoth(t *testing.T) {
	a := newAutoEnv(t, config.BackupAutoRecreate{})
	id := a.linksAndConfigSnapshot(t)
	data := t.TempDir()
	cfgPath := writeOldConfig(t, data)

	code, out, e := a.runCLI(t, "restore", "--repo", a.repoDir, "--snapshot", id, "--config", data, "--only", "config", "--links-apply")
	if code != 0 || !strings.Contains(out, "links: 2 created") {
		t.Fatalf("apply: %d %q %q", code, out, e)
	}
	if b, _ := os.ReadFile(cfgPath); string(b) != `{"port":"8282"}` {
		t.Fatalf("config.json = %q", b)
	}
	if !a.exists(a.e4) || !a.exists(a.e5) {
		t.Fatal("--links-apply did not create the links")
	}
}

// Both links flags together, or a links flag on a build with no service,
// are refused before anything is written or linked.
func TestCLILinksFlagsRefusals(t *testing.T) {
	a := newAutoEnv(t, config.BackupAutoRecreate{})
	id := a.linksAndConfigSnapshot(t)

	t.Run("plan and apply", func(t *testing.T) {
		data := t.TempDir()
		cfgPath := writeOldConfig(t, data)
		code, out, e := a.runCLI(t, "restore", "--repo", a.repoDir, "--snapshot", id, "--config", data, "--links-plan", "--links-apply")
		if code != 2 || !strings.Contains(e, "not both") {
			t.Fatalf("%d %q %q", code, out, e)
		}
		if a.exists(a.e4) || a.exists(a.e5) {
			t.Fatal("links created")
		}
		assertConfigUntouched(t, cfgPath)
		if ents, _ := os.ReadDir(data); len(ents) != 1 {
			t.Fatalf("data folder = %v", ents)
		}
	})

	t.Run("no service", func(t *testing.T) {
		data := t.TempDir()
		cfgPath := writeOldConfig(t, data)
		var out, errb bytes.Buffer
		code := RunCLI(context.Background(), []string{"restore", "--repo", a.repoDir, "--snapshot", id, "--config", data, "--links-apply"},
			CLIEnv{Out: &out, Err: &errb})
		if code != 1 || !strings.Contains(errb.String(), "links need the full service") {
			t.Fatalf("%d %q %q", code, out.String(), errb.String())
		}
		if a.exists(a.e4) || a.exists(a.e5) {
			t.Fatal("links created")
		}
		assertConfigUntouched(t, cfgPath)
	})
}

// A links flag into a folder with no config.json, when the restore does not
// bring a config, is refused and writes nothing: the links step would load a
// default config and leave a default config.json and auth.json behind.
func TestCLILinksFlagsRefusedWithoutConfig(t *testing.T) {
	a := newAutoEnv(t, config.BackupAutoRecreate{})
	id := a.linksAndConfigSnapshot(t)

	for _, args := range [][]string{
		{"--links-plan"},
		{"--links-apply"},
		{"--only", "links", "--links-plan"},
		{"--only", "links,nzb", "--links-apply"},
	} {
		data := t.TempDir()
		argv := append([]string{"restore", "--repo", a.repoDir, "--snapshot", id, "--config", data}, args...)
		code, out, e := a.runCLI(t, argv...)
		if code != 2 || !strings.Contains(e, "restore config first") {
			t.Fatalf("%v: %d %q %q", args, code, out, e)
		}
		if ents, _ := os.ReadDir(data); len(ents) != 0 {
			t.Fatalf("%v: data folder = %v", args, ents)
		}
		if a.exists(a.e4) || a.exists(a.e5) {
			t.Fatalf("%v: links created", args)
		}
	}

	// A restore that brings the config is allowed.
	data := t.TempDir()
	code, out, e := a.runCLI(t, "restore", "--repo", a.repoDir, "--snapshot", id, "--config", data, "--only", "config,links", "--links-plan")
	if code != 0 {
		t.Fatalf("with config: %d %q %q", code, out, e)
	}
}
