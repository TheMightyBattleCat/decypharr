//go:build !windows

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// runBackupCLI runs "decypharr backup <args>" as its own process and returns
// the exit code, stdout and stderr.
func runBackupCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := mainCommand(nil, append([]string{"backup"}, args...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stop := context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })
	defer stop()
	err := cmd.Wait()
	code := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return code, stdout.String(), stderr.String()
}

// cliDataFolder is a data folder with a config.json, so the command line
// finds a config and does not write a default one. The file is loaded once
// here, so it is already in the form a load saves (defaults and generated
// secrets filled in), and a load in the command does not rewrite it.
func cliDataFolder(t *testing.T) (dir string, cfg []byte) {
	t.Helper()
	dir = t.TempDir()
	cfg, err := json.Marshal(map[string]any{
		"bind_address":    "127.0.0.1",
		"port":            freePort(t),
		"use_auth":        false,
		"download_folder": filepath.Join(dir, "downloads"),
	})
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "config.json")
	if err := os.WriteFile(p, cfg, 0o600); err != nil {
		t.Fatal(err)
	}
	prev := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(dir)
	_ = config.Get()
	config.Reset()
	config.SetConfigPath(prev)
	if cfg, err = os.ReadFile(p); err != nil {
		t.Fatal(err)
	}
	return dir, cfg
}

// treeState maps every path under dir to a regular file's content, a
// link's target, or "<dir>".
func treeState(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil || rel == "." {
			return err
		}
		rel = filepath.ToSlash(rel)
		switch {
		case d.IsDir():
			out[rel] = "<dir>"
		case d.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			out[rel] = "-> " + target
		default:
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			out[rel] = string(b)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// changedOutside lists the paths that differ between two treeState results
// and start with none of the allowed prefixes.
func changedOutside(before, after map[string]string, allowed ...string) []string {
	var out []string
	add := func(p string) {
		for _, a := range allowed {
			if strings.HasPrefix(p, a) {
				return
			}
		}
		out = append(out, p)
	}
	for p, v := range after {
		if old, ok := before[p]; !ok || old != v {
			add(p)
		}
	}
	for p := range before {
		if _, ok := after[p]; !ok {
			add(p)
		}
	}
	sort.Strings(out)
	return out
}

// downloadArchive writes one component of a snapshot as the .tar.zst the
// Backups page downloads.
func downloadArchive(t *testing.T, repoDir, id string, c backup.Component) string {
	t.Helper()
	svc := backup.NewService(backup.Deps{DataDir: t.TempDir(), Config: func() config.Backup { return config.Backup{Dir: repoDir} }})
	res, err := svc.Download(context.Background(), id, c)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	p := filepath.Join(t.TempDir(), res.Filename)
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	_, cerr := io.Copy(f, res.Body)
	if err := errors.Join(cerr, f.Close()); err != nil {
		t.Fatal(err)
	}
	return p
}

// "decypharr backup restore --file" restores a downloaded archive; with
// --only it takes only the named component, and it refuses what an archive
// cannot hold.
func TestBackupRestoreFileThroughTheBinary(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	config.SetConfigPath(src)
	t.Cleanup(config.Reset)
	st, err := storage.NewStorage(filepath.Join(src, "db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.AddOrUpdate(&storage.Entry{InfoHash: "aaa", Name: "One", Category: "movies"}); err != nil {
		t.Fatal(err)
	}
	repoDir := t.TempDir()
	repo, err := backup.OpenRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	dbEntry, err := backup.NewDBExporter(st)(ctx, repo, nil)
	if cerr := st.Close(); err != nil || cerr != nil {
		t.Fatal(err, cerr)
	}
	newCfg := `{"bind_address":"127.0.0.1","use_auth":false}`
	ref, _, err := repo.PutBlob(ctx, strings.NewReader(newCfg), backup.CompressDefault)
	if err != nil {
		t.Fatal(err)
	}
	snap := &backup.Snapshot{
		ID: "20260101-000000-file", CreatedAt: time.Now(), Trigger: "manual:full",
		Decypharr: backup.BuildInfo{DBFormat: storage.DBFormat},
		Components: map[backup.Component]backup.ComponentEntry{
			backup.ComponentDB:     dbEntry,
			backup.ComponentConfig: {Files: map[string]string{"config.json": ref.SHA256}},
		},
	}
	if err := repo.WriteSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	dbArchive := downloadArchive(t, repoDir, snap.ID, backup.ComponentDB)
	cfgArchive := downloadArchive(t, repoDir, snap.ID, backup.ComponentConfig)

	t.Run("config only", func(t *testing.T) {
		data, oldCfg := cliDataFolder(t)
		before := treeState(t, data)
		code, out, e := runBackupCLI(t, "restore", "--file", cfgArchive, "--config", data, "--only", "config")
		if code != 0 || !strings.Contains(out, "restored from "+cfgArchive) {
			t.Fatalf("restore: %d %q %q", code, out, e)
		}
		after := treeState(t, data)
		if after["config.json"] != newCfg {
			t.Fatalf("config.json = %q", after["config.json"])
		}
		m, _ := filepath.Glob(filepath.Join(data, "config.json.before-restore-*"))
		if len(m) != 1 {
			t.Fatalf("older config kept %d times", len(m))
		}
		if b, _ := os.ReadFile(m[0]); !bytes.Equal(b, oldCfg) {
			t.Fatalf("kept config = %q", b)
		}
		if d := changedOutside(before, after, "config.json", "logs"); len(d) != 0 {
			t.Fatalf("changed outside the config: %v", d)
		}
	})

	t.Run("database", func(t *testing.T) {
		data, oldCfg := cliDataFolder(t)
		before := treeState(t, data)
		code, out, e := runBackupCLI(t, "restore", "--file", dbArchive, "--config", data)
		if code != 0 || !strings.Contains(out, "post-restore hold is on") {
			t.Fatalf("restore: %d %q %q", code, out, e)
		}
		if !backup.PostRestoreHoldActive(data) || backup.PendingRestoreExists(data) {
			t.Fatal("database was not swapped in with the hold on")
		}
		after := treeState(t, data)
		if after["config.json"] != string(oldCfg) {
			t.Fatalf("config.json = %q", after["config.json"])
		}
		if d := changedOutside(before, after, "db/", "db", backup.PostRestoreHoldFile, "logs"); len(d) != 0 {
			t.Fatalf("changed outside the database: %v", d)
		}
		config.SetConfigPath(data)
		got, err := storage.NewStorage(filepath.Join(data, "db"))
		if err != nil {
			t.Fatal(err)
		}
		defer got.Close()
		if n := got.StoreCounts()["entries"]; n != 1 {
			t.Fatalf("restored entries = %d, want 1", n)
		}
	})

	t.Run("refused component", func(t *testing.T) {
		data, _ := cliDataFolder(t)
		before := treeState(t, data)
		code, out, e := runBackupCLI(t, "restore", "--file", cfgArchive, "--config", data, "--only", "links")
		if code != 1 || !strings.Contains(e, "an archive cannot restore links") {
			t.Fatalf("restore: %d %q %q", code, out, e)
		}
		if d := changedOutside(before, treeState(t, data), "logs"); len(d) != 0 {
			t.Fatalf("data folder changed: %v", d)
		}
	})
}

// "decypharr backup restore --links-plan / --links-apply" go through the
// service the binary builds over the data folder's database: a link whose
// entry is not in that database stays unresolved, a path already taken by a
// file is never replaced, and nothing but the links is restored.
func TestBackupRestoreLinksThroughTheBinary(t *testing.T) {
	ctx := context.Background()
	links := t.TempDir()
	film := filepath.Join(links, "Film", "Film.mkv")
	gone := filepath.Join(links, "Show", "S01E01.mkv")
	taken := filepath.Join(links, "Taken", "Taken.mkv")
	if err := os.MkdirAll(filepath.Dir(taken), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(taken, []byte("a real file"), 0o644); err != nil {
		t.Fatal(err)
	}

	repoDir := t.TempDir()
	repo, err := backup.OpenRepo(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	m := &backup.Manifest{Roots: []string{links}, Rows: []backup.LinkRow{
		{Path: film, Target: "/elsewhere/Film.mkv", State: backup.LinkExternal, Root: links},
		{Path: gone, Target: "/mnt/decy/__all__/Gone/x.mkv", MountRoot: "/mnt/decy", Entry: "Gone", File: "x.mkv", State: backup.LinkLive, Root: links},
		{Path: taken, Target: "/elsewhere/Taken.mkv", State: backup.LinkExternal, Root: links},
	}}
	var buf bytes.Buffer
	if err := backup.EncodeManifest(&buf, m); err != nil {
		t.Fatal(err)
	}
	mref, _, err := repo.PutBlob(ctx, &buf, backup.CompressBest)
	if err != nil {
		t.Fatal(err)
	}
	cref, _, err := repo.PutBlob(ctx, strings.NewReader(`{"use_auth":false}`), backup.CompressDefault)
	if err != nil {
		t.Fatal(err)
	}
	snap := &backup.Snapshot{
		ID: "20260101-000000-link", CreatedAt: time.Now(), Trigger: "manual:full",
		Decypharr: backup.BuildInfo{DBFormat: storage.DBFormat},
		Components: map[backup.Component]backup.ComponentEntry{
			backup.ComponentLinks:  {Manifest: mref.SHA256, Rows: len(m.Rows), Roots: m.Roots},
			backup.ComponentConfig: {Files: map[string]string{"config.json": cref.SHA256}},
		},
	}
	if err := repo.WriteSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	data, _ := cliDataFolder(t)
	planFile := "links-plan-" + snap.ID + ".json"
	dataBefore, linksBefore := treeState(t, data), treeState(t, links)

	code, out, e := runBackupCLI(t, "restore", "--repo", repoDir, "--snapshot", snap.ID, "--config", data, "--links-plan")
	if code != 0 || !strings.Contains(out, "link plan written") {
		t.Fatalf("plan: %d %q %q", code, out, e)
	}
	b, err := os.ReadFile(filepath.Join(data, planFile))
	if err != nil {
		t.Fatal(err)
	}
	var plan backup.LinkPlan
	if err := json.Unmarshal(b, &plan); err != nil {
		t.Fatal(err)
	}
	classes := map[string]backup.PlanClass{}
	for _, r := range plan.Rows {
		classes[r.Path] = r.Class
	}
	want := map[string]backup.PlanClass{film: backup.PlanCreate, gone: backup.PlanUnresolved, taken: backup.PlanConflict}
	for p, c := range want {
		if classes[p] != c {
			t.Errorf("plan class of %s = %q, want %q", p, classes[p], c)
		}
	}
	if d := changedOutside(linksBefore, treeState(t, links)); len(d) != 0 {
		t.Fatalf("--links-plan changed the links folder: %v", d)
	}
	if d := changedOutside(dataBefore, treeState(t, data), planFile, "db", "logs"); len(d) != 0 {
		t.Fatalf("--links-plan changed the data folder: %v", d)
	}

	code, out, e = runBackupCLI(t, "restore", "--repo", repoDir, "--snapshot", snap.ID, "--config", data, "--links-apply")
	if code != 0 || !strings.Contains(out, "links: 1 created, 2 skipped, 0 failed") {
		t.Fatalf("apply: %d %q %q", code, out, e)
	}
	if got, err := os.Readlink(film); err != nil || got != "/elsewhere/Film.mkv" {
		t.Fatalf("film link = %q, %v", got, err)
	}
	if _, err := os.Lstat(gone); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a link was made for an entry the database does not hold: %v", err)
	}
	if b, err := os.ReadFile(taken); err != nil || string(b) != "a real file" {
		t.Fatalf("the file at a taken path was replaced: %q, %v", b, err)
	}
	if d := changedOutside(linksBefore, treeState(t, links), "Film"); len(d) != 0 {
		t.Fatalf("--links-apply changed more than the one link: %v", d)
	}
	if _, err := os.Stat(filepath.Join(data, backup.LinkRestoreAppliedFile)); err != nil {
		t.Fatal("the applied link restore was not recorded in the data folder")
	}
	if d := changedOutside(dataBefore, treeState(t, data), planFile, backup.LinkRestoreAppliedFile, "db", "logs"); len(d) != 0 {
		t.Fatalf("--links-apply restored more than the links: %v", d)
	}
}
