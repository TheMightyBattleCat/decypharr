//go:build !windows

package backup_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// folderState maps every path under dir (slash-separated, relative) to the
// content of a regular file, or "<dir>" for a folder.
func folderState(t *testing.T, dir string) map[string]string {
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
		if d.IsDir() {
			out[rel] = "<dir>"
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out[rel] = string(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// diffFolder lists what changed between two folderState results: added,
// removed or rewritten paths, sorted.
func diffFolder(before, after map[string]string) []string {
	var out []string
	for p, v := range after {
		if old, ok := before[p]; !ok || old != v {
			out = append(out, p)
		}
	}
	for p := range before {
		if _, ok := after[p]; !ok {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

// onlyChanged fails the test when a change in the data folder is not
// allowed by one of the prefixes.
func onlyChanged(t *testing.T, before, after map[string]string, allowed ...string) {
	t.Helper()
	for _, p := range diffFolder(before, after) {
		ok := false
		for _, a := range allowed {
			if strings.HasPrefix(p, a) {
				ok = true
				break
			}
		}
		if !ok {
			t.Errorf("%s changed outside the restored components", p)
		}
	}
}

// fullCLIRepo holds one snapshot with every file component and an NZB tree.
func fullCLIRepo(t *testing.T) (dir, id string) {
	t.Helper()
	dir = t.TempDir()
	repo, err := backup.OpenRepo(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dbEntry, err := backup.NewDBExporter(newSourceStore(t))(ctx, repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	put := func(body string) string {
		ref, _, err := repo.PutBlob(ctx, strings.NewReader(body), backup.CompressDefault)
		if err != nil {
			t.Fatal(err)
		}
		return ref.SHA256
	}
	meta := t.TempDir()
	for name, body := range map[string]string{"A.meta": "new-A", "B.meta": "new-B"} {
		if err := os.WriteFile(filepath.Join(meta, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tree, err := backup.WalkTree(ctx, repo, backup.WalkOptions{Root: meta, Component: backup.ComponentNZB, Level: backup.CompressDefault})
	if err != nil {
		t.Fatal(err)
	}
	snap := &backup.Snapshot{
		ID: "20260101-000000-full", CreatedAt: time.Now(), Trigger: "manual:full",
		Decypharr: backup.BuildInfo{DBFormat: storage.DBFormat},
		Components: map[backup.Component]backup.ComponentEntry{
			backup.ComponentDB:      dbEntry,
			backup.ComponentConfig:  {Files: map[string]string{"config.json": put(`{"port":"8282"}`)}},
			backup.ComponentState:   {Files: map[string]string{"arr_library_paths.json": put("new-state")}},
			backup.ComponentHearsay: {Files: map[string]string{"hearsay/identity.key": put("new-key")}},
			backup.ComponentNZB:     {Tree: tree.Tree.SHA256, FileCount: tree.FileCount, Bytes: tree.Bytes},
		},
	}
	if err := repo.WriteSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	return dir, snap.ID
}

// seedDataFolder writes an older copy of every file component, and one NZB
// meta file the snapshot also holds.
func seedDataFolder(t *testing.T) string {
	t.Helper()
	data := t.TempDir()
	for rel, body := range map[string]string{
		"config.json":            "old-config",
		"arr_library_paths.json": "old-state",
		"hearsay/identity.key":   "old-key",
		"usenet/meta/A.meta":     "old-A",
	} {
		p := filepath.Join(data, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return data
}

// "restore --only" writes the named components and leaves every other file
// in the data folder as it was.
func TestCLIRestoreOnlyRestoresTheNamedComponents(t *testing.T) {
	repo, id := fullCLIRepo(t)
	cases := []struct {
		only    string
		allowed []string
		want    map[string]string // files with their restored content
		check   func(t *testing.T, data string)
	}{
		{
			only:    "state",
			allowed: []string{"arr_library_paths.json"},
			want:    map[string]string{"arr_library_paths.json": "new-state"},
		},
		{
			only:    "config,hearsay",
			allowed: []string{"config.json", "hearsay/identity.key"},
			want:    map[string]string{"config.json": `{"port":"8282"}`, "hearsay/identity.key": "new-key"},
		},
		{
			// An NZB file already in the folder is kept; only the missing one
			// is written.
			only:    "nzb",
			allowed: []string{"usenet/meta/B.meta"},
			want:    map[string]string{"usenet/meta/A.meta": "old-A", "usenet/meta/B.meta": "new-B"},
		},
		{
			only:    "db",
			allowed: []string{"db/", "db", backup.PostRestoreHoldFile},
			check: func(t *testing.T, data string) {
				if !backup.PostRestoreHoldActive(data) || backup.PendingRestoreExists(data) {
					t.Fatal("database was not swapped in with the hold on")
				}
				st, err := storage.NewStorage(filepath.Join(data, "db"))
				if err != nil {
					t.Fatal(err)
				}
				defer st.Close()
				if n := st.StoreCounts()["entries"]; n != 2 {
					t.Fatalf("restored entries = %d, want 2", n)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.only, func(t *testing.T) {
			data := seedDataFolder(t)
			before := folderState(t, data)

			code, out, e := runCLI("restore", "--repo", repo, "--snapshot", id, "--config", data, "--only", tc.only)
			if code != 0 {
				t.Fatalf("restore: %d %q %q", code, out, e)
			}
			after := folderState(t, data)
			for rel, body := range tc.want {
				if after[rel] != body {
					t.Errorf("%s = %q, want %q", rel, after[rel], body)
				}
				if body != before[rel] && before[rel] != "" {
					// The older copy is moved aside, never deleted.
					m, _ := filepath.Glob(filepath.Join(data, filepath.FromSlash(rel)) + ".before-restore-*")
					if len(m) != 1 {
						t.Errorf("%s: older copy kept %d times", rel, len(m))
					} else if b, _ := os.ReadFile(m[0]); string(b) != before[rel] {
						t.Errorf("%s: kept copy = %q", rel, b)
					}
				}
			}
			if tc.check != nil {
				tc.check(t, data)
			} else if backup.PostRestoreHoldActive(data) || backup.PendingRestoreExists(data) {
				t.Error("the database was restored without being named")
			}
			onlyChanged(t, before, after, tc.allowed...)
			for _, c := range backup.AllComponents() {
				named := false
				for _, n := range strings.Split(tc.only, ",") {
					named = named || string(c) == n
				}
				if line := "  " + string(c) + " "; !named && strings.Contains(out, line) {
					t.Errorf("output reports %s, which was not named: %q", c, out)
				}
			}
		})
	}
}

// An unknown component name refuses the whole restore before anything is
// written.
func TestCLIRestoreOnlyRefusesAnUnknownComponent(t *testing.T) {
	repo, id := fullCLIRepo(t)
	data := seedDataFolder(t)
	before := folderState(t, data)

	code, out, e := runCLI("restore", "--repo", repo, "--snapshot", id, "--config", data, "--only", "config,bogus")
	if code != 1 || !strings.Contains(e, `unknown component "bogus"`) {
		t.Fatalf("restore: %d %q %q", code, out, e)
	}
	if d := diffFolder(before, folderState(t, data)); len(d) != 0 {
		t.Fatalf("data folder changed: %v", d)
	}
}

// "restore --file --only" takes the named components out of an archive that
// holds several, and leaves the others.
func TestCLIRestoreFileOnlyRestoresTheNamedComponents(t *testing.T) {
	file := writeArchiveFile(t,
		reg("config.json", `{"port":"8282"}`),
		reg("arr_library_paths.json", "new-state"),
		reg("hearsay/identity.key", "new-key"),
	)
	data := seedDataFolder(t)
	before := folderState(t, data)

	code, out, e := runCLI("restore", "--file", file, "--config", data, "--only", "state")
	if code != 0 {
		t.Fatalf("restore: %d %q %q", code, out, e)
	}
	after := folderState(t, data)
	if after["arr_library_paths.json"] != "new-state" {
		t.Fatalf("state = %q", after["arr_library_paths.json"])
	}
	if m, _ := filepath.Glob(filepath.Join(data, "arr_library_paths.json.before-restore-*")); len(m) != 1 {
		t.Fatalf("older state kept %d times", len(m))
	}
	onlyChanged(t, before, after, "arr_library_paths.json")
	if strings.Contains(out, "  config ") || strings.Contains(out, "  hearsay ") {
		t.Fatalf("output reports components that were not named: %q", out)
	}
}

// An archive restore refuses what an archive cannot hold, and the
// repository-only flags, before anything is written.
func TestCLIRestoreFileRefusesRepoOnlyFlags(t *testing.T) {
	file := writeArchiveFile(t, reg("config.json", `{"port":"8282"}`))
	cases := []struct {
		args []string
		code int
		msg  string
	}{
		{[]string{"--only", "nzb"}, 1, "an archive cannot restore nzb"},
		{[]string{"--only", "config,overlay"}, 1, "an archive cannot restore overlay"},
		{[]string{"--links-plan"}, 2, "need --repo"},
		{[]string{"--links-apply"}, 2, "need --repo"},
		{[]string{"--snapshot", "latest"}, 2, "need --repo"},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			data := seedDataFolder(t)
			before := folderState(t, data)
			args := append([]string{"restore", "--file", file, "--config", data}, tc.args...)
			code, out, e := runCLI(args...)
			if code != tc.code || !strings.Contains(e, tc.msg) {
				t.Fatalf("%v: %d %q %q", tc.args, code, out, e)
			}
			if d := diffFolder(before, folderState(t, data)); len(d) != 0 {
				t.Fatalf("data folder changed: %v", d)
			}
		})
	}
}
