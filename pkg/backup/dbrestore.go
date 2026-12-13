package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// Marker files in the data folder. WP4 reads PostRestoreHoldFile.
const (
	// PendingRestoreFile says a staged database waits to be swapped in.
	PendingRestoreFile = "db.pending-restore.json"
	// PostRestoreHoldFile says the first start after a swap must run in the
	// post-restore hold until the user releases it.
	PostRestoreHoldFile = "post-restore-hold.json"
	// SetupRestoreWaitingFile says the setup wizard restored files and the
	// process still holds the config from before them.
	SetupRestoreWaitingFile = "setup.restore-waiting"
)

// PendingRestore is the content of PendingRestoreFile.
type PendingRestore struct {
	SnapshotID string    `json:"snapshot_id"`
	StagedDir  string    `json:"staged_dir"` // folder name inside the data folder
	StagedAt   time.Time `json:"staged_at"`
}

// PostRestoreHold is the content of PostRestoreHoldFile.
type PostRestoreHold struct {
	SnapshotID string    `json:"snapshot_id"`
	SwappedAt  time.Time `json:"swapped_at"`
	// PreviousDir is the folder name the old database was moved to.
	PreviousDir string `json:"previous_dir"`
}

// PendingRestoreExists reports whether a staged restore is waiting.
func PendingRestoreExists(mainPath string) bool {
	_, err := os.Stat(filepath.Join(mainPath, PendingRestoreFile))
	return err == nil
}

// MarkSetupRestoreWaiting records that a setup restore waits for a restart.
// The next ApplyPendingRestore, at start-up, removes the mark.
func MarkSetupRestoreWaiting(mainPath string) error {
	return os.WriteFile(filepath.Join(mainPath, SetupRestoreWaitingFile), nil, 0o600)
}

// SetupRestoreWaiting reports whether a setup restore waits for a restart.
func SetupRestoreWaiting(mainPath string) bool {
	_, err := os.Stat(filepath.Join(mainPath, SetupRestoreWaitingFile))
	return err == nil
}

// PostRestoreHoldActive reports whether the post-restore hold marker exists.
func PostRestoreHoldActive(mainPath string) bool {
	_, err := os.Stat(filepath.Join(mainPath, PostRestoreHoldFile))
	return err == nil
}

// ReleasePostRestoreHold removes the hold marker.
func ReleasePostRestoreHold(mainPath string) error {
	err := os.Remove(filepath.Join(mainPath, PostRestoreHoldFile))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func writeJSONFile(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// StageDBRestore writes the snapshot's database into db.restore-<ts>/ under
// mainPath, checks that it opens and that the record counts match the
// snapshot, and records a pending swap. Nothing live is touched: the swap
// happens at the next start (ApplyPendingRestore). The database is indexed
// under the running folder naming, since the config is not restored with it;
// the response warns when the snapshot's config used another one.
func StageDBRestore(repo Repo, snapshotID, mainPath string) (RestoreDBResponse, error) {
	running := config.Get().FolderNaming
	resp, err := stageSnapshotDB(repo, snapshotID, mainPath, running)
	if err != nil {
		return resp, err
	}
	if snap, err := repo.ReadSnapshot(context.Background(), snapshotID); err == nil {
		if w := namingMismatchWarning(snap, repo, running); w != "" {
			resp.Warnings = append(resp.Warnings, w)
		}
	}
	return resp, nil
}

// stageSnapshotDB is StageDBRestore for a database that will run under
// naming.
func stageSnapshotDB(repo Repo, snapshotID, mainPath string, naming config.WebDavFolderNaming) (RestoreDBResponse, error) {
	ctx := context.Background()
	snap, err := repo.ReadSnapshot(ctx, snapshotID)
	if err != nil {
		return RestoreDBResponse{}, err
	}
	entry, ok := snap.Components[ComponentDB]
	if !ok || len(entry.StoreBlobs) == 0 {
		return RestoreDBResponse{}, fmt.Errorf("%w: snapshot %s has no database", ErrInvalid, snapshotID)
	}
	return stageDB(snapshotID, snap.Decypharr, entry.Records, mainPath, naming, func(store string) (io.ReadCloser, error) {
		sha, ok := entry.StoreBlobs[store]
		if !ok {
			return nil, nil
		}
		return repo.OpenBlob(ctx, sha)
	})
}

// stageDB is the shared core of StageDBRestore and the archive restore:
// open returns the exported stream of a store, or (nil, nil) when there is
// none. records is the total the source recorded, or 0 when unknown. naming
// is the folder naming the restored install will run under.
func stageDB(snapshotID string, build BuildInfo, records int, mainPath string, naming config.WebDavFolderNaming, open func(store string) (io.ReadCloser, error)) (RestoreDBResponse, error) {
	if err := checkDBStageable(snapshotID, build, mainPath); err != nil {
		return RestoreDBResponse{}, err
	}

	now := time.Now()
	stagedName := "db.restore-" + now.Format("20060102-150405")
	staged := filepath.Join(mainPath, stagedName)
	if err := os.MkdirAll(mainPath, 0o755); err != nil {
		return RestoreDBResponse{}, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(staged)
		}
	}()
	if err := os.Mkdir(staged, 0o755); err != nil {
		return RestoreDBResponse{}, err
	}

	rep, counts, err := importAndOpenNamed(staged, records, naming, open)
	if err != nil {
		return RestoreDBResponse{}, err
	}

	if err := writeJSONFile(filepath.Join(mainPath, PendingRestoreFile), PendingRestore{
		SnapshotID: snapshotID, StagedDir: stagedName, StagedAt: now,
	}); err != nil {
		return RestoreDBResponse{}, err
	}
	keep = true

	resp := RestoreDBResponse{StagedDir: staged, RestartRequired: true, Counts: counts}
	if rep.OrphanItems > 0 || rep.OrphanRepairState > 0 {
		resp.Warnings = append(resp.Warnings, fmt.Sprintf("dropped %d item records and %d repair states whose entry is not in the snapshot", rep.OrphanItems, rep.OrphanRepairState))
	}
	if rep.EntriesWithoutItems > 0 {
		resp.Warnings = append(resp.Warnings, fmt.Sprintf("%d entries have no item record and were kept", rep.EntriesWithoutItems))
	}
	return resp, nil
}

// importAndOpen writes the exported stores into the empty folder dir, checks
// the total against records (0 when unknown), then reopens the folder the
// way startup will and checks each store's count. It is shared by staging a
// restore and by the check's restore test.
func importAndOpen(dir string, records int, open func(store string) (io.ReadCloser, error)) (*storage.ImportReport, map[string]int, error) {
	return importAndOpenNamed(dir, records, config.Get().FolderNaming, open)
}

// importAndOpenNamed is importAndOpen for a database that will run under
// naming.
func importAndOpenNamed(dir string, records int, naming config.WebDavFolderNaming, open func(store string) (io.ReadCloser, error)) (*storage.ImportReport, map[string]int, error) {
	rep, err := storage.ImportStoresNamed(dir, naming, open)
	if err != nil {
		return nil, nil, err
	}
	total := 0
	for _, n := range rep.Read {
		total += n
	}
	if records != 0 && total != records {
		return nil, nil, fmt.Errorf("restored database has %d records, the snapshot recorded %d", total, records)
	}
	st, err := storage.OpenStaged(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("restored database does not open: %w", err)
	}
	counts := st.StoreCounts()
	_ = st.Close()
	for name, want := range rep.Imported {
		if counts[name] != want {
			return nil, nil, fmt.Errorf("restored %s has %d records, expected %d", name, counts[name], want)
		}
	}
	return rep, counts, nil
}

// ApplyPendingRestore swaps in a staged database restore before storage
// opens; mainPath is the data folder. It first removes the setup restore's
// waiting mark: this start reads the restored files. With no pending database
// restore it does nothing else. The current db/ is renamed to
// db.before-restore-<ts>/ (kept, never deleted) and the staged folder becomes
// db/. It then writes the
// post-restore hold marker first. The pending marker is removed once the
// swap has succeeded, or at once when the marker or stage is itself broken
// (so that cannot block every start); a failed swap leaves it for a retry.
func ApplyPendingRestore(mainPath string) error {
	if err := os.Remove(filepath.Join(mainPath, SetupRestoreWaitingFile)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove the setup restore mark: %w", err)
	}
	markerPath := filepath.Join(mainPath, PendingRestoreFile)
	data, err := os.ReadFile(markerPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}

	var pr PendingRestore
	if err := json.Unmarshal(data, &pr); err != nil {
		_ = os.Remove(markerPath)
		return fmt.Errorf("pending database restore marker is unreadable: %w", err)
	}
	if pr.StagedDir == "" || filepath.Base(pr.StagedDir) != pr.StagedDir {
		_ = os.Remove(markerPath)
		return fmt.Errorf("pending database restore names an invalid folder %q", pr.StagedDir)
	}
	staged := filepath.Join(mainPath, pr.StagedDir)
	if st, err := os.Stat(staged); err != nil || !st.IsDir() {
		_ = os.Remove(markerPath)
		return fmt.Errorf("staged database %s is missing; restore was not applied", pr.StagedDir)
	}

	live := filepath.Join(mainPath, "db")
	previous := ""
	if _, err := os.Stat(live); err == nil {
		previous = "db.before-restore-" + time.Now().Format("20060102-150405")
	}
	// The hold marker goes first: if it cannot be written nothing has moved
	// and the pending marker stays, so the next start tries again.
	holdPath := filepath.Join(mainPath, PostRestoreHoldFile)
	if err := writeJSONFile(holdPath, PostRestoreHold{
		SnapshotID: pr.SnapshotID, SwappedAt: time.Now(), PreviousDir: previous,
	}); err != nil {
		return fmt.Errorf("write post-restore hold marker: %w", err)
	}
	if previous != "" {
		if err := os.Rename(live, filepath.Join(mainPath, previous)); err != nil {
			_ = os.Remove(holdPath)
			return fmt.Errorf("move current database aside: %w", err)
		}
	}
	if err := os.Rename(staged, live); err != nil {
		if previous != "" {
			_ = os.Rename(filepath.Join(mainPath, previous), live)
		}
		_ = os.Remove(holdPath)
		return fmt.Errorf("move staged database into place: %w", err)
	}
	// Both renames succeeded; only now is the restore consumed.
	return os.Remove(markerPath)
}

// checkDBStageable is the part of staging a database that needs no data: the
// build must not be newer than this one and no restore may be staged yet.
func checkDBStageable(snapshotID string, build BuildInfo, mainPath string) error {
	if build.DBFormat > storage.DBFormat {
		return fmt.Errorf("%w: snapshot %s was written by a newer build (%s, database format %d); this build reads format %d. Install that build or a later one to restore it",
			ErrInvalid, snapshotID, build.Commit, build.DBFormat, storage.DBFormat)
	}
	if PendingRestoreExists(mainPath) {
		return fmt.Errorf("%w: a database restore is already staged; restart to apply it first", ErrBusy)
	}
	return nil
}

// maxConfigJSONBytes caps how much of a snapshot's config.json is read to
// find its folder naming.
const maxConfigJSONBytes = 4 << 20

// configFolderNaming reads the folder naming a config.json sets, resolved the
// way loading the config does: folder_naming, else the first debrid's
// (deprecated) folder_naming. ok is false when it is not a config file.
func configFolderNaming(r io.Reader) (naming config.WebDavFolderNaming, ok bool) {
	var c struct {
		FolderNaming string `json:"folder_naming"`
		Debrids      []struct {
			FolderNaming string `json:"folder_naming"`
		} `json:"debrids"`
	}
	if err := json.NewDecoder(io.LimitReader(r, maxConfigJSONBytes)).Decode(&c); err != nil {
		return "", false
	}
	if c.FolderNaming == "" && len(c.Debrids) > 0 {
		return config.WebDavFolderNaming(c.Debrids[0].FolderNaming), true
	}
	return config.WebDavFolderNaming(c.FolderNaming), true
}

// configFileFolderNaming is configFolderNaming for the file at p.
func configFileFolderNaming(p string) (config.WebDavFolderNaming, bool) {
	f, err := os.Open(p)
	if err != nil {
		return "", false
	}
	defer f.Close()
	return configFolderNaming(f)
}

// snapshotFolderNaming is the folder naming of the config.json saved in snap;
// ok is false when it has none that can be read.
func snapshotFolderNaming(snap *Snapshot, bs BlobStore) (config.WebDavFolderNaming, bool) {
	sha := snap.Components[ComponentConfig].Files["config.json"]
	if sha == "" {
		return "", false
	}
	rc, err := bs.OpenBlob(context.Background(), sha)
	if err != nil {
		return "", false
	}
	defer rc.Close()
	return configFolderNaming(rc)
}

// namingMismatchWarning is the warning for restoring snap's database without
// its config while the install runs under running: empty when the snapshot's
// config used the same folder naming, or has none to compare. Items and
// health records keep the snapshot's folder names, which direct paths (and
// the Arr links made with them) resolve by; the __all__ listing uses the
// running naming, so its folders would not open.
func namingMismatchWarning(snap *Snapshot, bs BlobStore, running config.WebDavFolderNaming) string {
	theirs, ok := snapshotFolderNaming(snap, bs)
	if !ok || sameFolderNaming(theirs, running) {
		return ""
	}
	return fmt.Sprintf("the snapshot's config uses folder_naming %q but this install uses %q: folders listed in __all__ will not open until folder_naming is set to %q (or the snapshot's config is restored too)",
		namingLabel(theirs), namingLabel(running), namingLabel(theirs))
}

// sameFolderNaming reports whether a and b name folders alike: the default
// ("") is the entry's file name.
func sameFolderNaming(a, b config.WebDavFolderNaming) bool {
	return namingLabel(a) == namingLabel(b)
}

func namingLabel(n config.WebDavFolderNaming) string {
	if n == "" {
		return string(config.WebDavUseFileName)
	}
	return string(n)
}
