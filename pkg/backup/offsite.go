package backup

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The off-box copy: after each successful backup job the backup folder is
// copied to an rclone remote (Settings → Backups → Rclone remote), so losing
// the machine does not lose the backups. It runs outside the run slot, so a
// long first upload never holds up a backup or a safety snapshot.
//
// The remote mirrors the repository without ever overwriting a file on it:
//
//  1. its repo.json must be this repository's (or there is none yet);
//  2. the blobs the local snapshots use are copied, then the manifests, so a
//     manifest never arrives before its blobs;
//  3. manifests the local repository no longer has are deleted, then blobs
//     no copied manifest uses.
//
// Only the snapshots that existed when the upload started are copied; one
// written meanwhile goes with the next upload.
//
// Since the upload never overwrites, a file damaged on the remote would stay
// damaged. After an upload the remote is checked when the local check asked
// for it (it runs on the check schedule) or the last remote check is a week
// old: every file is compared by size, and a sample of blobs up to
// offsiteSampleBytes is downloaded and compared byte for byte. A file that
// differs or is missing is uploaded again, overwriting the remote copy, but
// only after the local file is verified: a damaged local file is never
// copied over the remote one. A file rclone could not compare fails the
// check and is not uploaded.

const (
	// offsiteFile in the repository's index folder holds the last upload.
	offsiteFile = "offsite.json"
	// maxOffsiteSnapshotDeletes caps the manifests one upload deletes from
	// the remote; more means something is wrong locally, and nothing goes.
	maxOffsiteSnapshotDeletes = 50
	// offsiteStats is how often rclone reports progress.
	offsiteStats = "10s"
	// offsiteCheckFile in the repository's index folder holds the last
	// remote check.
	offsiteCheckFile = "offsite-check.json"
	// offsiteCheckEvery is how old the last remote check may get before an
	// upload checks the remote again on its own.
	offsiteCheckEvery = 7 * 24 * time.Hour
	// maxOffsiteCheckProblems caps the file names a remote check keeps.
	maxOffsiteCheckProblems = 20
)

// offsiteSampleBytes bounds the blobs one remote check downloads (at least
// one blob is downloaded, however large). A variable for tests.
var offsiteSampleBytes int64 = 1 << 30

// OffsiteResult is the last upload.
type OffsiteResult struct {
	At         time.Time `json:"at"`
	DurationMS int64     `json:"duration_ms"`
	Remote     string    `json:"remote"`
	OK         bool      `json:"ok"`
	Snapshots  int       `json:"snapshots"`
	Blobs      int       `json:"blobs"`
	Deleted    int       `json:"deleted,omitempty"`
	Error      string    `json:"error,omitempty"`
}

// OffsiteCheck is the last check of the remote against the local files.
type OffsiteCheck struct {
	At         time.Time `json:"at"`
	DurationMS int64     `json:"duration_ms"`
	Remote     string    `json:"remote"`
	OK         bool      `json:"ok"`
	// Files were compared by size; Sampled blobs (SampledBytes) were
	// downloaded and compared byte for byte.
	Files        int   `json:"files"`
	Sampled      int   `json:"sampled"`
	SampledBytes int64 `json:"sampled_bytes"`
	// Damaged files differed or were missing on the remote; Reuploaded of
	// them were uploaded again.
	Damaged    int      `json:"damaged"`
	Reuploaded int      `json:"reuploaded"`
	Problems   []string `json:"problems,omitempty"`
	Error      string   `json:"error,omitempty"`
}

// OffsiteStatus is the off-box copy's line on the Backups page.
type OffsiteStatus struct {
	Remote string `json:"remote"`
	// RemoteType is the rclone backend of the remote ("crypt", "drive", ...),
	// or empty while unknown.
	RemoteType string         `json:"remote_type,omitempty"`
	Running    bool           `json:"running"`
	Phase      string         `json:"phase,omitempty"`
	Last       *OffsiteResult `json:"last,omitempty"`
	Check      *OffsiteCheck  `json:"check,omitempty"`
}

// OffsiteRunner is implemented by the real Service; the API starts an upload
// through it (the Service contract has no such method).
type OffsiteRunner interface {
	StartUpload() error
}

var _ OffsiteRunner = (*BackupService)(nil)

// rcloneRunner runs rclone with args and returns its standard output. Each
// line rclone writes to standard error is passed to stderr. A failed run's
// error is an *rcloneError.
type rcloneRunner func(ctx context.Context, args []string, stderr func(string)) ([]byte, error)

// rcloneError is a failed rclone run.
type rcloneError struct {
	Code int
	Tail []string // the last lines rclone wrote to standard error
	Err  error
}

func (e *rcloneError) Error() string {
	if len(e.Tail) > 0 {
		return "rclone: " + strings.Join(e.Tail, " | ")
	}
	return "rclone: " + e.Err.Error()
}

func (e *rcloneError) Unwrap() error { return e.Err }

// rcloneNotFound reports whether err is rclone saying the path does not
// exist (exit code 3: directory not found, 4: file not found).
func rcloneNotFound(err error) bool {
	var re *rcloneError
	return errors.As(err, &re) && (re.Code == 3 || re.Code == 4)
}

// execRclone runs the rclone on the PATH.
func execRclone(ctx context.Context, args []string, stderr func(string)) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "rclone", args...)
	var out bytes.Buffer
	cmd.Stdout = &out
	pipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, &rcloneError{Code: -1, Err: err}
	}
	var tail []string
	sc := bufio.NewScanner(pipe)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if stderr != nil {
			stderr(line)
		}
		if tail = append(tail, line); len(tail) > 3 {
			tail = tail[1:]
		}
	}
	if err := cmd.Wait(); err != nil {
		code := -1
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		}
		return out.Bytes(), &rcloneError{Code: code, Tail: tail, Err: err}
	}
	return out.Bytes(), nil
}

// StartUpload starts an upload in the background now, or right after the
// one in progress.
func (s *BackupService) StartUpload() error {
	if strings.TrimSpace(s.cfg().RcloneRemote) == "" {
		return fmt.Errorf("%w: no rclone remote is set", ErrNotConfigured)
	}
	if _, err := s.repo(); err != nil {
		return err
	}
	s.upload()
	return nil
}

// upload runs uploads in the background, one at a time: a request while
// one runs makes it run once more when it ends.
func (s *BackupService) upload() {
	s.offMu.Lock()
	if s.offRunning {
		s.offAgain = true
		s.offMu.Unlock()
		return
	}
	s.offRunning, s.offAgain = true, false
	s.offMu.Unlock()
	go func() {
		for {
			ctx := s.runContext()
			res := s.uploadOnce(ctx)
			if res != nil {
				s.recordUpload(*res)
			}
			// The remote is checked only after an upload that went
			// through: it holds this repository and is up to date.
			if res != nil && res.OK && s.remoteCheckDue() {
				if cr := s.checkRemoteOnce(ctx); cr != nil {
					s.recordRemoteCheck(*cr)
				}
			}
			s.offMu.Lock()
			if !s.offAgain || s.stopping() {
				s.offRunning, s.offPhase = false, ""
				s.offMu.Unlock()
				return
			}
			s.offAgain = false
			s.offMu.Unlock()
		}
	}()
}

func (s *BackupService) setUploadPhase(p string) {
	s.offMu.Lock()
	s.offPhase = p
	s.offMu.Unlock()
}

// uploadOnce copies the repository to the remote. It returns nil when there
// is nothing to report (no remote, or the service is stopping).
func (s *BackupService) uploadOnce(ctx context.Context) *OffsiteResult {
	cfg := s.cfg()
	remote := strings.TrimSpace(cfg.RcloneRemote)
	if remote == "" || ctx.Err() != nil {
		return nil
	}
	started := s.now()
	res := &OffsiteResult{At: started.UTC(), Remote: remote}
	err := s.mirror(ctx, cfg, remote, res)
	res.DurationMS = s.now().Sub(started).Milliseconds()
	if err != nil {
		if ctx.Err() != nil {
			return nil // a shutdown; the next start or job uploads again
		}
		res.Error = err.Error()
		return res
	}
	res.OK = true
	return res
}

// offsiteRclone returns the backup folder and a runner of rclone with the
// configured config file that reports its progress as the upload phase.
func (s *BackupService) offsiteRclone(ctx context.Context, cfg config.Backup) (*FileRepo, func(string, ...string) ([]byte, error), error) {
	repo, err := s.repo()
	if err != nil {
		return nil, nil, err
	}
	fr, ok := repo.(*FileRepo)
	if !ok {
		return nil, nil, errors.New("the off-box copy needs a backup folder")
	}
	run := s.rclone
	if run == nil {
		run = execRclone
	}
	base := []string{}
	if c := strings.TrimSpace(cfg.RcloneConfig); c != "" {
		base = append(base, "--config", c)
	}
	rclone := func(phase string, args ...string) ([]byte, error) {
		s.setUploadPhase(phase)
		return run(ctx, append(append([]string{}, base...), args...), func(line string) {
			if i := strings.Index(line, "Transferred:"); i >= 0 {
				s.setUploadPhase(phase + ": " + strings.TrimSpace(line[i+len("Transferred:"):]))
			}
		})
	}
	return fr, rclone, nil
}

func (s *BackupService) mirror(ctx context.Context, cfg config.Backup, remote string, res *OffsiteResult) error {
	fr, rclone, err := s.offsiteRclone(ctx, cfg)
	if err != nil {
		return err
	}
	rpath := func(sub string) string {
		if strings.HasSuffix(remote, ":") || strings.HasSuffix(remote, "/") {
			return remote + sub
		}
		return remote + "/" + sub
	}

	// 1. The remote holds this repository, or none yet.
	local, err := os.ReadFile(filepath.Join(fr.Dir(), "repo.json"))
	if err != nil {
		return err
	}
	var mine repoMeta
	if err := json.Unmarshal(local, &mine); err != nil {
		return fmt.Errorf("repo.json is unreadable: %w", err)
	}
	theirs, err := rclone("checking the remote", "cat", rpath("repo.json"))
	switch {
	case rcloneNotFound(err):
		if _, err := rclone("starting the remote copy", "copyto", filepath.Join(fr.Dir(), "repo.json"), rpath("repo.json")); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		var m repoMeta
		if json.Unmarshal(theirs, &m) != nil || !m.CreatedAt.Equal(mine.CreatedAt) {
			return fmt.Errorf("%s already holds a different backup repository; choose an empty folder for the off-box copy", remote)
		}
	}

	// 2. What to copy: the snapshots there are now and the blobs they use.
	blobFiles, snapFiles, live, err := fr.offsiteFiles(ctx)
	if err != nil {
		return err
	}
	res.Snapshots, res.Blobs = len(snapFiles), len(blobFiles)

	copyList := func(phase string, files []string) error {
		list, cleanup, err := writeList(files)
		if err != nil {
			return err
		}
		defer cleanup()
		args := []string{"copy", fr.Dir(), remote, "--files-from-raw", list, "--ignore-existing",
			"--stats", offsiteStats, "--stats-one-line", "--stats-log-level", "NOTICE"}
		if bw := strings.TrimSpace(cfg.RcloneBwlimit); bw != "" {
			args = append(args, "--bwlimit", bw)
		}
		_, err = rclone(phase, args...)
		return err
	}
	if err := copyList("uploading blobs", blobFiles); err != nil {
		return err
	}
	if err := copyList("uploading snapshot list", snapFiles); err != nil {
		return err
	}

	// 3. Delete what the local repository no longer has: manifests first,
	// then blobs no copied manifest uses.
	remoteSnaps, err := rcloneList(rclone, rpath("snapshots"))
	if err != nil {
		return err
	}
	keepSnap := map[string]bool{}
	for _, f := range snapFiles {
		keepSnap[strings.TrimPrefix(f, "snapshots/")] = true
	}
	var delSnaps []string
	for _, f := range remoteSnaps {
		if !keepSnap[f] {
			delSnaps = append(delSnaps, "snapshots/"+f)
		}
	}
	if len(delSnaps) > maxOffsiteSnapshotDeletes {
		return fmt.Errorf("the off-box copy would delete %d snapshots from %s; it deletes at most %d at once, so nothing was deleted. Check the local backup folder", len(delSnaps), remote, maxOffsiteSnapshotDeletes)
	}
	remoteBlobs, err := rcloneList(rclone, rpath("blobs"))
	if err != nil {
		return err
	}
	var delBlobs []string
	for _, f := range remoteBlobs {
		name := filepath.Base(f)
		sha := strings.TrimSuffix(name, filepath.Ext(name))
		if _, ok := live[sha]; !ok {
			delBlobs = append(delBlobs, "blobs/"+f)
		}
	}
	deleteList := func(phase string, files []string) error {
		if len(files) == 0 {
			return nil
		}
		list, cleanup, err := writeList(files)
		if err != nil {
			return err
		}
		defer cleanup()
		_, err = rclone(phase, "delete", remote, "--files-from-raw", list)
		return err
	}
	if err := deleteList("removing deleted snapshots", delSnaps); err != nil {
		return err
	}
	if err := deleteList("removing unused blobs", delBlobs); err != nil {
		return err
	}
	res.Deleted = len(delSnaps) + len(delBlobs)
	return nil
}

// offsiteFiles lists the files the remote copy holds, relative to the
// backup folder: the blobs the complete snapshots use (live, by sha) and
// the snapshots' manifests.
func (r *FileRepo) offsiteFiles(ctx context.Context) (blobFiles, snapFiles []string, live map[string]struct{}, err error) {
	snaps, _, err := r.loadSnapshots(ctx, true)
	if err != nil {
		return nil, nil, nil, err
	}
	live = map[string]struct{}{}
	for _, sn := range snaps {
		if sn.Result == ResultPartial {
			// A run in progress rewrites its partial manifest when it
			// finishes, and the remote copy never overwrites: only
			// complete snapshots go.
			continue
		}
		if err := r.snapshotShas(ctx, sn, live); err != nil {
			return nil, nil, nil, err
		}
		p, err := r.snapshotPath(sn.ID)
		if err != nil {
			return nil, nil, nil, err
		}
		snapFiles = append(snapFiles, relSlash(r.Dir(), p))
	}
	for sha := range live {
		p, _, err := r.blobPath(sha)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("the local backup folder is missing blob %s; run a check before copying it off-box", sha)
		}
		blobFiles = append(blobFiles, relSlash(r.Dir(), p))
	}
	sort.Strings(blobFiles)
	return blobFiles, snapFiles, live, nil
}

// rcloneList lists the files under path, recursively; a path that does not
// exist is empty.
func rcloneList(rclone func(string, ...string) ([]byte, error), path string) ([]string, error) {
	out, err := rclone("listing the remote", "lsf", "-R", "--files-only", path)
	if rcloneNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var files []string
	for _, line := range strings.Split(string(out), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			files = append(files, line)
		}
	}
	return files, nil
}

// writeList writes one path per line to a temporary file for --files-from.
func writeList(files []string) (string, func(), error) {
	f, err := os.CreateTemp("", "decypharr-offsite-*.txt")
	if err != nil {
		return "", nil, err
	}
	_, werr := f.WriteString(strings.Join(files, "\n") + "\n")
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(f.Name())
		return "", nil, werr
	}
	return f.Name(), func() { _ = os.Remove(f.Name()) }, nil
}

func relSlash(base, p string) string {
	rel, err := filepath.Rel(base, p)
	if err != nil {
		return p
	}
	return filepath.ToSlash(rel)
}

// recordUpload keeps the result in memory and in the repository, and
// notifies a failure.
func (s *BackupService) recordUpload(res OffsiteResult) {
	s.offMu.Lock()
	s.offLast, s.offLoaded = &res, true
	s.offMu.Unlock()
	if repo, err := s.repo(); err == nil {
		if fr, ok := repo.(*FileRepo); ok {
			if err := writeJSONFile(filepath.Join(fr.Dir(), "index", offsiteFile), res); err != nil {
				s.log.Warn().Err(err).Msg("Off-box copy result was not saved")
			}
		}
	}
	if res.OK {
		s.log.Info().Str("remote", res.Remote).Int("snapshots", res.Snapshots).Int("deleted", res.Deleted).
			Int64("ms", res.DurationMS).Msg("Backup copied off-box")
		return
	}
	s.log.Error().Str("remote", res.Remote).Str("error", res.Error).Msg("Off-box copy failed")
	if s.cfg().Notify.OnFailure {
		s.notify(config.EventBackupFailed, "error", "The off-box copy to "+res.Remote+" failed: "+res.Error, nil)
	}
}

// loadUpload returns the last upload, reading it from the repository once.
func (s *BackupService) loadUpload(repo Repo) *OffsiteResult {
	s.offMu.Lock()
	if s.offLoaded {
		r := s.offLast
		s.offMu.Unlock()
		return r
	}
	s.offMu.Unlock()
	var res *OffsiteResult
	if fr, ok := repo.(*FileRepo); ok {
		if data, err := os.ReadFile(filepath.Join(fr.Dir(), "index", offsiteFile)); err == nil {
			var r OffsiteResult
			if json.Unmarshal(data, &r) == nil {
				res = &r
			}
		}
	}
	s.offMu.Lock()
	s.offLast, s.offLoaded = res, true
	s.offMu.Unlock()
	return res
}

// offsiteStatus builds the Backups page line; nil when no remote is set.
func (s *BackupService) offsiteStatus(cfg config.Backup, repo Repo) *OffsiteStatus {
	remote := strings.TrimSpace(cfg.RcloneRemote)
	if remote == "" {
		return nil
	}
	st := &OffsiteStatus{Remote: remote, RemoteType: s.remoteType(cfg, remote)}
	if repo != nil {
		st.Last = s.loadUpload(repo)
		st.Check = s.loadRemoteCheck(repo)
	}
	s.offMu.Lock()
	st.Running, st.Phase = s.offRunning, s.offPhase
	s.offMu.Unlock()
	return st
}

// remoteType is the rclone backend of the remote, looked up in the
// background once per remote and config file (the status must not wait on
// rclone).
func (s *BackupService) remoteType(cfg config.Backup, remote string) string {
	name, _, ok := strings.Cut(remote, ":")
	if !ok || name == "" {
		return "local"
	}
	key := strings.TrimSpace(cfg.RcloneConfig) + "\x00" + name
	s.offMu.Lock()
	defer s.offMu.Unlock()
	if t, ok := s.offTypes[key]; ok {
		return t
	}
	s.offTypes[key] = ""
	go func() {
		run := s.rclone
		if run == nil {
			run = execRclone
		}
		args := []string{"listremotes", "--long"}
		if c := strings.TrimSpace(cfg.RcloneConfig); c != "" {
			args = append([]string{"--config", c}, args...)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		out, err := run(ctx, args, nil)
		t := "unknown"
		if err == nil {
			for _, line := range strings.Split(string(out), "\n") {
				f := strings.Fields(line)
				if len(f) >= 2 && strings.TrimSuffix(f[0], ":") == name {
					t = f[1]
				}
			}
		}
		s.offMu.Lock()
		s.offTypes[key] = t
		s.offMu.Unlock()
	}()
	return ""
}

// uploadIfBehind starts an upload after start-up when the last one failed,
// or is older than the newest snapshot.
func (s *BackupService) uploadIfBehind(ctx context.Context) {
	if strings.TrimSpace(s.cfg().RcloneRemote) == "" {
		return
	}
	repo, err := s.repo()
	if err != nil {
		return
	}
	infos, err := repo.ListSnapshots(ctx)
	if err != nil || len(infos) == 0 {
		return
	}
	last := s.loadUpload(repo)
	if last == nil || !last.OK || last.At.Before(infos[0].CreatedAt) {
		s.upload()
	}
}

// requestRemoteCheck has the remote checked after the next upload, which it
// starts. The local check calls it, so the remote is checked on its schedule.
func (s *BackupService) requestRemoteCheck() {
	if strings.TrimSpace(s.cfg().RcloneRemote) == "" {
		return
	}
	if _, err := s.repo(); err != nil {
		return
	}
	s.offMu.Lock()
	s.offCheckWanted = true
	s.offMu.Unlock()
	s.upload()
}

// remoteCheckDue reports whether the remote is checked after this upload:
// the local check asked for it, or the last remote check is a week old.
func (s *BackupService) remoteCheckDue() bool {
	s.offMu.Lock()
	wanted := s.offCheckWanted
	s.offMu.Unlock()
	if wanted {
		return true
	}
	repo, err := s.repo()
	if err != nil {
		return false
	}
	last := s.loadRemoteCheck(repo)
	return last == nil || s.now().Sub(last.At) >= offsiteCheckEvery
}

// checkRemoteOnce checks the remote. It returns nil when there is nothing
// to report (no remote, or the service is stopping).
func (s *BackupService) checkRemoteOnce(ctx context.Context) *OffsiteCheck {
	cfg := s.cfg()
	remote := strings.TrimSpace(cfg.RcloneRemote)
	if remote == "" || ctx.Err() != nil {
		return nil
	}
	started := s.now()
	res := &OffsiteCheck{At: started.UTC(), Remote: remote}
	err := s.checkRemote(ctx, cfg, remote, res)
	res.DurationMS = s.now().Sub(started).Milliseconds()
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		res.Error = err.Error()
		return res
	}
	res.OK = true
	return res
}

func (s *BackupService) checkRemote(ctx context.Context, cfg config.Backup, remote string, res *OffsiteCheck) error {
	fr, rclone, err := s.offsiteRclone(ctx, cfg)
	if err != nil {
		return err
	}
	blobFiles, snapFiles, _, err := fr.offsiteFiles(ctx)
	if err != nil {
		return err
	}
	var extra []string
	if bw := strings.TrimSpace(cfg.RcloneBwlimit); bw != "" {
		extra = []string{"--bwlimit", bw}
	}

	// Every file by size: this only lists the remote.
	files := append(append([]string{}, blobFiles...), snapFiles...)
	res.Files = len(files)
	bad, unchecked, err := rcloneCheck(rclone, "checking the remote copy", fr.Dir(), remote, files, "--size-only")
	if err != nil {
		return err
	}
	// A sample of the other blobs, downloaded.
	skip := map[string]struct{}{}
	for f := range bad {
		skip[f] = struct{}{}
	}
	for f := range unchecked {
		skip[f] = struct{}{}
	}
	sample, sampleBytes := sampleBlobs(fr.Dir(), blobFiles, skip, offsiteSampleBytes)
	res.Sampled, res.SampledBytes = len(sample), sampleBytes
	more, moreUnchecked, err := rcloneCheck(rclone, "downloading a sample of the remote copy", fr.Dir(), remote, sample,
		append([]string{"--download"}, extra...)...)
	if err != nil {
		return err
	}
	for f := range more {
		bad[f] = struct{}{}
	}
	for f := range moreUnchecked {
		unchecked[f] = struct{}{}
	}
	res.Damaged = len(bad)
	// A file rclone could not compare (a failed read or download) is not
	// known to be damaged: it is named and fails the check, and is not
	// uploaded again.
	uncheckedErr := func() error {
		for _, f := range sortedKeys(unchecked) {
			res.addProblem("could not be compared: " + f)
		}
		if len(unchecked) > 0 {
			return fmt.Errorf("rclone could not compare %d files with the remote copy; the next check tries again", len(unchecked))
		}
		return nil
	}
	if len(bad) == 0 {
		return uncheckedErr()
	}

	// Upload again what the local folder holds intact; never copy a
	// damaged local file over the remote one.
	var upBlobs, upSnaps, localBad []string
	for _, f := range sortedKeys(bad) {
		switch {
		case !fr.offsiteFileIntact(ctx, f):
			if ctx.Err() != nil {
				return ctx.Err()
			}
			localBad = append(localBad, f)
		case strings.HasPrefix(f, "snapshots/"):
			upSnaps = append(upSnaps, f)
		default:
			upBlobs = append(upBlobs, f)
		}
	}
	for _, f := range upBlobs {
		res.addProblem("damaged on the remote: " + f)
	}
	for _, f := range upSnaps {
		res.addProblem("damaged on the remote: " + f)
	}
	for _, f := range localBad {
		res.addProblem("damaged in the local folder too, not uploaded: " + f)
	}
	s.log.Warn().Str("remote", remote).Int("damaged", len(bad)).Int("local_damaged", len(localBad)).
		Msg("Off-box copy check found damaged files")
	reupload := func(phase string, list []string) error {
		if len(list) == 0 {
			return nil
		}
		listFile, cleanup, err := writeList(list)
		if err != nil {
			return err
		}
		defer cleanup()
		// --ignore-times: a file of the same size and time but other
		// bytes is copied too.
		args := []string{"copy", fr.Dir(), remote, "--files-from-raw", listFile, "--ignore-times",
			"--stats", offsiteStats, "--stats-one-line", "--stats-log-level", "NOTICE"}
		_, err = rclone(phase, append(args, extra...)...)
		return err
	}
	// Blobs before manifests, as in the upload.
	if err := reupload("uploading damaged blobs again", upBlobs); err != nil {
		return err
	}
	if err := reupload("uploading damaged snapshot list again", upSnaps); err != nil {
		return err
	}
	res.Reuploaded = len(upBlobs) + len(upSnaps)
	if len(localBad) > 0 {
		return fmt.Errorf("%d damaged files on the remote are damaged in the local backup folder too and were not uploaded; run a backup check", len(localBad))
	}
	return uncheckedErr()
}

func (c *OffsiteCheck) addProblem(p string) {
	if len(c.Problems) < maxOffsiteCheckProblems {
		c.Problems = append(c.Problems, p)
	}
}

// rcloneCheck compares files (relative to src) between src and dst one
// way, with mode ("--size-only" or "--download") and any further flags. It
// returns the files that differ or are missing on dst (bad) and those rclone
// could not compare (unchecked). rclone exits non-zero when it finds any;
// that is an error only when it names no file.
func rcloneCheck(rclone func(string, ...string) ([]byte, error), phase, src, dst string, files []string, mode ...string) (bad, unchecked map[string]struct{}, err error) {
	bad, unchecked = map[string]struct{}{}, map[string]struct{}{}
	if len(files) == 0 {
		return bad, unchecked, nil
	}
	list, cleanup, err := writeList(files)
	if err != nil {
		return nil, nil, err
	}
	defer cleanup()
	dir, err := os.MkdirTemp("", "decypharr-offsite-check-*")
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	outs := []string{filepath.Join(dir, "differ"), filepath.Join(dir, "missing"), filepath.Join(dir, "error")}
	args := append([]string{"check", src, dst, "--one-way"}, mode...)
	args = append(args, "--files-from-raw", list, "--differ", outs[0], "--missing-on-dst", outs[1], "--error", outs[2])
	_, runErr := rclone(phase, args...)
	for i, o := range outs {
		data, err := os.ReadFile(o)
		if err != nil {
			continue
		}
		into := bad
		if i == 2 {
			into = unchecked
		}
		for _, line := range strings.Split(string(data), "\n") {
			if line = strings.TrimSpace(line); line != "" {
				into[filepath.ToSlash(line)] = struct{}{}
			}
		}
	}
	if runErr != nil && len(bad) == 0 && len(unchecked) == 0 {
		return nil, nil, runErr
	}
	return bad, unchecked, nil
}

// sampleBlobs picks blobs at random, skipping those in skip, until their
// local sizes reach limit; the first one is taken whatever its size.
func sampleBlobs(dir string, blobFiles []string, skip map[string]struct{}, limit int64) ([]string, int64) {
	var sample []string
	var total int64
	for _, i := range mrand.Perm(len(blobFiles)) {
		f := blobFiles[i]
		if _, ok := skip[f]; ok {
			continue
		}
		fi, err := os.Stat(filepath.Join(dir, filepath.FromSlash(f)))
		if err != nil {
			continue
		}
		if len(sample) > 0 && total+fi.Size() > limit {
			continue
		}
		sample = append(sample, f)
		total += fi.Size()
	}
	sort.Strings(sample)
	return sample, total
}

// offsiteFileIntact reports whether the local file at rel (a blob or a
// manifest, relative to the folder) reads back whole: a blob decompresses
// to its hash, a manifest loads.
func (r *FileRepo) offsiteFileIntact(ctx context.Context, rel string) bool {
	name := path.Base(rel)
	switch {
	case strings.HasPrefix(rel, "blobs/"):
		sha := name
		if i := strings.IndexByte(sha, '.'); i >= 0 {
			sha = sha[:i]
		}
		if !validSHA(sha) {
			return false
		}
		if p, _, err := r.blobPath(sha); err != nil || relSlash(r.Dir(), p) != rel {
			return false
		}
		return r.blobHashes(ctx, sha, nil)
	case strings.HasPrefix(rel, "snapshots/") && strings.HasSuffix(name, ".json"+extZstd):
		_, err := r.ReadSnapshot(ctx, strings.TrimSuffix(name, ".json"+extZstd))
		return err == nil
	}
	return false
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// recordRemoteCheck keeps the result in memory and in the repository, and
// notifies a failure.
func (s *BackupService) recordRemoteCheck(res OffsiteCheck) {
	s.offMu.Lock()
	s.offCheck, s.offCheckLoaded, s.offCheckWanted = &res, true, false
	s.offMu.Unlock()
	if repo, err := s.repo(); err == nil {
		if fr, ok := repo.(*FileRepo); ok {
			if err := writeJSONFile(filepath.Join(fr.Dir(), "index", offsiteCheckFile), res); err != nil {
				s.log.Warn().Err(err).Msg("Off-box copy check result was not saved")
			}
		}
	}
	if res.OK {
		s.log.Info().Str("remote", res.Remote).Int("files", res.Files).Int("sampled", res.Sampled).
			Int("reuploaded", res.Reuploaded).Int64("ms", res.DurationMS).Msg("Off-box copy checked")
		return
	}
	s.log.Error().Str("remote", res.Remote).Str("error", res.Error).Msg("Off-box copy check failed")
	if s.cfg().Notify.OnFailure {
		s.notify(config.EventBackupFailed, "error", "The check of the off-box copy at "+res.Remote+" failed: "+res.Error, nil)
	}
}

// loadRemoteCheck returns the last remote check, reading it from the
// repository once.
func (s *BackupService) loadRemoteCheck(repo Repo) *OffsiteCheck {
	s.offMu.Lock()
	if s.offCheckLoaded {
		r := s.offCheck
		s.offMu.Unlock()
		return r
	}
	s.offMu.Unlock()
	var res *OffsiteCheck
	if fr, ok := repo.(*FileRepo); ok {
		if data, err := os.ReadFile(filepath.Join(fr.Dir(), "index", offsiteCheckFile)); err == nil {
			var r OffsiteCheck
			if json.Unmarshal(data, &r) == nil {
				res = &r
			}
		}
	}
	s.offMu.Lock()
	if !s.offCheckLoaded {
		s.offCheck, s.offCheckLoaded = res, true
	}
	r := s.offCheck
	s.offMu.Unlock()
	return r
}
