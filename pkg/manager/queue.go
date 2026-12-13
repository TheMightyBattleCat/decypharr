package manager

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

type ImportType string

const (
	ImportTypeQBit    ImportType = "qbit"
	ImportTypeAPI     ImportType = "api"
	ImportTypeSABnzbd ImportType = "sabnzbd"
	ImportTypeWatch   ImportType = "watch"
	ImportSwitcher    ImportType = "switcher"
)

type ImportRequest struct {
	Name             string                `json:"name"`
	NZBContent       []byte                `json:"-"`
	Id               string                `json:"id"`
	DownloadFolder   string                `json:"downloadFolder"`
	SelectedDebrid   string                `json:"debrid"`
	Magnet           *utils.Magnet         `json:"magnet"`
	Arr              *arr.Arr              `json:"arr"`
	Action           config.DownloadAction `json:"action"`
	DownloadUncached *bool                 `json:"downloadUncached"`
	CallBackUrl      string                `json:"callBackUrl"`
	SkipMultiSeason  bool                  `json:"skip_multi_season"`

	Status      string    `json:"status"`
	CompletedAt time.Time `json:"completedAt"`
	Error       string    `json:"error,omitempty"`

	Type  ImportType `json:"type"`
	Async bool       `json:"async"`
}

func NewTorrentRequest(debrid string, downloadFolder string, magnet *utils.Magnet, arr *arr.Arr, action config.DownloadAction, downloadUncached *bool, callBackUrl string, importType ImportType, skipMultiSeason bool) *ImportRequest {

	return &ImportRequest{
		Id:               uuid.New().String(),
		Status:           "started",
		DownloadFolder:   downloadFolder,
		SelectedDebrid:   cmp.Or(arr.SelectedDebrid, debrid), // Use debrid from arr if available
		Magnet:           magnet,
		Arr:              arr,
		Action:           action,
		DownloadUncached: downloadUncached,
		CallBackUrl:      callBackUrl,
		Type:             importType,
		SkipMultiSeason:  skipMultiSeason,
	}
}

// A "{{password}}" in name is moved into the NZB as a password meta, so
// the stored NZB keeps it and the name used for folders and logs does not.
func NewNZBRequest(name, downloadFolder string, nzbContent []byte, arr *arr.Arr, action config.DownloadAction, callBackUrl string, importType ImportType, skipMultiSeason bool) *ImportRequest {
	name, nzbContent = parser.MovePasswordIntoNZB(name, nzbContent)
	return &ImportRequest{
		Name:            name,
		Id:              uuid.New().String(),
		Status:          "started",
		DownloadFolder:  downloadFolder,
		SelectedDebrid:  "usenet", // NZB imports always use usenet
		NZBContent:      nzbContent,
		Arr:             arr,
		Action:          action,
		CallBackUrl:     callBackUrl,
		Type:            importType,
		SkipMultiSeason: skipMultiSeason,
	}
}

type Queue struct {
	storage            *storage.Storage
	logger             zerolog.Logger
	removeStalledAfter time.Duration
}

func newQueue(storage *storage.Storage, removeStalledAfterStr string) *Queue {
	q := &Queue{
		storage: storage,
		logger:  logger.New("queue"),
	}

	if removeStalledAfterStr != "" {
		// A value that does not parse leaves the job off: read as 0 it
		// would remove every row the moment it is listed.
		removeStalledAfter, err := utils.ParseDuration(removeStalledAfterStr)
		switch {
		case err != nil:
			q.logger.Error().Err(err).Str("remove_stalled_after", removeStalledAfterStr).
				Msg("remove_stalled_after does not parse: stalled downloads are not removed")
		case removeStalledAfter <= 0:
			q.logger.Error().Str("remove_stalled_after", removeStalledAfterStr).
				Msg("remove_stalled_after is not above zero: stalled downloads are not removed")
		default:
			q.removeStalledAfter = removeStalledAfter
		}
	}

	return q
}

func (q *Queue) Add(torrent *storage.Entry) error {
	return q.storage.AddQueue(torrent)
}

func (q *Queue) GetTorrent(infohash string) (*storage.Entry, error) {
	return q.storage.GetQueued(infohash)
}

func (q *Queue) deleteEntryFiles(entry *storage.Entry) {
	q.deleteEntryFilesExcept(entry, nil)
}

// removeStagedNZB removes the NZB file decypharr staged for a queue row. It
// is not part of the download, so a delete that keeps the files removes it too.
func (q *Queue) removeStagedNZB(entry *storage.Entry) {
	if entry.IsNZB() && entry.Magnet != "" {
		if staged := filepath.Clean(entry.Magnet); filepath.Ext(staged) == ".queued" &&
			filepath.Dir(staged) == filepath.Join(config.GetMainPath(), "usenet", "nzbs") {
			_ = os.Remove(staged)
		} else {
			q.logger.Warn().Str("entry", entry.Name).Str("path", entry.Magnet).
				Msg("Not deleting the NZB: it is not a staged NZB file")
		}
	}
}

// deleteEntryFilesExcept is deleteEntryFiles for a delete that removes
// several rows at once: going reports the other rows of the same delete,
// whose queue rows and stored entries do not keep a shared download folder.
func (q *Queue) deleteEntryFilesExcept(entry *storage.Entry, going func(*storage.Entry) bool) {
	q.removeStagedNZB(entry)
	downloadedPath, err := entryRemovablePath(entry)
	if err != nil {
		// Only worth a warning when something is there: a watched NZB (no
		// category, action none) never creates its folder.
		if _, statErr := os.Lstat(entry.DownloadPath()); statErr == nil {
			q.logger.Warn().Err(err).Str("entry", entry.Name).Msg("Not deleting the download folder")
		}
		return
	}
	if sharers := q.downloadPathSharers(entry, downloadedPath, going); len(sharers) > 0 {
		removed := removeOwnLinks(entry, downloadedPath, sharers)
		q.logger.Info().Str("entry", entry.Name).Str("path", downloadedPath).Int("links_removed", removed).
			Str("kept_for", sharers[0].Name).Msg("Download folder is used by another download of this name: removed only this download's links")
		return
	}
	if err := os.RemoveAll(downloadedPath); err != nil {
		q.logger.Error().Err(err).Str("path", downloadedPath).Msg("Failed to delete downloaded file")
	}
}

// downloadPathSharers lists the other downloads whose folder is p: queue
// rows and stored entries with another InfoHash, the same DownloadPath and
// no failed state. Every grab of one release name gets the folder
// <category folder>/<name>, so a re-grab's links sit in the folder an
// earlier failed grab of that name also names. skip leaves out the rows
// and stored entries the same delete removes. A row whose queue row failed
// is skipped together with its stored entry.
func (q *Queue) downloadPathSharers(entry *storage.Entry, p string, skip func(*storage.Entry) bool) []*storage.Entry {
	if q == nil || q.storage == nil {
		return nil
	}
	seen := map[string]bool{strings.ToLower(entry.InfoHash): true}
	var out []*storage.Entry
	consider := func(e *storage.Entry, going bool) {
		if e == nil {
			return
		}
		key := strings.ToLower(e.InfoHash)
		if seen[key] {
			return
		}
		if going || e.State == storage.EntryStateError {
			seen[key] = true
			return
		}
		if e.SavePath == "" || filepath.Clean(e.DownloadPath()) != p {
			return
		}
		seen[key] = true
		out = append(out, e)
	}
	queued, _ := q.storage.FilterQueued(nil)
	for _, e := range queued {
		consider(e, skip != nil && skip(e))
	}
	folder := utils.RemoveExtension(entry.Name)
	_ = q.storage.ForEachMeta(func(m *storage.EntryMetaInfo) error {
		if seen[strings.ToLower(m.InfoHash)] || utils.RemoveExtension(m.Name) != folder {
			return nil
		}
		if e, err := q.storage.Get(m.InfoHash); err == nil {
			consider(e, skip != nil && skip(e))
		}
		return nil
	})
	return out
}

// removeOwnLinks removes, from a download folder other downloads also use,
// the links this entry made: one per active file, each only while it is a
// symlink into this entry's mount folder, and never one a sharer with the
// same mount folder also has a file of that name for (with folders named
// after the release, the two links are the same). The folder stays. It
// returns how many links it removed.
func removeOwnLinks(entry *storage.Entry, dir string, sharers []*storage.Entry) int {
	mountRoot := config.Get().Mount.MountPath
	if mountRoot == "" {
		return 0
	}
	own := filepath.Join(mountRoot, EntryAllFolder, entry.GetFolder())
	removed := 0
	for _, f := range entry.GetActiveFiles() {
		if f == nil || !utils.IsPathElement(f.Name) || sharerHasLink(sharers, mountRoot, own, f.Name) {
			continue
		}
		link := filepath.Join(dir, f.Name)
		if fi, err := os.Lstat(link); err != nil || fi.Mode()&os.ModeSymlink == 0 {
			continue
		}
		target, err := os.Readlink(link)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(own, filepath.Clean(target))
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		if os.Remove(link) == nil {
			removed++
		}
	}
	return removed
}

func sharerHasLink(sharers []*storage.Entry, mountRoot, own, name string) bool {
	for _, s := range sharers {
		if s.Files[name] == nil || s.Files[name].Deleted {
			continue
		}
		if filepath.Join(mountRoot, EntryAllFolder, s.GetFolder()) == own {
			return true
		}
	}
	return false
}

// entryDownloadPath is entry.DownloadPath() once it is known to be one
// release folder inside the entry's category folder (SavePath), the only
// folder a delete may remove or an import may create. It refuses a name
// that is empty, "." or "..", or holds a separator (the path would be the
// category folder, a folder above it, or one elsewhere), and a SavePath
// that is not a folder below another (empty, "/" or a dot name).
func entryDownloadPath(entry *storage.Entry) (string, error) {
	if entry.SavePath == "" {
		return "", fmt.Errorf("entry %q has no save path", entry.Name)
	}
	save := filepath.Clean(entry.SavePath)
	if b := filepath.Base(save); b == "." || b == ".." || b == string(filepath.Separator) {
		return "", fmt.Errorf("save path %q is not a category folder", entry.SavePath)
	}
	p := filepath.Clean(entry.DownloadPath())
	if b := filepath.Base(p); filepath.Dir(p) != save || b == "." || b == ".." {
		return "", fmt.Errorf("release name %q is not one folder name inside %q", entry.Name, save)
	}
	return p, nil
}

// entryRemovablePath is entryDownloadPath for a delete, which also needs
// the category folder to be a real one: not download_folder itself (an
// empty or "." category puts the release folder beside the category
// folders, so a release named like a category would take that whole
// category), and either inside download_folder or named by the entry's own
// category (the UI import may pick its own download folder). A category
// such as ".." stored before categories were checked fails both. For a
// season nested in its pack's folder the category folder is the one above
// SavePath.
func entryRemovablePath(entry *storage.Entry) (string, error) {
	p, err := entryDownloadPath(entry)
	if err != nil {
		return "", err
	}
	save := entryCategoryFolder(entry)
	inside := false
	if root := config.Get().DownloadFolder; root != "" {
		root = filepath.Clean(root)
		if save == root {
			return "", fmt.Errorf("release %q has no category folder inside %q", entry.Name, root)
		}
		_, err := utils.Within(root, save, false)
		inside = err == nil
	}
	if !inside && (!utils.IsPathElement(entry.Category) || filepath.Base(save) != entry.Category) {
		return "", fmt.Errorf("save path %q is neither inside the download folder nor the folder of category %q", save, entry.Category)
	}
	return p, nil
}

func (q *Queue) wrapCleanupWithFileDelete(cleanup func(t *storage.Entry) error) func(*storage.Entry) error {
	return func(entry *storage.Entry) error {
		q.deleteEntryFiles(entry)
		if cleanup != nil {
			return cleanup(entry)
		}
		return nil
	}
}

func (q *Queue) wrapCleanupWithStagedNZBDelete(cleanup func(t *storage.Entry) error) func(*storage.Entry) error {
	return func(entry *storage.Entry) error {
		q.removeStagedNZB(entry)
		if cleanup != nil {
			return cleanup(entry)
		}
		return nil
	}
}

// Delete removes the queue row infohash and, for a multi-season pack, the
// rows of the seasons split out of it (the Arr knows only the pack's row, so
// nothing else would ever remove them). Each season row gets the same file
// delete and cleanup; they go even when the pack's row is already gone, and
// removing any of them then counts as success.
func (q *Queue) Delete(infohash string, deleteFiles bool, cleanup func(t *storage.Entry) error) error {
	seasons, _ := q.storage.FilterQueued(func(e *storage.Entry) bool {
		return infohash != "" && strings.EqualFold(SplitSeasonParentID(e), infohash)
	})
	if deleteFiles {
		cleanup = q.wrapCleanupWithFileDelete(cleanup)
	} else {
		cleanup = q.wrapCleanupWithStagedNZBDelete(cleanup)
	}
	err := q.storage.DeleteQueued(infohash, cleanup)
	removed := 0
	for _, s := range seasons {
		serr := q.storage.DeleteQueued(s.InfoHash, cleanup)
		if serr == nil {
			removed++
		} else if !errors.Is(serr, appendstore.ErrKeyNotFound) {
			q.logger.Warn().Err(serr).Str("entry", s.Name).Str("pack", infohash).Msg("Failed to delete a season of a deleted pack")
		}
	}
	if removed > 0 && errors.Is(err, appendstore.ErrKeyNotFound) {
		return nil
	}
	return err
}

// splitSeasonRows lists the queue rows split out of a pack row isPack
// reports.
func (q *Queue) splitSeasonRows(isPack func(*storage.Entry) bool) []*storage.Entry {
	all, err := q.storage.FilterQueued(nil)
	if err != nil {
		return nil
	}
	packs := map[string]bool{}
	for _, e := range all {
		if isPack(e) {
			packs[strings.ToLower(e.InfoHash)] = true
		}
	}
	var out []*storage.Entry
	for _, e := range all {
		if id := SplitSeasonParentID(e); id != "" && packs[strings.ToLower(id)] {
			out = append(out, e)
		}
	}
	return out
}

func (q *Queue) DeleteWhere(category string, protocol config.Protocol, state storage.TorrentState, hashes []string, cleanup func(t *storage.Entry) error) error {
	res, err := q.DeleteWhereResult(category, protocol, state, hashes, cleanup)
	if err != nil {
		return err
	}
	return res.Err
}

// DeleteWhereResult is DeleteWhere reporting each row's outcome: the rows
// deleted, the rows that stayed, and the cleanups that failed. A returned
// error means nothing was attempted.
func (q *Queue) DeleteWhereResult(category string, protocol config.Protocol, state storage.TorrentState, hashes []string, cleanup func(t *storage.Entry) error) (storage.QueuedDeleteResult, error) {
	match := q.ListFilterFunc(category, protocol, state, hashes)
	if match != nil {
		// The seasons split out of a matched pack go with it (see Delete).
		if seasons := q.splitSeasonRows(match); len(seasons) > 0 {
			extra := make(map[string]bool, len(seasons))
			for _, s := range seasons {
				extra[strings.ToLower(s.InfoHash)] = true
			}
			rowMatch := match
			match = func(e *storage.Entry) bool { return rowMatch(e) || extra[strings.ToLower(e.InfoHash)] }
		}
	}
	rows, err := q.storage.FilterQueued(match)
	if err != nil {
		return storage.QueuedDeleteResult{}, err
	}
	// The storage deletes every record before the first cleanup, so by then
	// the rows this delete removed are those no longer queued. A row whose
	// delete failed is still there and keeps a folder it shares.
	var gone map[string]bool
	going := func(e *storage.Entry) bool {
		if gone == nil {
			gone = make(map[string]bool, len(rows))
			for _, row := range rows {
				if _, err := q.storage.GetQueued(row.InfoHash); err != nil {
					gone[strings.ToLower(row.InfoHash)] = true
				}
			}
		}
		return gone[strings.ToLower(e.InfoHash)]
	}
	return q.storage.DeleteWhereQueuedResult(match, func(entry *storage.Entry) error {
		q.deleteEntryFilesExcept(entry, going)
		if cleanup != nil {
			return cleanup(entry)
		}
		return nil
	}), nil
}

// DeleteStalled removes entries that made no progress for
// remove_stalled_after. Nothing is removed until restored (the restore of
// active downloads has finished), nor a row whose import runs
// (IsDownloading, or Status downloaded). pending reports whether a Queued
// entry still waits for a job worker; those are kept, and one that is not
// pending is stuck, for example in a provider "too many active downloads"
// retry loop. A torrent downloading on the provider with no seeders whose
// progress has not changed since the cutoff (LastProgressAt, set by the
// status pass) is stalled: removeFromProvider deletes the provider's copy
// once its row is deleted. Other rows are measured from AddedOn when they
// have no progress time.
func (q *Queue) DeleteStalled(restored bool, pending func(infoHash string) bool, removeFromProvider func(*storage.Entry)) error {
	if !restored || q.removeStalledAfter <= 0 {
		return nil
	}
	cutoff := time.Now().Add(-q.removeStalledAfter)
	return q.storage.DeleteWhereQueued(func(t *storage.Entry) bool {
		if t.IsDownloading || t.Status == debridTypes.TorrentStatusDownloaded {
			return false
		}
		since := t.LastProgressAt
		if since.IsZero() {
			since = t.AddedOn
		}
		if !since.Before(cutoff) {
			return false
		}
		if t.Status == debridTypes.TorrentStatusQueued && pending(t.InfoHash) {
			return false
		}
		if t.Status == debridTypes.TorrentStatusDownloading {
			// Only a torrent the status pass follows. An NZB being parsed
			// and a season split waiting for its import never had a pass;
			// a split shares its pack's placement, so a provider delete
			// would take the whole pack.
			return !t.IsNZB() && !t.LastProgressAt.IsZero() && t.Seeders == 0
		}
		// Torrent entries: not downloading, no seeders, no progress
		if t.Seeders == 0 && t.Progress == 0 {
			return true
		}
		// NZB entries stuck in error state with no progress
		if t.State == storage.EntryStateError && t.Progress == 0 {
			return true
		}
		return false
	}, func(t *storage.Entry) error {
		q.removeStagedNZB(t)
		if t.Status == debridTypes.TorrentStatusDownloading && removeFromProvider != nil {
			q.logger.Info().Str("entry", t.Name).Dur("remove_stalled_after", q.removeStalledAfter).
				Msg("Removing a download that made no progress")
			removeFromProvider(t)
		}
		return nil
	})
}

// RemovesStalled reports whether remove_stalled_after is set to a duration
// that parsed.
func (q *Queue) RemovesStalled() bool {
	return q.removeStalledAfter > 0
}

func (q *Queue) Update(torrent *storage.Entry) error {
	// Update the state here
	return q.storage.UpdateQueue(torrent)
}

func (q *Queue) ListFilterFunc(category string, protocol config.Protocol, state storage.TorrentState, hashes []string) func(*storage.Entry) bool {
	hashSet := make(map[string]struct{}, len(hashes))
	if len(hashes) > 0 {
		for _, h := range hashes {
			hashSet[strings.ToLower(h)] = struct{}{}
		}
	}

	var filterFunc func(*storage.Entry) bool
	if category != "" || len(hashes) != 0 || state != "" || protocol != config.ProtocolAll {
		filterFunc = func(t *storage.Entry) bool {
			if category != "" && t.Category != category {
				return false
			}
			if state != "" && t.State != state {
				return false
			}
			if len(hashSet) > 0 {
				if _, ok := hashSet[strings.ToLower(t.InfoHash)]; !ok {
					return false
				}
			}
			if protocol != config.ProtocolAll && t.Protocol != protocol {
				return false
			}
			return true
		}
	}
	return filterFunc
}

func (q *Queue) ListFilter(category string, protocol config.Protocol, state storage.TorrentState, hashes []string, sortBy string, reverse bool) []*storage.Entry {
	filterFunc := q.ListFilterFunc(category, protocol, state, hashes)
	torrents, err := q.storage.FilterQueued(filterFunc)
	if err != nil {
		// return empty list on error
		return []*storage.Entry{}
	}

	if sortBy != "" {
		sort.Slice(torrents, func(i, j int) bool {
			// If ascending is false, swap i and j to get descending order
			if !reverse {
				i, j = j, i
			}

			switch sortBy {
			case "name":
				return torrents[i].Name < torrents[j].Name
			case "size":
				return torrents[i].Size < torrents[j].Size
			case "added_on":
				return torrents[i].AddedOn.Before(torrents[j].AddedOn)
			case "completed", "downloaded":
				return torrents[i].CompletedAt.Before(*torrents[j].CompletedAt)
			case "progress":
				return torrents[i].Progress < torrents[j].Progress
			case "category":
				return torrents[i].Category < torrents[j].Category
			case "seeders":
				return torrents[i].Seeders < torrents[j].Seeders
			default:
				// Default sort by added_on
				return torrents[i].AddedOn.Before(torrents[j].AddedOn)
			}
		})
	}
	return torrents
}

func (q *Queue) UpdateWhere(predicate func(*storage.Entry) bool, updateFunc func(*storage.Entry) bool) error {
	return q.storage.UpdateWhereQueued(predicate, updateFunc)
}
