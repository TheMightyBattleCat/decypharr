package manager

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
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
		removeStalledAfter, err := utils.ParseDuration(removeStalledAfterStr)
		if err == nil {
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
	if entry.IsNZB() && entry.Magnet != "" {
		if staged := filepath.Clean(entry.Magnet); filepath.Ext(staged) == ".queued" &&
			filepath.Dir(staged) == filepath.Join(config.GetMainPath(), "usenet", "nzbs") {
			_ = os.Remove(staged)
		} else {
			q.logger.Warn().Str("entry", entry.Name).Str("path", entry.Magnet).
				Msg("Not deleting the NZB: it is not a staged NZB file")
		}
	}
	downloadedPath, err := entryRemovablePath(entry)
	if err != nil {
		// Only worth a warning when something is there: a watched NZB (no
		// category, action none) never creates its folder.
		if _, statErr := os.Lstat(entry.DownloadPath()); statErr == nil {
			q.logger.Warn().Err(err).Str("entry", entry.Name).Msg("Not deleting the download folder")
		}
		return
	}
	if err := os.RemoveAll(downloadedPath); err != nil {
		q.logger.Error().Err(err).Str("path", downloadedPath).Msg("Failed to delete downloaded file")
	}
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
// such as ".." stored before categories were checked fails both.
func entryRemovablePath(entry *storage.Entry) (string, error) {
	p, err := entryDownloadPath(entry)
	if err != nil {
		return "", err
	}
	save := filepath.Dir(p)
	inside := false
	if root := config.Get().DownloadFolder; root != "" {
		root = filepath.Clean(root)
		if save == root {
			return "", fmt.Errorf("release %q has no category folder inside %q", entry.Name, root)
		}
		rel, err := filepath.Rel(root, save)
		inside = err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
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

func (q *Queue) Delete(infohash string, deleteFiles bool, cleanup func(t *storage.Entry) error) error {
	if deleteFiles {
		cleanup = q.wrapCleanupWithFileDelete(cleanup)
	}
	return q.storage.DeleteQueued(infohash, cleanup)
}

func (q *Queue) DeleteWhere(category string, protocol config.Protocol, state storage.TorrentState, hashes []string, cleanup func(t *storage.Entry) error) error {
	return q.storage.DeleteWhereQueued(q.ListFilterFunc(category, protocol, state, hashes), q.wrapCleanupWithFileDelete(cleanup))
}

// DeleteStalled removes entries older than remove_stalled_after that made no
// progress. pending reports whether an entry still waits for a job worker;
// those entries are kept. A Queued entry that is not pending is stuck, for
// example in a provider "too many active downloads" retry loop.
func (q *Queue) DeleteStalled(pending func(infoHash string) bool) error {
	cutoff := time.Now().Add(-q.removeStalledAfter)
	return q.storage.DeleteWhereQueued(func(t *storage.Entry) bool {
		if !t.AddedOn.Before(cutoff) {
			return false
		}
		if t.Status == debridTypes.TorrentStatusQueued && pending(t.InfoHash) {
			return false
		}
		// Torrent entries: not downloading, no seeders, no progress
		if t.Status != debridTypes.TorrentStatusDownloading && t.Seeders == 0 && t.Progress == 0 {
			return true
		}
		// NZB entries stuck in error state with no progress
		if t.State == storage.EntryStateError && t.Progress == 0 {
			return true
		}
		return false
	}, nil)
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
