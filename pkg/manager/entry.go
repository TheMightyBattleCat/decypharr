package manager

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/manager/virtualfolders"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/version"
)

const (
	EntryAllFolder     string = "__all__"
	EntryBadFolder     string = "__bad__"
	EntryTorrentFolder string = "torrents"
	EntryNZBFolder     string = "nzbs"
	// EntryInternalFolder is the WebDAV prefix of the internal-only path
	// <infohash>/<file> our own ffprobe checks read through (see
	// InternalFile). It is never a group: nothing lists it.
	EntryInternalFolder string = config.InternalFolderName

	EntryKindSystem   string = "system"
	EntryKindProvider string = "provider"
	EntryKindVirtual  string = "virtual"
	EntryKindEntry    string = "entry"
	EntryKindFile     string = "file"
)

// FileInfo implements os.FileInfo
type FileInfo struct {
	name         string
	size         int64
	mode         os.FileMode
	modTime      time.Time
	isDir        bool
	content      []byte
	parent       string
	activeDebrid string
	canDelete    bool
	byteRange    *[2]int64
	infohash     string
	kind         string
	sys          any // For caching fuse nodes
}

func (f *FileInfo) Name() string         { return f.name }
func (f *FileInfo) Size() int64          { return f.size }
func (f *FileInfo) Mode() os.FileMode    { return f.mode }
func (f *FileInfo) ModTime() time.Time   { return f.modTime }
func (f *FileInfo) IsDir() bool          { return f.isDir }
func (f *FileInfo) Sys() any             { return f.sys }
func (f *FileInfo) SetSys(v any)         { f.sys = v }
func (f *FileInfo) Content() []byte      { return f.content }
func (f *FileInfo) Parent() string       { return f.parent }
func (f *FileInfo) ActiveDebrid() string { return f.activeDebrid }
func (f *FileInfo) CanDelete() bool      { return f.canDelete }
func (f *FileInfo) IsRemote() bool       { return len(f.content) == 0 }
func (f *FileInfo) ByteRange() *[2]int64 { return f.byteRange }

// NewFileInfoForTest builds the FileInfo of a file under parent, for tests
// in other packages (its fields are unexported).
func NewFileInfoForTest(parent, name string, size int64) *FileInfo {
	return &FileInfo{name: name, parent: parent, size: size}
}
func (f *FileInfo) InfoHash() string { return f.infohash }
func (f *FileInfo) Kind() string     { return f.kind }

// GetTorrentMountPath returns the full mount path for a torrent
// Returns the path based on the new unified mount structure
func (m *Manager) GetTorrentMountPath(torrent *storage.Entry) string {
	return filepath.Join(m.config.Mount.MountPath, EntryAllFolder, torrent.GetFolder())
}

func (m *Manager) setMountPaths() {
	m.rootInfo = &FileInfo{
		name:    "",
		size:    0,
		kind:    EntryKindSystem,
		modTime: utils.Now(),
		isDir:   true,
	}
}

func (m *Manager) RootInfo() *FileInfo {
	if m.rootInfo == nil {
		m.rootInfo = &FileInfo{
			name:    "",
			size:    0,
			kind:    EntryKindSystem,
			modTime: utils.Now(),
			isDir:   true,
		}
	}
	return m.rootInfo
}

// GetEntries returns the subdirectories under a given mount name
// It shows built-in, per-provider, and virtual folders.
func (m *Manager) GetEntries() []FileInfo {
	now := utils.Now()
	var subDirs []FileInfo
	extras := []string{EntryAllFolder, EntryBadFolder, EntryTorrentFolder, EntryNZBFolder}
	for _, dir := range extras {
		subDirs = append(subDirs, FileInfo{
			name:    dir,
			isDir:   true,
			modTime: now,
			size:    0,
			kind:    EntryKindSystem,
		})
	}

	// Per-provider folders (one per configured debrid client)
	m.clients.Range(func(name string, _ debrid.Client) bool {
		subDirs = append(subDirs, FileInfo{
			name:    name,
			isDir:   true,
			modTime: now,
			size:    0,
			kind:    EntryKindProvider,
		})
		return true
	})

	// Add virtual folders.
	if virtualFolders := m.virtualFoldersSnapshot(); virtualFolders != nil {
		for _, folderName := range virtualFolders.Names() {
			subDirs = append(subDirs, FileInfo{
				name:    folderName,
				isDir:   true,
				modTime: now,
				size:    0,
				kind:    EntryKindVirtual,
			})
		}
	}

	// AddOrUpdate version.txt — size MUST equal len(content) or FUSE reads
	// will hang/short-read waiting for bytes the backend never produces.
	versionContent := []byte(version.GetInfo().String() + "\n")
	subDirs = append(subDirs, FileInfo{
		name:    "version.txt",
		isDir:   false,
		modTime: now,
		size:    int64(len(versionContent)),
		content: versionContent,
		kind:    EntryKindSystem,
	})
	return subDirs
}

func (m *Manager) GetEntryChildren(group string) (*FileInfo, []FileInfo) {
	return m.entry.Get(group)
}

func (m *Manager) GetTorrentChildren(name string) (*FileInfo, []FileInfo) {
	return m.entry.Get(torrentEntryCachePrefix + name)
}

func (m *Manager) GetTorrentEntry(torrentName string) (*FileInfo, error) {
	current, _ := m.GetTorrentChildren(torrentName)
	if current == nil {
		return nil, fmt.Errorf("torrent %s not found", torrentName)
	}
	return current, nil
}

// GetEntryInfo returns a FileInfo for a torrent/entry by name - O(1) lookup
func (m *Manager) GetEntryInfo(name string) (*FileInfo, error) {
	entry, err := m.storage.GetEntryItem(name)
	if err != nil {
		return nil, fmt.Errorf("entry %s not found", name)
	}

	// get metadata from first file (all files in an entry share the same parent entry)
	var modTime time.Time
	var infohash string
	for _, f := range entry.Files {
		modTime = f.AddedOn
		infohash = f.InfoHash
		break
	}

	return &FileInfo{
		infohash:  infohash,
		name:      entry.Name,
		size:      entry.Size,
		modTime:   modTime,
		isDir:     true,
		canDelete: true,
		kind:      EntryKindEntry,
	}, nil
}

// InternalFile resolves the file an internal read asks for by the stored
// entry's InfoHash and the file's name, with no folder name involved. For a
// season split out of a multi-season NZB the hash is the parent's NZB ID its
// files carry: the parent stays stored under it and keeps the files.
func (m *Manager) InternalFile(infoHash, fileName string) (*storage.Entry, *storage.File, error) {
	if infoHash == "" || fileName == "" {
		return nil, nil, fmt.Errorf("internal read needs an infohash and a file name")
	}
	entry, err := m.storage.Get(infoHash)
	if err != nil || entry == nil {
		return nil, nil, fmt.Errorf("entry %s not found", infoHash)
	}
	file, err := entry.GetFile(fileName)
	if err != nil {
		return nil, nil, fmt.Errorf("file %s not found in entry %s: %w", fileName, infoHash, err)
	}
	return entry, file, nil
}

func (m *Manager) GetTorrentFile(torrentName, fileName string) (*FileInfo, error) {
	entry, err := m.storage.GetEntryItem(torrentName)
	if err != nil {
		return nil, fmt.Errorf("torrent %s not found", torrentName)
	}
	file, err := entry.GetFile(fileName)
	if err != nil {
		return nil, fmt.Errorf("file %s not found in torrent %s", fileName, torrentName)
	}
	return &FileInfo{
		infohash:  file.InfoHash,
		name:      file.Name,
		size:      file.Size,
		modTime:   file.AddedOn,
		isDir:     false,
		parent:    entry.Name,
		canDelete: true,
		kind:      EntryKindFile,
		byteRange: file.ByteRange,
	}, nil
}

// getEntryChildren
// Groups are built-in, provider, or virtual folders.
// Uses metadata-only iteration (no disk reads, no protobuf deserialization)
func (m *Manager) getEntryChildren(group string) (*FileInfo, []FileInfo) {
	currentDir := &FileInfo{
		name:    group,
		size:    0,
		modTime: utils.Now(),
		isDir:   true,
	}
	switch group {
	case EntryAllFolder:
		currentDir.kind = EntryKindSystem
		// This returns all entries - using metadata-only iteration (no disk reads)
		var infos []FileInfo
		seen := make(map[string]struct{})
		err := m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
			// KNOWN ISSUE (not addressed here): if two entries share a Name
			// (a same-release-name duplicate - see pkg/manager/supersession.go),
			// only the first one encountered in ForEachMeta's iteration order
			// is shown here. ForEachMeta walks an xsync.MapOf, whose Range
			// order is unordered/arbitrary, so which duplicate's metadata
			// (infohash/size/modTime badge) wins this listing is undefined -
			// it is not necessarily the newest. This is independent of which
			// duplicate's files are served inside the folder (GetEntryItem's
			// own, separate per-filename merge).
			if _, ok := seen[meta.Name]; ok {
				return nil
			}
			seen[meta.Name] = struct{}{}
			infos = append(infos, FileInfo{
				infohash:     meta.InfoHash,
				name:         meta.Name,
				size:         meta.Size,
				modTime:      meta.AddedOn,
				isDir:        true,
				activeDebrid: meta.Provider,
				canDelete:    true,
				kind:         EntryKindEntry,
			})
			return nil
		})
		if err != nil {
			return nil, nil
		}
		return currentDir, infos
	case EntryTorrentFolder:
		currentDir.kind = EntryKindSystem
		// This returns all torrents - using metadata-only iteration
		var infos []FileInfo
		seen := make(map[string]struct{})
		err := m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
			if meta.Protocol == "torrent" {
				if _, ok := seen[meta.Name]; ok {
					return nil
				}
				seen[meta.Name] = struct{}{}
				infos = append(infos, FileInfo{
					infohash:     meta.InfoHash,
					name:         meta.Name,
					size:         meta.Size,
					modTime:      meta.AddedOn,
					isDir:        true,
					activeDebrid: meta.Provider,
					canDelete:    true,
					kind:         EntryKindEntry,
				})
			}
			return nil
		})
		if err != nil {
			return nil, nil
		}
		return currentDir, infos
	case EntryNZBFolder:
		currentDir.kind = EntryKindSystem
		// This returns all nzbs - using metadata-only iteration
		var infos []FileInfo
		seen := make(map[string]struct{})
		err := m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
			if meta.Protocol == "nzb" {
				if _, ok := seen[meta.Name]; ok {
					return nil
				}
				seen[meta.Name] = struct{}{}
				infos = append(infos, FileInfo{
					infohash:     meta.InfoHash,
					name:         meta.Name,
					size:         meta.Size,
					modTime:      meta.AddedOn,
					isDir:        true,
					activeDebrid: meta.Provider,
					canDelete:    true,
					kind:         EntryKindEntry,
				})
			}
			return nil
		})
		if err != nil {
			return nil, nil
		}
		return currentDir, infos
	case EntryBadFolder:
		currentDir.kind = EntryKindSystem
		// Filter for bad entries - using metadata-only iteration
		var infos []FileInfo
		seen := make(map[string]struct{})
		err := m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
			if meta.Bad {
				if _, ok := seen[meta.Name]; ok {
					return nil
				}
				seen[meta.Name] = struct{}{}
				infos = append(infos, FileInfo{
					infohash:     meta.InfoHash,
					name:         meta.Name,
					size:         meta.Size,
					modTime:      meta.AddedOn,
					isDir:        true,
					activeDebrid: meta.Provider,
					canDelete:    true,
					kind:         EntryKindEntry,
				})
			}
			return nil
		})
		if err != nil {
			return nil, nil
		}
		return currentDir, infos
	case "version.txt":
		currentDir.kind = EntryKindFile
		currentDir.content = []byte(version.GetInfo().String() + "\n")
		currentDir.size = int64(len(currentDir.content))
		currentDir.isDir = false
		return currentDir, nil
	default:
		// Per-provider folder if the name matches a configured client
		if _, ok := m.clients.Load(group); ok {
			currentDir.kind = EntryKindProvider
			var infos []FileInfo
			seen := make(map[string]struct{})
			err := m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
				if meta.Provider == group {
					if _, ok := seen[meta.Name]; ok {
						return nil
					}
					seen[meta.Name] = struct{}{}
					infos = append(infos, FileInfo{
						infohash:     meta.InfoHash,
						name:         meta.Name,
						size:         meta.Size,
						modTime:      meta.AddedOn,
						isDir:        true,
						activeDebrid: meta.Provider,
						canDelete:    true,
						kind:         EntryKindEntry,
					})
				}
				return nil
			})
			if err != nil {
				return nil, nil
			}
			return currentDir, infos
		}
		virtualFolders := m.virtualFoldersSnapshot()
		if !virtualFolders.Has(group) {
			return nil, nil
		}
		currentDir.kind = EntryKindVirtual
		return currentDir, m.getVirtualFolderChildren(virtualFolders, group)
	}
}

func (m *Manager) getTorrentChildren(name string) (*FileInfo, []FileInfo) {
	// Find the torrent by folder name
	entry, err := m.storage.GetEntryItem(name)
	if err != nil || entry == nil {
		return nil, nil
	}

	// Convert files to FileInfo
	infos := make([]FileInfo, 0, len(entry.Files))
	size := int64(0)
	for _, file := range entry.Files {
		infos = append(infos, FileInfo{
			name:      file.Name,
			size:      file.Size,
			modTime:   file.AddedOn,
			isDir:     false,
			parent:    entry.Name,
			canDelete: true,
			byteRange: file.ByteRange,
			kind:      EntryKindFile,
		})
		size += file.Size
	}
	if len(infos) == 0 {
		return nil, nil
	}

	currentDir := &FileInfo{
		name:    entry.Name,
		size:    size,
		modTime: infos[0].modTime,
		isDir:   true,
		kind:    EntryKindEntry,
	}
	return currentDir, infos
}

func (m *Manager) RemoveEntry(entry *FileInfo) error {
	if entry == nil {
		return fmt.Errorf("entry is nil")
	}
	if !entry.CanDelete() {
		return fmt.Errorf("entry %s cannot be deleted", entry.name)
	}

	if entry.isDir {
		// This is a torrent folder
		m.logger.Debug().Str("entry", entry.name).Msg("Removing entry folder")
		infohash := entry.infohash
		if infohash == "" {
			// Fallback: look up from storage
			et, err := m.storage.GetEntryItem(entry.name)
			if err != nil {
				return fmt.Errorf("torrent %s not found", entry.name)
			}
			if len(et.Files) == 0 {
				return fmt.Errorf("torrent %s has no files", entry.name)
			}
			firstFile, err := et.GetFirstFile()
			if err != nil {
				return fmt.Errorf("failed to get first file of torrent %s: %w", entry.name, err)
			}
			infohash = firstFile.InfoHash
		}
		return m.DeleteEntry(infohash, true)
	}
	// This is a file within a torrent
	return m.RemoveTorrentFile(entry.Parent(), entry.Name())
}

func (m *Manager) CopyEntry(entry *FileInfo, destPath string, delete bool) error {
	if entry == nil {
		return fmt.Errorf("entry is nil")
	}
	if !entry.CanDelete() {
		return fmt.Errorf("entry %s cannot be copied", entry.name)
	}
	//if entry.isDir {
	//	// This is a torrent folder
	//	m.logger.Debug().Str("torrent", entry.name).Msg("Copying torrent folder")
	//	torr, err := m.GetTorrentByName(entry.name)
	//	if err != nil {
	//		return fmt.Errorf("torrent %s not found", entry.name)
	//	}
	//	// Create a copy of the torrent, with the new destination
	//	// To do this, we need to create a new torrent with the same files, but with the new folder name
	//	newTorrent := *torr
	//	newTorrent.Folder = filepath.Base(destPath)
	//	// Set a new infohash to avoid conflicts
	//	newTorrent.InfoHash = utils.GenerateInfoHash()
	//	err = m.AddOrUpdate(&newTorrent, func(t *storage.Entry) {
	//		m.RefreshEntries(true)
	//	})
	//	if delete {
	//		// Delete the original torrent
	//		err = m.DeleteEntry(torr.InfoHash, false) // do not delete from debrid
	//	}
	//	return err
	//}
	//// This is a file within a torrent
	//
	//torr, err := m.GetTorrentByName(entry.Parent())
	//if err != nil {
	//	return fmt.Errorf("torrent %s not found", entry.Parent())
	//}
	//file, err := torr.GetFile(entry.Name())
	//if err != nil {
	//	return fmt.Errorf("file %s not found in torrent %s", entry.Name(), entry.Parent())
	//}
	//// Create a copy of the file, with the new name
	//newFile := *file
	//newFile.Name = filepath.Base(destPath)
	//// Add the new file to the torrent
	//torr.Files[newFile.Name] = &newFile
	//err = m.AddOrUpdate(torr, func(t *storage.Entry) {
	//	m.RefreshEntries(true)
	//})
	//if delete {
	//	// Remove the original file
	//	err = m.RemoveTorrentFile(torr.Folder, file.Name)
	//}
	return fmt.Errorf("copying entries is not supported yet")
}

// RemoveTorrentFile removes filename from the folder torrentName as the
// mount and WebDAV list it. The folder's merged item names the newest copy of
// each file; the stored entry that owns that copy is resolved (for a season
// split out of a pack, the season, not the pack its files point at) and only
// that entry loses the file.
func (m *Manager) RemoveTorrentFile(torrentName, filename string) error {
	item, err := m.storage.GetEntryItem(torrentName)
	if err != nil {
		return fmt.Errorf("entry %s not found", torrentName)
	}
	file, err := item.GetFile(filename)
	if err != nil {
		return fmt.Errorf("file %s not found in entry %s", filename, torrentName)
	}
	owner := m.resolveFileOwner(torrentName, filename, file.InfoHash)
	if owner == nil {
		// An item row no stored entry owns: hide the file, nothing to delete.
		file.Deleted = true
		item.Files[filename] = file
		if err := m.storage.UpdateItem(item); err != nil {
			return fmt.Errorf("failed to update entry %s: %w", torrentName, err)
		}
		return nil
	}
	return m.removeOwnedFile(owner, filename)
}

// RemoveEntryFile removes fileName from the stored entry infoHash only. The
// merged item changes only when its row for the name is that entry's copy,
// so a same-name re-grab stays served.
func (m *Manager) RemoveEntryFile(infoHash, fileName string) error {
	owner, err := m.GetEntry(infoHash)
	if err != nil || owner == nil {
		return fmt.Errorf("entry %s not found", infoHash)
	}
	return m.removeOwnedFile(owner, fileName)
}

// removeBrokenFile removes a file a repair verdict named: the copy the
// verdict was made on (infoHash, the file's own InfoHash), resolved in the
// folder the verdict listed it under. A verdict with no InfoHash recorded
// (made before verdicts carried one) falls back to the copy the folder
// serves now, but only while one stored entry has that folder: with a
// same-name twin the copy it was made on is unknown, so it refuses.
func (m *Manager) removeBrokenFile(folder, fileName, infoHash string) error {
	if infoHash == "" {
		if n := m.entriesNamed(folder, ""); n > 1 {
			return fmt.Errorf("refusing to remove %s from %s: the verdict names no download and %d downloads share the name; re-check the entry", fileName, folder, n)
		}
		return m.RemoveTorrentFile(folder, fileName)
	}
	owner := m.resolveFileOwner(folder, fileName, infoHash)
	if owner == nil {
		return fmt.Errorf("file %s not found in entry %s", fileName, folder)
	}
	return m.removeOwnedFile(owner, fileName)
}

// entriesNamed counts the stored entries whose folder is folder, leaving out
// the entry except.
func (m *Manager) entriesNamed(folder, except string) int {
	n := 0
	_ = m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
		if meta.Name == folder && meta.InfoHash != except {
			n++
		}
		return nil
	})
	return n
}

// resolveFileOwner finds the stored entry that holds fileName in folder,
// where fileHash is the InfoHash the file record carries: the entry itself,
// or a season split out of that pack (its files carry the pack's id). An
// entry whose folder matches is preferred; the pack entry is taken without a
// folder match only when no season holds the file there.
func (m *Manager) resolveFileOwner(folder, fileName, fileHash string) *storage.Entry {
	if fileHash == "" {
		return nil
	}
	holds := func(e *storage.Entry) bool {
		if e == nil || e.Files == nil {
			return false
		}
		f, ok := e.Files[fileName]
		return ok && f != nil
	}
	direct, _ := m.GetEntry(fileHash)
	if !holds(direct) {
		direct = nil
	}
	if direct != nil && direct.GetFolder() == folder {
		return direct
	}
	for n := 1; n < 100; n++ {
		h := generateSeasonHash(fileHash, n)
		if ok, _ := m.storage.Exists(h); !ok {
			continue
		}
		if season, err := m.GetEntry(h); err == nil && holds(season) && season.GetFolder() == folder {
			return season
		}
	}
	return direct
}

// entryFileLive reports whether e's file name is still served: not marked
// deleted in e's record, nor in the merged item row that is e's copy (a
// delete made before entry records were marked changed only the item).
func entryFileLive(e *storage.Entry, name string, item *storage.EntryItem) bool {
	f := e.Files[name]
	if f == nil || f.Deleted {
		return false
	}
	if item != nil {
		if r, ok := item.Files[name]; ok && r != nil && r.InfoHash == f.InfoHash && r.Deleted {
			return false
		}
	}
	return true
}

// entryHasLiveFile reports whether e still serves a file. With withHash set,
// only files whose record carries that InfoHash count.
func (m *Manager) entryHasLiveFile(e *storage.Entry, withHash string) bool {
	item, _ := m.storage.GetEntryItem(e.GetFolder())
	for name, f := range e.Files {
		if f == nil || (withHash != "" && f.InfoHash != withHash) {
			continue
		}
		if entryFileLive(e, name, item) {
			return true
		}
	}
	return false
}

// splitSeasonsServing reports whether a season split out of the pack id
// (other than except) still serves a file from it.
func (m *Manager) splitSeasonsServing(id, except string) bool {
	for n := 1; n < 100; n++ {
		h := generateSeasonHash(id, n)
		if h == except {
			continue
		}
		if ok, _ := m.storage.Exists(h); !ok {
			continue
		}
		if season, err := m.GetEntry(h); err == nil && season != nil && m.entryHasLiveFile(season, id) {
			return true
		}
	}
	return false
}

// removeOwnedFile marks fileName deleted in owner's record and, when the
// merged item's row for the name is owner's copy, in the item too. An owner
// left with no live file is deleted, unless seasons split out of it still
// serve its files. A season's pack entry goes with its last season.
func (m *Manager) removeOwnedFile(owner *storage.Entry, fileName string) error {
	folder := owner.GetFolder()
	item, _ := m.storage.GetEntryItem(folder)
	if _, ok := owner.Files[fileName]; !ok {
		return fmt.Errorf("file %s not found in entry %s", fileName, owner.Name)
	}
	if !entryFileLive(owner, fileName, item) {
		return fmt.Errorf("file %s not found in entry %s: already deleted", fileName, owner.Name)
	}
	file := owner.Files[fileName]
	file.Deleted = true
	if err := m.storage.AddOrUpdate(owner); err != nil {
		return fmt.Errorf("failed to update entry %s: %w", owner.Name, err)
	}
	if item, err := m.storage.GetEntryItem(folder); err == nil && item != nil {
		if r, ok := item.Files[fileName]; ok && r != nil && r.InfoHash == file.InfoHash && !r.Deleted {
			r.Deleted = true
			if err := m.storage.UpdateItem(item); err != nil {
				return fmt.Errorf("failed to update entry %s: %w", folder, err)
			}
		}
	}

	if m.entryHasLiveFile(owner, "") {
		return nil
	}
	if m.splitSeasonsServing(owner.InfoHash, "") {
		m.logger.Debug().Str("entry", owner.Name).Msg("Keeping emptied entry: its split seasons still serve its files")
		return nil
	}
	m.logger.Debug().Str("entry", owner.Name).Msg("Removing entry folder as it has no more files")
	parent := SplitSeasonParentID(owner)
	if err := m.DeleteEntry(owner.InfoHash, true); err != nil {
		return err
	}
	if parent == "" || m.splitSeasonsServing(parent, owner.InfoHash) {
		return nil
	}
	if ok, _ := m.storage.Exists(parent); !ok {
		return nil
	}
	m.logger.Debug().Str("entry", owner.Name).Str("parent", parent).Msg("Removing the pack entry: its last season is gone")
	return m.DeleteEntry(parent, true)
}

func (m *Manager) getVirtualFolderChildren(virtualFolders *virtualfolders.Folders, folder string) []FileInfo {
	// Use metadata-only iteration (no disk reads)
	var infos []FileInfo
	seen := make(map[string]struct{})
	err := m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
		if virtualFolders.Matches(folder, meta, m.virtualFolderFileNames(meta)) {
			if _, ok := seen[meta.Name]; ok {
				return nil
			}
			seen[meta.Name] = struct{}{}
			infos = append(infos, FileInfo{
				infohash:     meta.InfoHash,
				name:         meta.Name,
				size:         meta.Size,
				modTime:      meta.AddedOn,
				isDir:        true,
				activeDebrid: meta.Provider,
				canDelete:    true,
				kind:         EntryKindEntry,
			})
		}
		return nil
	})
	if err != nil {
		return nil
	}
	return infos
}
