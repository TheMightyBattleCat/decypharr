package storage

import (
	"strings"

	"github.com/sirrobot01/appendstore"
	"google.golang.org/protobuf/proto"
)

// GetEntryItems returns all entry item names
func (s *Storage) GetEntryItems() map[string]struct{} {
	items, _ := s.EntryItemNames()
	return items
}

// EntryItemNames is GetEntryItems with the store's error: a caller that
// treats a missing name as "nothing owns this" must not act on a partial or
// empty set.
func (s *Storage) EntryItemNames() (map[string]struct{}, error) {
	items := make(map[string]struct{})
	err := s.entryItems.ForEachMetadata(func(key string, _ *appendstore.Metadata) error {
		items[key] = struct{}{}
		return nil
	})
	return items, err
}

// UpdateEntryItem updates an entry item from an entry
func (s *Storage) UpdateEntryItem(entry *Entry) error {
	return s.updateEntryItem(entry)
}

func (s *Storage) UpdateItem(item *EntryItem) error {
	var oldFingerprint string
	if existing, err := s.GetEntryItem(item.Name); err == nil {
		oldFingerprint = EntryItemRepairFingerprint(existing)
	}

	pb := EntryItemToProto(item)
	data, err := proto.Marshal(pb)
	if err != nil {
		return err
	}
	if err := s.entryItems.Put(item.Name, data, nil); err != nil {
		return err
	}
	s.entryChanged()
	if oldFingerprint != EntryItemRepairFingerprint(item) {
		s.MarkEntryDirty(item.Name, "", "entry_item_changed")
	}
	return nil
}

// GetEntryItem retrieves an entry item by name
func (s *Storage) GetEntryItem(name string) (*EntryItem, error) {
	data, err := s.entryItems.Get(name)
	if err != nil {
		return nil, err
	}

	var pb EntryItemProto
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, err
	}
	return ProtoToEntryItem(&pb), nil
}

// ForEachEntryItem iterates over entry items
func (s *Storage) ForEachEntryItem(fn func(*EntryItem) error) error {
	return s.entryItems.ForEach(func(key string, value []byte) error {
		var pb EntryItemProto
		if proto.Unmarshal(value, &pb) != nil {
			return nil
		}
		return fn(ProtoToEntryItem(&pb))
	})
}

// reconcileEntryItems makes the name index agree with the entries store, after
// a crash or a full disk left one write of a save or delete undone. An entry
// whose live files are not all in its folder record is filed again; a folder
// record that is no entry's folder and whose rows name no stored entry is
// dropped. A folder counts under every folder naming, as in ImportStores: a
// restore leaves the records under the snapshot's naming. Rows inside a
// kept folder are left alone: a season split out of a pack keeps rows
// carrying the pack's InfoHash, which need not be stored. An entry saved
// under another folder naming is not filed again under the running one.
func (s *Storage) reconcileEntryItems() (refiled int, dropped []string, err error) {
	itemFiles := make(map[string]map[string]struct{})
	itemHashes := make(map[string]map[string]struct{})
	err = s.ForEachEntryItem(func(item *EntryItem) error {
		names := make(map[string]struct{}, len(item.Files))
		hashes := make(map[string]struct{})
		for name, f := range item.Files {
			names[name] = struct{}{}
			if f != nil && f.InfoHash != "" {
				hashes[f.InfoHash] = struct{}{}
			}
		}
		itemFiles[item.Name] = names
		itemHashes[item.Name] = hashes
		return nil
	})
	if err != nil {
		return 0, nil, err
	}

	// folders is every entry's folder under every naming, plus the one it
	// was saved under.
	folders := make(map[string]struct{})
	savedFolder := make(map[string]string)
	err = s.entries.ForEachMetadata(func(key string, meta *appendstore.Metadata) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		folder := meta.Attribute(attributeName)
		savedFolder[key] = folder
		if folder != "" {
			folders[folder] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}

	var stale []*Entry
	err = s.entries.ForEach(func(key string, value []byte) error {
		folder, ok := savedFolder[key]
		if !ok || folder == "" {
			return nil
		}
		var pb EntryProto
		if proto.Unmarshal(value, &pb) != nil {
			return nil
		}
		entry := ProtoToEntry(&pb)
		candidates := entryFolders(entry)
		for _, f := range candidates {
			folders[f] = struct{}{}
		}
		if entry.GetFolder() != folder {
			return nil
		}
		for _, f := range candidates {
			if holdsLiveFiles(itemFiles[f], entry) {
				return nil
			}
		}
		stale = append(stale, entry)
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	for _, entry := range stale {
		if err := s.updateEntryItem(entry); err != nil {
			return refiled, dropped, err
		}
		refiled++
	}

	for folder, hashes := range itemHashes {
		if folder == "" || strings.HasPrefix(folder, "__") {
			continue
		}
		if _, ok := folders[folder]; ok {
			continue
		}
		owned := false
		for h := range hashes {
			if s.entries.Exists(h) {
				owned = true
				break
			}
		}
		if owned {
			continue
		}
		if err := s.entryItems.Delete(folder); err != nil {
			return refiled, dropped, err
		}
		_ = s.DeleteEntryHealth(folder)
		dropped = append(dropped, folder)
	}
	return refiled, dropped, nil
}

// holdsLiveFiles reports whether names, a folder record's file names,
// include every file of entry that is not marked deleted.
func holdsLiveFiles(names map[string]struct{}, entry *Entry) bool {
	if names == nil {
		return false
	}
	for name, f := range entry.Files {
		if f == nil || f.Deleted {
			continue
		}
		if _, ok := names[name]; !ok {
			return false
		}
	}
	return true
}
