package storage

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sirrobot01/appendstore"
	"google.golang.org/protobuf/proto"
)

// AddOrUpdate adds or updates an entry
func (s *Storage) AddOrUpdate(entry *Entry) error {
	entry.UpdatedAt = time.Now()

	s.assignFileIDs(entry)

	// The name index goes first: if the entry write then fails, only a stale
	// name is left, which nothing acts on and the next start drops.
	if err := s.updateEntryItem(entry); err != nil {
		return fmt.Errorf("failed to update name index: %w", err)
	}

	// Serialize
	pb := EntryToProto(entry)
	data, err := proto.Marshal(pb)
	if err != nil {
		return fmt.Errorf("failed to marshal entry: %w", err)
	}

	if err := s.entries.Put(entry.InfoHash, data, entryPutOptions(entry)); err != nil {
		return err
	}
	s.entryChanged()
	return nil
}

// BatchAddOrUpdate adds or updates multiple entries
func (s *Storage) BatchAddOrUpdate(entries []*Entry) error {
	for _, entry := range entries {
		if err := s.AddOrUpdate(entry); err != nil {
			return err
		}
	}
	return nil
}

// assignFileIDs gives every file a stable ID before it is persisted. Callers
// often rebuild entries from provider responses, so IDs already persisted for
// this infohash are carried over by filename; only genuinely new files get a
// fresh ID.
func (s *Storage) assignFileIDs(entry *Entry) {
	missing := false
	for _, f := range entry.Files {
		if f.ID == "" {
			missing = true
			break
		}
	}
	if !missing {
		return
	}
	if existing, err := s.Get(entry.InfoHash); err == nil {
		for name, f := range entry.Files {
			if f.ID == "" {
				if old, ok := existing.Files[name]; ok {
					f.ID = old.ID
				}
			}
		}
	}
	for _, f := range entry.Files {
		if f.ID == "" {
			f.ID = NewFileID()
		}
	}
}

// NewFileID returns a random stable file identifier.
func NewFileID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Exists reports whether an entry is stored. A missing key is a plain no; a
// store that cannot answer (closed for a restart or a database swap) returns
// its error, so a caller never reads "cannot tell" as "gone".
func (s *Storage) Exists(infohash string) (bool, error) {
	if _, err := s.entries.GetMetadata(infohash); err != nil {
		if errors.Is(err, appendstore.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// Get retrieves an entry by InfoHash
func (s *Storage) Get(infohash string) (*Entry, error) {
	data, err := s.entries.Get(infohash)
	if err != nil {
		return nil, err
	}

	var pb EntryProto
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, err
	}

	return ProtoToEntry(&pb), nil
}

// List retrieves all cached entries with optional filtering. Like ForEach and
// ForEachBatch, it skips the store's own records (keys starting "__").
func (s *Storage) List(filter func(*Entry) bool) ([]*Entry, error) {
	var entries []*Entry

	err := s.entries.ForEach(func(key string, value []byte) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		var pb EntryProto
		if err := proto.Unmarshal(value, &pb); err != nil {
			return nil
		}
		entry := ProtoToEntry(&pb)
		if filter == nil || filter(entry) {
			entries = append(entries, entry)
		}
		return nil
	})

	return entries, err
}

// ForEach iterates over entries
func (s *Storage) ForEach(fn func(*Entry) error) error {
	return s.entries.ForEach(func(key string, value []byte) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		var pb EntryProto
		if err := proto.Unmarshal(value, &pb); err != nil {
			return nil
		}
		return fn(ProtoToEntry(&pb))
	})
}

// ForEachBatch iterates over entries in batches
func (s *Storage) ForEachBatch(batchSize int, fn func([]*Entry) error) error {
	batch := make([]*Entry, 0, batchSize)

	// Reuse a single proto message across the scan. proto.Reset zeroes it
	// between records, so Unmarshal reuses the message's backing storage
	// instead of allocating a fresh EntryProto (and its nested message/slice
	// fields) per entry. Safe because ProtoToEntry copies values out into a
	// fresh Entry (the one aliased field, Tags, is replaced by Reset->nil
	// before the next Unmarshal, leaving the prior entry's slice untouched).
	var pb EntryProto
	err := s.entries.ForEach(func(key string, value []byte) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		proto.Reset(&pb)
		if err := proto.Unmarshal(value, &pb); err != nil {
			return nil
		}
		batch = append(batch, ProtoToEntry(&pb))

		if len(batch) >= batchSize {
			if err := fn(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
		return nil
	})

	if err == nil && len(batch) > 0 {
		err = fn(batch)
	}
	return err
}

// EntryMetaInfo is a lightweight struct for folder listings (no disk reads)
type EntryMetaInfo struct {
	InfoHash string
	Name     string
	Size     int64
	AddedOn  time.Time
	Provider string
	Protocol string
	Category string
	Bad      bool
}

// ForEachMeta iterates over entry metadata without reading full entries from disk.
// This is O(n) in-memory only - no disk reads, no protobuf deserialization.
// The store's own records (keys starting "__") are not entries and are skipped.
func (s *Storage) ForEachMeta(fn func(*EntryMetaInfo) error) error {
	return s.entries.ForEachMetadata(func(key string, meta *appendstore.Metadata) error {
		if strings.HasPrefix(key, "__") {
			return nil
		}
		return fn(&EntryMetaInfo{
			InfoHash: key,
			Name:     meta.Attribute(attributeName),
			Size:     metadataInt64(meta, attributeTotalSize),
			AddedOn:  time.Unix(metadataInt64(meta, attributeAddedOn), 0),
			Provider: meta.Attribute(attributeProvider),
			Protocol: meta.Attribute(attributeProtocol),
			Category: meta.Attribute(attributeCategory),
			Bad:      metadataBool(meta, attributeBad),
		})
	})
}

// MigrateMetadata re-saves all entries to populate the new metadata fields
// (Protocol, Bad, AddedOn, computed folder Name) in the index.
// This is a one-time migration for existing data.
// Returns the number of entries migrated and any error.
func (s *Storage) MigrateMetadata() (int, error) {
	// First, collect all keys that need migration
	var keysToMigrate []string
	_ = s.entries.ForEachMetadata(func(key string, meta *appendstore.Metadata) error {
		// Skip special keys
		if strings.HasPrefix(key, "__") {
			return nil
		}
		// The old format has no protocol attribute at all. An entry with no
		// protocol is saved with the attribute empty; testing the value
		// would re-save it on every open and file it in the name index again
		// under the running folder naming.
		if _, ok := meta.Attributes[attributeProtocol]; !ok {
			keysToMigrate = append(keysToMigrate, key)
		}
		return nil
	})

	if len(keysToMigrate) == 0 {
		return 0, nil
	}

	// Migrate each entry by reading and re-saving
	migrated := 0
	for _, key := range keysToMigrate {
		entry, err := s.Get(key)
		if err != nil {
			continue // Skip entries that can't be read
		}

		// Re-save to update metadata
		if err := s.AddOrUpdate(entry); err != nil {
			continue
		}
		migrated++
	}

	return migrated, nil
}

// Delete removes an entry
func (s *Storage) Delete(infohash string) error {
	// get entry for cleanup
	entry, err := s.Get(infohash)
	// The entry goes first: if the name index write then fails, only a
	// stale name is left (see AddOrUpdate).
	if err := s.entries.Delete(infohash); err != nil {
		return err
	}
	// Deferred so listeners also see the name index as it ends up.
	defer s.entryChanged()
	if err == nil && entry != nil {
		if err := s.removeFromEntryItem(entry); err != nil {
			return fmt.Errorf("failed to update name index: %w", err)
		}
	}
	return nil
}

// Count returns the number of entries
func (s *Storage) Count() (int, error) {
	return s.entries.Len(), nil
}

// updateEntryItem updates the name index
func (s *Storage) updateEntryItem(entry *Entry) error {
	name := entry.GetFolder()
	if name == "" {
		return nil
	}

	var item *EntryItem
	if data, err := s.entryItems.Get(name); err == nil {
		var pb EntryItemProto
		if proto.Unmarshal(data, &pb) == nil {
			item = ProtoToEntryItem(&pb)
		}
	}
	oldFingerprint := EntryItemRepairFingerprint(item)

	if item == nil {
		item = &EntryItem{Name: name, Files: make(map[string]*File)}
	}

	for fileName, file := range entry.Files {
		if existing, ok := item.Files[fileName]; ok {
			if file.AddedOn.After(existing.AddedOn) || (file.AddedOn.Equal(existing.AddedOn) && file.Size != existing.Size) {
				item.Files[fileName] = file
			}
		} else {
			item.Files[fileName] = file
		}
	}

	item.Size = item.GetSize()
	newFingerprint := EntryItemRepairFingerprint(item)
	pb := EntryItemToProto(item)
	data, err := proto.Marshal(pb)
	if err != nil {
		return err
	}
	if err := s.entryItems.Put(name, data, nil); err != nil {
		return err
	}
	if oldFingerprint != newFingerprint {
		s.MarkEntryDirty(name, entry.Protocol, "entry_item_changed")
	}
	return nil
}

// removeFromEntryItem removes an entry from the name index
func (s *Storage) removeFromEntryItem(entry *Entry) error {
	name := entry.GetFolder()
	if name == "" {
		return nil
	}

	data, err := s.entryItems.Get(name)
	if err != nil {
		return nil
	}

	var pb EntryItemProto
	if proto.Unmarshal(data, &pb) != nil {
		return nil
	}
	item := ProtoToEntryItem(&pb)

	for fileName, own := range entry.Files {
		// A season split out of a pack has its own InfoHash while its
		// files (and so the item's rows) carry the pack's.
		if f, exists := item.Files[fileName]; exists && (f.InfoHash == entry.InfoHash || (own != nil && own.InfoHash != "" && f.InfoHash == own.InfoHash)) {
			delete(item.Files, fileName)
		}
	}

	if len(item.Files) == 0 {
		if err := s.entryItems.Delete(name); err != nil {
			return err
		}
		_ = s.DeleteEntryHealth(name)
		return nil
	}

	item.Size = item.GetSize()
	updatedPb := EntryItemToProto(item)
	updatedData, err := proto.Marshal(updatedPb)
	if err != nil {
		return err
	}
	if err := s.entryItems.Put(name, updatedData, nil); err != nil {
		return err
	}
	s.MarkEntryDirty(name, entry.Protocol, "entry_item_changed")
	return nil
}

// Queue operations

// AddQueue adds an entry to the queue
func (s *Storage) AddQueue(entry *Entry) error {
	entry.CreatedAt = time.Now()
	return s.UpdateQueue(entry)
}

// UpdateQueue updates a queued entry
func (s *Storage) UpdateQueue(entry *Entry) error {
	entry.UpdatedAt = time.Now()

	pb := EntryToProto(entry)
	data, err := proto.Marshal(pb)
	if err != nil {
		return err
	}

	return s.queue.Put(strings.ToLower(entry.InfoHash), data, entryPutOptions(entry))
}

// GetQueued retrieves a queued entry
func (s *Storage) GetQueued(infohash string) (*Entry, error) {
	data, err := s.queue.Get(strings.ToLower(infohash))
	if err != nil {
		return nil, err
	}

	var pb EntryProto
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, err
	}
	return ProtoToEntry(&pb), nil
}

// DeleteQueued removes a queued entry. cleanup runs only once the record is
// deleted: a record that stays (a full disk) keeps its files.
func (s *Storage) DeleteQueued(infohash string, cleanup func(*Entry) error) error {
	key := strings.ToLower(infohash)
	var entry *Entry
	if cleanup != nil {
		// Read before the delete; an unreadable record has no files to name.
		entry, _ = s.GetQueued(key)
	}
	if err := s.queue.Delete(key); err != nil {
		return err
	}
	if entry != nil {
		_ = cleanup(entry)
	}
	return nil
}

// FilterQueued returns entries matching a filter
func (s *Storage) FilterQueued(filter func(*Entry) bool) ([]*Entry, error) {
	var entries []*Entry
	_ = s.queue.ForEach(func(key string, value []byte) error {
		var pb EntryProto
		if proto.Unmarshal(value, &pb) == nil {
			entry := ProtoToEntry(&pb)
			if filter == nil || filter(entry) {
				entries = append(entries, entry)
			}
		}
		return nil
	})
	return entries, nil
}

// QueuedDeleteResult is what DeleteWhereQueuedResult did, by lower-case
// hash. Deleted had its record deleted and its cleanup (if any) succeed.
// Failed kept its record. CleanupFailed lost its record but its cleanup
// failed, so its files or provider copy may remain; Err joins the failed
// record deletes.
type QueuedDeleteResult struct {
	Deleted       []string
	Failed        []string
	CleanupFailed []CleanupFailure
	Err           error
}

// CleanupFailure is one cleanup that failed for an entry already deleted.
type CleanupFailure struct {
	Entry *Entry
	Err   error
}

// DeleteWhereQueued deletes matching queued entries. cleanup runs only for
// entries whose record was deleted, after all the deletes: a record that
// stays (a full disk) keeps its files. The failed deletes are returned.
func (s *Storage) DeleteWhereQueued(predicate func(*Entry) bool, cleanup func(*Entry) error) error {
	return s.DeleteWhereQueuedResult(predicate, cleanup).Err
}

// DeleteWhereQueuedResult is DeleteWhereQueued reporting each entry's
// outcome, including the cleanups that failed.
func (s *Storage) DeleteWhereQueuedResult(predicate func(*Entry) bool, cleanup func(*Entry) error) QueuedDeleteResult {
	type match struct {
		key   string
		entry *Entry
	}
	var matches []match
	_ = s.queue.ForEach(func(key string, value []byte) error {
		var pb EntryProto
		if proto.Unmarshal(value, &pb) == nil {
			entry := ProtoToEntry(&pb)
			if predicate == nil || predicate(entry) {
				matches = append(matches, match{key, entry})
			}
		}
		return nil
	})

	var res QueuedDeleteResult
	var errs []error
	var deleted []match
	for _, m := range matches {
		if err := s.queue.Delete(m.key); err != nil {
			// Already gone: whoever deleted it decided about its files.
			if !errors.Is(err, appendstore.ErrKeyNotFound) {
				errs = append(errs, fmt.Errorf("delete queued %s: %w", m.key, err))
				res.Failed = append(res.Failed, m.key)
			}
			continue
		}
		deleted = append(deleted, m)
	}
	for _, m := range deleted {
		if cleanup != nil {
			if err := cleanup(m.entry); err != nil {
				res.CleanupFailed = append(res.CleanupFailed, CleanupFailure{Entry: m.entry, Err: err})
				continue
			}
		}
		res.Deleted = append(res.Deleted, m.key)
	}
	res.Err = errors.Join(errs...)
	return res
}

// deleteKeys deletes every key from store and returns the failed deletes. A
// key that is already gone is not a failure.
func deleteKeys(store *appendstore.Store, keys []string) error {
	var errs []error
	for _, key := range keys {
		if err := store.Delete(key); err != nil && !errors.Is(err, appendstore.ErrKeyNotFound) {
			errs = append(errs, fmt.Errorf("delete %s: %w", key, err))
		}
	}
	return errors.Join(errs...)
}

// UpdateWhereQueued updates matching queued entries
func (s *Storage) UpdateWhereQueued(filter func(*Entry) bool, updateFunc func(*Entry) bool) error {
	type update struct {
		key   string
		entry *Entry
	}
	var updates []update

	_ = s.queue.ForEach(func(key string, value []byte) error {
		var pb EntryProto
		if proto.Unmarshal(value, &pb) == nil {
			entry := ProtoToEntry(&pb)
			if (filter == nil || filter(entry)) && updateFunc != nil && updateFunc(entry) {
				updates = append(updates, update{key, entry})
			}
		}
		return nil
	})

	for _, u := range updates {
		_ = s.UpdateQueue(u.entry)
	}
	return nil
}
