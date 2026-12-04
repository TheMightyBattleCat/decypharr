package storage

import (
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The store keeps records of its own, such as the migration status, beside the
// entries. A metadata walk yields the entries only.
func TestForEachMetaSkipsStoreRecords(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	s, err := NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	if err := s.AddOrUpdate(&Entry{InfoHash: "meta0001", Name: "Some.Release", OriginalFilename: "Some.Release"}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := s.SaveMigrationStatus(&SystemMigrationStatus{Completed: 1, Total: 1, StartedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}

	var keys []string
	if err := s.ForEachMeta(func(m *EntryMetaInfo) error {
		keys = append(keys, m.InfoHash)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0] != "meta0001" {
		t.Fatalf("ForEachMeta yielded %q, want only the entry", keys)
	}
}
