package storage

import (
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"google.golang.org/protobuf/proto"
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

// A store record can happen to decode as an entry. The full walks yield the
// entries only.
func TestEntryWalksSkipStoreRecords(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	s, err := NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	if err := s.AddOrUpdate(&Entry{InfoHash: "walk0001", Name: "Some.Release", OriginalFilename: "Some.Release"}); err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(EntryToProto(&Entry{InfoHash: "stray", Name: "Stray"}))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.entries.Put("__marker", data, nil); err != nil {
		t.Fatal(err)
	}

	check := func(walk string, got []string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", walk, err)
		}
		if len(got) != 1 || got[0] != "walk0001" {
			t.Errorf("%s yielded %q, want only the entry", walk, got)
		}
	}
	var got []string
	add := func(e *Entry) { got = append(got, e.InfoHash) }

	list, err := s.List(nil)
	for _, e := range list {
		add(e)
	}
	check("List", got, err)

	got = nil
	err = s.ForEach(func(e *Entry) error { add(e); return nil })
	check("ForEach", got, err)

	got = nil
	err = s.ForEachBatch(10, func(batch []*Entry) error {
		for _, e := range batch {
			add(e)
		}
		return nil
	})
	check("ForEachBatch", got, err)
}
