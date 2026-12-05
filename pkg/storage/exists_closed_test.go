package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
)

// Exists answers yes, a plain no, or an error. A closed store (a restart or a
// database swap) must not answer "no": callers delete on a no.
func TestExistsOnClosedStoreReturnsError(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	s, err := NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	e := &Entry{InfoHash: "abc123", Name: "Show.S01E01", Files: map[string]*File{}, Providers: map[string]*ProviderEntry{}}
	if err := s.AddOrUpdate(e); err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}

	if ok, err := s.Exists("abc123"); err != nil || !ok {
		t.Fatalf("stored entry: Exists = %v, %v; want true, nil", ok, err)
	}
	if ok, err := s.Exists("missing"); err != nil || ok {
		t.Fatalf("missing entry: Exists = %v, %v; want false, nil", ok, err)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ok, err := s.Exists("abc123")
	if !errors.Is(err, appendstore.ErrStoreClosed) {
		t.Fatalf("closed store: Exists = %v, %v; want the store-closed error", ok, err)
	}
	if ok {
		t.Fatalf("closed store: Exists answered true")
	}
}
