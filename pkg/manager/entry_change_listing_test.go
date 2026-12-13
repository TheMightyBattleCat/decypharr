package manager

import (
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func listingEntry(hash, name string) *storage.Entry {
	now := time.Now()
	return &storage.Entry{
		InfoHash: hash, Name: name, OriginalFilename: name, Protocol: config.ProtocolNZB,
		ActiveProvider: "usenet", IsComplete: true, Size: 10, AddedOn: now,
		Files: map[string]*storage.File{name + ".mkv": {Name: name + ".mkv", Size: 10, InfoHash: hash, AddedOn: now}},
	}
}

func childNames(_ *FileInfo, children []FileInfo) []string {
	names := make([]string, 0, len(children))
	for i := range children {
		names = append(names, children[i].Name())
	}
	slices.Sort(names)
	return names
}

// A write that reaches the store without InvalidateEntryCache (an undelete, a
// link marking an entry bad) must still show in the next listing.
func TestStoreWritesInvalidateListings(t *testing.T) {
	m := newTestManager(t)
	addTestEntry(t, m, listingEntry("hash-a", "Show.A"))

	check := func(step, group string, want ...string) {
		t.Helper()
		if got := childNames(m.GetEntryChildren(group)); !slices.Equal(got, want) {
			t.Errorf("%s: %s lists %v, want %v", step, group, got, want)
		}
	}
	check("start", EntryAllFolder, "Show.A")
	check("start", EntryBadFolder)

	b := listingEntry("hash-b", "Show.B")
	if err := m.storage.AddOrUpdate(b); err != nil {
		t.Fatal(err)
	}
	check("after a new entry", EntryAllFolder, "Show.A", "Show.B")

	b.Bad = true
	if err := m.storage.AddOrUpdate(b); err != nil {
		t.Fatal(err)
	}
	check("after marking it bad", EntryBadFolder, "Show.B")

	// An entry folder lists the name index, which has its own writer.
	folder := b.GetFolder()
	if got := childNames(m.GetTorrentChildren(folder)); !slices.Equal(got, []string{"Show.B.mkv"}) {
		t.Fatalf("entry folder lists %v", got)
	}
	item, err := m.storage.GetEntryItem(folder)
	if err != nil {
		t.Fatal(err)
	}
	item.Files["extra.srt"] = &storage.File{Name: "extra.srt", Size: 1, InfoHash: "hash-b"}
	if err := m.storage.UpdateItem(item); err != nil {
		t.Fatal(err)
	}
	if got := childNames(m.GetTorrentChildren(folder)); !slices.Equal(got, []string{"Show.B.mkv", "extra.srt"}) {
		t.Errorf("after an item update the entry folder lists %v", got)
	}

	if err := m.storage.Delete("hash-b"); err != nil {
		t.Fatal(err)
	}
	check("after a delete", EntryAllFolder, "Show.A")
	check("after a delete", EntryBadFolder)
}

type countingMount struct {
	MountManager
	refreshes atomic.Int32
}

func (c *countingMount) Refresh([]string) error {
	c.refreshes.Add(1)
	return nil
}

func TestStoreWritesRefreshMountOncePerBurst(t *testing.T) {
	m := newTestManager(t)
	mount := &countingMount{MountManager: NewStubMountManager()}
	m.mountManager = mount

	for i := range 10 {
		addTestEntry(t, m, listingEntry(fmt.Sprintf("hash-%d", i), fmt.Sprintf("Show.%d", i)))
	}
	time.Sleep(3 * time.Second)
	if got := mount.refreshes.Load(); got != 1 {
		t.Errorf("%d mount refreshes after a burst of 10 writes, want 1", got)
	}

	if err := m.storage.Delete("hash-0"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if got := mount.refreshes.Load(); got != 2 {
		t.Errorf("%d mount refreshes after a later delete, want 2", got)
	}
}

// A listing built while entries are being written must not stay cached.
func TestListingDuringWritesIsNotKept(t *testing.T) {
	m := newTestManager(t)
	var want []string
	for round := range 20 {
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				default:
					m.GetEntryChildren(EntryAllFolder)
				}
			}
		}()
		name := fmt.Sprintf("Race.%02d", round)
		addTestEntry(t, m, listingEntry("race-"+name, name))
		want = append(want, name)
		close(stop)
		<-done
		if got := childNames(m.GetEntryChildren(EntryAllFolder)); !slices.Equal(got, want) {
			t.Fatalf("round %d: quiet listing %v, want %v", round, got, want)
		}
	}
}
