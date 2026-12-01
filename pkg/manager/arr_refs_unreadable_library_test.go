package manager

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// brokenHealthFor is a broken record of e's one file, the verdict made on e.
func brokenHealthFor(e *storage.Entry) *storage.EntryHealth {
	var file string
	for name := range e.Files {
		file = name
	}
	return &storage.EntryHealth{
		EntryName: e.GetFolder(),
		Status:    storage.HealthBroken,
		BrokenFiles: []storage.BrokenFile{{
			EntryName: e.GetFolder(), FileName: file, InfoHash: e.InfoHash,
		}},
	}
}

// An Arr that answers while its library cannot be read from here (the disk
// not mounted, another path mapping) proves nothing about its files: the
// reference set fails as for an Arr outage, so Clear replaced clears nothing
// and Fix debrid-gone deletes nothing, even with delete=1.
func TestReferenceSetFailsWhenTheArrLibraryIsUnreadable(t *testing.T) {
	repair := newTestRepairWithRealDebrid(t)
	libDir, mountDir := t.TempDir(), t.TempDir()
	ref := torrentEntry("hash-ref", "Ref.Movie.2026", "torbox", "torbox")
	addEntries(t, repair, ref)
	if err := repair.manager.storage.SaveEntryHealth(brokenHealthFor(ref)); err != nil {
		t.Fatalf("SaveEntryHealth: %v", err)
	}
	repair.manager.arr.AddOrUpdate(arr.New("radarr", fakeRadarrWithFile(t, libDir, mountDir, ref, "Ref.Movie.2026.mkv"), "key", false, nil, "", ""))
	ctx := context.Background()

	// Control: the library is readable, the Arr's file is referenced.
	refs, err := repair.buildArrReferencedSet(ctx)
	if err != nil {
		t.Fatalf("library readable: buildArrReferencedSet: %v", err)
	}
	if got := refs[ref.GetFolder()]["Ref.Movie.2026.mkv"]; got != ref.InfoHash {
		t.Fatalf("library readable: reference set %v, want %s's file served by %s", refs, ref.GetFolder(), ref.InfoHash)
	}

	off := libDir + ".off"
	if err := os.Rename(libDir, off); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Rename(off, libDir) })

	refs, err = repair.buildArrReferencedSet(ctx)
	if err == nil {
		t.Errorf("library unreadable: reference set built with no error (%v): every file the Arr links to reads as unreferenced", refs)
	} else {
		for _, want := range []string{"radarr", "1 of", libDir} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("library unreadable: error %q does not name %q", err, want)
			}
		}
	}

	res, err := repair.ClearSuperseded(ctx)
	if err == nil {
		t.Errorf("library unreadable: Clear replaced succeeded (%+v), want the reference-set error", res)
	}
	if h, _ := repair.manager.storage.GetEntryHealth(ref.GetFolder()); h == nil || h.Status != storage.HealthBroken {
		t.Errorf("library unreadable: Clear replaced dropped the broken record of an entry the Arr still links to: %+v", h)
	}

	if _, err := repair.FixDebridGone(ctx, DebridGoneFixOptions{Delete: true}); err == nil {
		t.Errorf("library unreadable: Fix debrid-gone delete=1 succeeded, want the reference-set error")
	}
	repair.runWG.Wait()
	if e, err := repair.manager.storage.Get(ref.InfoHash); err != nil || e == nil {
		t.Errorf("library unreadable: Fix debrid-gone delete=1 deleted %s, which the Arr still links to, as an orphan (%v)", ref.Name, err)
	}
}

// A library file the Arr lists that is gone from a folder still there (a
// heal removed the link, the Arr has not rescanned) or that is a real file
// is skipped as before: the reference set builds, without that file.
func TestReferenceSetSkipsGoneLinkAndRealFile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replace func(t *testing.T, link string)
	}{
		{"link removed, folder kept", func(t *testing.T, link string) {
			if err := os.Remove(link); err != nil {
				t.Fatal(err)
			}
		}},
		{"a real file, not a link", func(t *testing.T, link string) {
			if err := os.Remove(link); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(link, []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repair := newTestRepairWithRealDebrid(t)
			libDir, mountDir := t.TempDir(), t.TempDir()
			e := oldNZBEntry("nzb-gone", "Gone.Movie.2026")
			addEntries(t, repair, e)
			repair.manager.arr.AddOrUpdate(arr.New("radarr", fakeRadarrWithFile(t, libDir, mountDir, e, "Gone.Movie.2026.mkv"), "key", false, nil, "", ""))
			tc.replace(t, filepath.Join(libDir, e.GetFolder()+".mkv"))

			refs, err := repair.buildArrReferencedSet(context.Background())
			if err != nil {
				t.Fatalf("buildArrReferencedSet: %v, want the file skipped", err)
			}
			if files, ok := refs[e.GetFolder()]; ok {
				t.Errorf("reference set lists %s: %v, want nothing", e.GetFolder(), files)
			}
		})
	}
}
