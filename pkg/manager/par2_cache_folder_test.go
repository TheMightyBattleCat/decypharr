package manager

import (
	"context"
	"reflect"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// cacheFolderRecorder is a DFS MountManager that records the cache folder
// every PeekCachedRange and ForgetCachedRange call names.
type cacheFolderRecorder struct {
	mu     sync.Mutex
	peeks  []string
	forgot []string
}

func (r *cacheFolderRecorder) Start(context.Context) error { return nil }
func (r *cacheFolderRecorder) Stop() error                 { return nil }
func (r *cacheFolderRecorder) Stats() map[string]any       { return nil }
func (r *cacheFolderRecorder) IsReady() bool               { return true }
func (r *cacheFolderRecorder) Type() string                { return "test" }
func (r *cacheFolderRecorder) Refresh([]string) error      { return nil }
func (r *cacheFolderRecorder) PeekCachedRange(folder, _ string, _ []byte, _ int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.peeks = append(r.peeks, folder)
	return true
}
func (r *cacheFolderRecorder) ForgetCachedRange(folder, _ string, _, _ int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.forgot = append(r.forgot, folder)
}

// With folder_naming = original the mount (and so the DFS cache) files an
// entry under its OriginalFilename, not its Name. A PAR2 pass must forget
// the padded ranges, and peek intact data, under that folder: under Name
// the forget found nothing, so the zero-fill cached during the pad was
// still served after a successful repair.
func TestPar2AddressesTheDFSCacheByTheMountFolder(t *testing.T) {
	m, _ := newTestManagerForReap(t)
	config.Reset()
	config.Get().FolderNaming = config.WebDavUseOriginalName
	t.Cleanup(config.Reset)

	const (
		nzbID    = "nzb-folder"
		name     = "Show.S01E01.Display.Name"
		original = "Show.S01E01.1080p.Original-GRP"
		file     = "Show.S01E01.mkv"
	)
	addTestEntry(t, m, &storage.Entry{
		InfoHash:         nzbID,
		Name:             name,
		OriginalFilename: original,
		Protocol:         config.ProtocolNZB,
	})
	if got := (&storage.Entry{Name: name, OriginalFilename: original}).GetFolder(); got != original {
		t.Fatalf("fixture: GetFolder() = %q, want %q (folder_naming not applied)", got, original)
	}

	nzb := &storage.NZB{ID: nzbID, Files: []storage.NZBFile{{
		Name:     file,
		IsStored: true,
		Segments: []storage.NZBSegment{
			{Number: 1, MessageID: "<a>", Bytes: 100, StartOffset: 0, EndOffset: 99},
			{Number: 2, MessageID: "<b>", Bytes: 100, StartOffset: 100, EndOffset: 199},
		},
	}}}
	pending := map[string][]overlay.DeadSegment{file: {{Index: 1, MessageID: "<b>", Bytes: 100}}}

	rec := &cacheFolderRecorder{}
	m.mountManager = rec
	p := &Par2Repair{manager: m, logger: zerolog.Nop()}

	p.invalidateRepairedRanges(nzb, nzbID, name, pending)
	rec.mu.Lock()
	forgot := append([]string(nil), rec.forgot...)
	rec.mu.Unlock()
	if len(forgot) != 1 || forgot[0] != original {
		t.Fatalf("ForgetCachedRange folders = %q, want [%q] (the mount folder, not the entry name)", forgot, original)
	}

	src := p.newCacheSource(nzbID, name, rec, nzb, pending, nil, nil)
	if _, ok := src.readCached("<a>", 0, 100); !ok {
		t.Fatal("readCached of the intact segment missed")
	}
	rec.mu.Lock()
	peeks := append([]string(nil), rec.peeks...)
	rec.mu.Unlock()
	if len(peeks) != 1 || peeks[0] != original {
		t.Fatalf("PeekCachedRange folders = %q, want [%q] (the mount folder, not the entry name)", peeks, original)
	}
}

// An entry that can't be read falls back to the name the caller passed.
func TestPar2CacheFolderFallsBackWhenTheEntryIsGone(t *testing.T) {
	m, _ := newTestManagerForReap(t)
	p := &Par2Repair{manager: m, logger: zerolog.Nop()}
	if got := p.dfsCacheFolder("nzb-missing", "Fallback.Name"); got != "Fallback.Name" {
		t.Fatalf("dfsCacheFolder = %q, want the fallback", got)
	}
}

// A split season pack is stored as the pack (under its NZB ID) plus one
// entry per season, each with its own folder on WebDAV and the mount, while
// the season's files keep the pack's NZB ID. A viewer reading an episode
// through the season's folder caches its zero-fill under that folder, so a
// repair must forget the range there as well as under the pack's folder,
// and not under a sibling season that does not hold the file.
func TestPar2ForgetsTheRepairedRangeInEverySplitSeasonFolder(t *testing.T) {
	m, _ := newTestManagerForReap(t)

	const (
		packID = "nzb-split-pack"
		ep1    = "Show.S01E01.mkv"
		ep2    = "Show.S02E01.mkv"
	)
	pack := &storage.Entry{InfoHash: packID, Name: "Show.S01-S02.Pack", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{
			ep1: {Name: ep1, InfoHash: packID, Size: 200},
			ep2: {Name: ep2, InfoHash: packID, Size: 200},
		}}
	s01 := &storage.Entry{InfoHash: "season-s01", Name: "Show.S01", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{ep1: {Name: ep1, InfoHash: packID, Size: 200}}}
	s02 := &storage.Entry{InfoHash: "season-s02", Name: "Show.S02", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{ep2: {Name: ep2, InfoHash: packID, Size: 200}}}
	// Another release holding a file of the same name is not the pack's.
	other := &storage.Entry{InfoHash: "nzb-other", Name: "Show.S02.Other-GRP", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{ep2: {Name: ep2, InfoHash: "nzb-other", Size: 200}}}
	for _, e := range []*storage.Entry{pack, s01, s02, other} {
		addTestEntry(t, m, e)
	}

	nzb := &storage.NZB{ID: packID, Files: []storage.NZBFile{{
		Name:     ep2,
		IsStored: true,
		Segments: []storage.NZBSegment{
			{Number: 1, MessageID: "<a>", Bytes: 100, StartOffset: 0, EndOffset: 99},
			{Number: 2, MessageID: "<b>", Bytes: 100, StartOffset: 100, EndOffset: 199},
		},
	}}}
	pending := map[string][]overlay.DeadSegment{ep2: {{Index: 1, MessageID: "<b>", Bytes: 100}}}

	rec := &cacheRangeRecorder{}
	m.mountManager = rec
	p := &Par2Repair{manager: m, logger: zerolog.Nop()}
	p.invalidateRepairedRanges(nzb, packID, pack.Name, pending)

	got := map[string]forgotRange{}
	for _, f := range rec.snapshot() {
		got[f.folder] = f
	}
	want := map[string]forgotRange{
		pack.GetFolder(): {pack.GetFolder(), ep2, 100, 100},
		s02.GetFolder():  {s02.GetFolder(), ep2, 100, 100},
	}
	if len(rec.snapshot()) != 2 || !reflect.DeepEqual(got, want) {
		t.Fatalf("ForgetCachedRange calls = %+v, want the repaired range under the pack's and the season's folder only (%+v)", rec.snapshot(), want)
	}
}

// A release that is not split resolves exactly its own folder, even when
// another release holds a file of the same name.
func TestPar2CacheFoldersOfAnUnsplitReleaseIsItsOwnFolder(t *testing.T) {
	m, _ := newTestManagerForReap(t)
	const file = "Movie.2020.mkv"
	movie := &storage.Entry{InfoHash: "nzb-movie", Name: "Movie.2020.1080p", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{file: {Name: file, InfoHash: "nzb-movie", Size: 1}}}
	other := &storage.Entry{InfoHash: "nzb-movie-2", Name: "Movie.2020.2160p", Protocol: config.ProtocolNZB,
		Files: map[string]*storage.File{file: {Name: file, InfoHash: "nzb-movie-2", Size: 1}}}
	addTestEntry(t, m, movie)
	addTestEntry(t, m, other)

	if got, want := m.dfsCacheFolders("nzb-movie", file, "Fallback"), []string{movie.GetFolder()}; !reflect.DeepEqual(got, want) {
		t.Fatalf("dfsCacheFolders = %q, want %q", got, want)
	}
	if got, want := m.dfsCacheFolders("nzb-missing", file, "Fallback"), []string{"Fallback"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("dfsCacheFolders of a gone entry = %q, want %q", got, want)
	}
}
