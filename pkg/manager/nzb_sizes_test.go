package manager

// DECYPHARR_FIX_NZB_SIZES (fixNZBFileSizes): which sizes it corrects, that
// a second run writes nothing, and that it finishes an entry write an
// earlier run did not make.

import (
	"context"
	"os"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// nzbSizesFile: n articles of per bytes from 0, skipping the article numbers
// in skip, with the declared size given.
func nzbSizesFile(name string, declared int64, n int, per int64, skip ...int) storage.NZBFile {
	f := storage.NZBFile{Name: name, Size: declared}
	skipped := map[int]bool{}
	for _, s := range skip {
		skipped[s] = true
	}
	for i := 0; i < n; i++ {
		if skipped[i+1] {
			continue
		}
		start := int64(i) * per
		f.Segments = append(f.Segments, storage.NZBSegment{Number: i + 1, Bytes: per, StartOffset: start, EndOffset: start + per - 1, MessageID: name + "-" + string(rune('a'+i)) + "@nzbsizes"})
	}
	return f
}

func nzbSizesManager(t *testing.T) (*Manager, *usenet.Usenet) {
	t.Helper()
	p, _ := newTestPar2Repair(t)
	// usenet.New needs a provider; nothing here reads an article.
	if _, err := config.Update(func(c *config.Config) error {
		c.Usenet.Providers = []config.UsenetProvider{{Host: "127.0.0.1", Port: 1, Username: "u", Password: "p", MaxConnections: 1}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	u, err := usenet.New()
	if err != nil {
		t.Fatalf("usenet.New: %v", err)
	}
	t.Cleanup(func() { _ = u.Close() })
	p.manager.usenet = u
	return p.manager, u
}

func nzbSizesAddRelease(t *testing.T, m *Manager, u *usenet.Usenet, nzb *storage.NZB) {
	t.Helper()
	if err := u.AddNZBForTest(nzb); err != nil {
		t.Fatal(err)
	}
	e := &storage.Entry{InfoHash: nzb.ID, Name: nzb.Name, Protocol: config.ProtocolNZB, Category: "radarr", IsComplete: true, Files: map[string]*storage.File{}}
	var total int64
	for _, f := range nzb.Files {
		e.Files[f.Name] = &storage.File{Name: f.Name, Size: f.Size, InfoHash: nzb.ID}
		total += f.Size
	}
	e.Size, e.Bytes = total, total
	if err := m.storage.AddOrUpdate(e); err != nil {
		t.Fatal(err)
	}
}

func nzbSizesSizes(t *testing.T, m *Manager, u *usenet.Usenet, id string) (meta, entry, item map[string]int64) {
	t.Helper()
	meta, entry, item = map[string]int64{}, map[string]int64{}, map[string]int64{}
	nzb, err := u.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range nzb.Files {
		meta[f.Name] = f.Size
	}
	e, err := m.storage.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	for n, f := range e.Files {
		entry[n] = f.Size
	}
	if it, err := m.storage.GetEntryItem(e.GetFolder()); err == nil {
		for n, f := range it.Files {
			item[n] = f.Size
		}
	}
	return
}

func TestFixNZBFileSizesKeepsATailTruncatedPosting(t *testing.T) {
	m, u := nzbSizesManager(t)
	nzb := &storage.NZB{ID: "nzbsizes", Name: "NZBSizes.Release", Files: []storage.NZBFile{
		// Declared larger than its contiguous articles by less than an
		// article (a legacy size taken from the encoded article bytes):
		// the case the tool is for.
		nzbSizesFile("over.mkv", 10500, 10, 1000),
		// A posting whose last two articles were never posted: the
		// declared size is the real one, the articles stop at 8000.
		nzbSizesFile("tail.mkv", 10000, 8, 1000),
		// Article 5 of 10 missing: the end is still there.
		nzbSizesFile("gap.mkv", 10000, 10, 1000, 5),
		// No declared size: filled from the articles.
		nzbSizesFile("unknown.mkv", 0, 4, 1000),
	}}
	nzb.TotalSize = 30500
	nzbSizesAddRelease(t, m, u, nzb)

	m.fixNZBFileSizes(context.Background())
	meta, entry, item := nzbSizesSizes(t, m, u, nzb.ID)
	want := map[string]int64{"over.mkv": 10000, "tail.mkv": 10000, "gap.mkv": 10000, "unknown.mkv": 4000}
	for name, w := range want {
		if meta[name] != w || entry[name] != w || item[name] != w {
			t.Errorf("%s: meta %d entry %d item %d, want %d", name, meta[name], entry[name], item[name], w)
		}
	}
	got, err := u.GetNZB(nzb.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.TotalSize != 34000 {
		t.Errorf("record total %d, want 34000", got.TotalSize)
	}

	// A second run writes nothing.
	path := u.NZBStorage().MetaFilePath(nzb.ID)
	before, _ := os.ReadFile(path)
	w0 := m.storage.WriteCount()
	m.fixNZBFileSizes(context.Background())
	after, _ := os.ReadFile(path)
	if string(before) != string(after) || m.storage.WriteCount() != w0 {
		t.Errorf("second run rewrote: meta changed %v, store writes %d", string(before) != string(after), m.storage.WriteCount()-w0)
	}
}

// A crash (or a failed entry save) between fixNZBFileSizes' two writes: the
// record is corrected, the entry is not. Running the tool again corrects
// the entry, and a third run writes nothing.
func TestFixNZBFileSizesFinishesAnInterruptedRun(t *testing.T) {
	m, u := nzbSizesManager(t)
	nzb := &storage.NZB{ID: "nzbsizescrash", Name: "NZBSizes.Crash.Release", Files: []storage.NZBFile{nzbSizesFile("over.mkv", 10500, 10, 1000)}}
	nzb.TotalSize = 10500
	nzbSizesAddRelease(t, m, u, nzb)
	// The first write alone: the corrected record.
	fixed, err := u.GetNZB(nzb.ID)
	if err != nil {
		t.Fatal(err)
	}
	if changed, _, _ := normalizeNZBFileSizes(fixed); !changed {
		t.Fatal("normalize found nothing to change")
	}
	if err := u.NZBStorage().AddNZB(fixed); err != nil {
		t.Fatal(err)
	}

	m.fixNZBFileSizes(context.Background())
	meta, entry, item := nzbSizesSizes(t, m, u, nzb.ID)
	if meta["over.mkv"] != 10000 || entry["over.mkv"] != 10000 || item["over.mkv"] != 10000 {
		t.Errorf("tool re-run after the crash: meta %d entry %d item %d, want 10000 each", meta["over.mkv"], entry["over.mkv"], item["over.mkv"])
	}
	e, err := m.storage.Get(nzb.ID)
	if err != nil {
		t.Fatal(err)
	}
	if e.Size != 10000 || e.Bytes != 10000 {
		t.Errorf("entry total: size %d bytes %d, want 10000", e.Size, e.Bytes)
	}

	w0 := m.storage.WriteCount()
	m.fixNZBFileSizes(context.Background())
	if n := m.storage.WriteCount() - w0; n != 0 {
		t.Errorf("third run made %d store writes, want 0", n)
	}
}
