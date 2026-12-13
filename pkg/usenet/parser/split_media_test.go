package parser

// A media file posted as numbered parts ("Movie.mkv.001", ".002", …) is one
// file: every part is kept through content detection (only the first part's
// bytes look like media), the parts are laid out one after another, and the
// file is named by its media extension.

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Tensai75/nzbparser"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

func splitFiller(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31) ^ seed
	}
	return b
}

// layoutFault describes the first place where f's segments do not run on
// from 0 to f.Size without gap or overlap, or "" when they do.
func layoutFault(f *storage.NZBFile) string {
	next := int64(0)
	for i, s := range f.Segments {
		if s.StartOffset != next {
			return fmt.Sprintf("segment %d (%s) starts at %d, want %d", i, s.MessageID, s.StartOffset, next)
		}
		if span := s.EndOffset - s.StartOffset + 1; span != s.Bytes {
			return fmt.Sprintf("segment %d (%s) spans %d bytes but holds %d", i, s.MessageID, span, s.Bytes)
		}
		next = s.EndOffset + 1
	}
	if next != f.Size {
		return fmt.Sprintf("segments end at %d, size %d", next, f.Size)
	}
	return ""
}

// splitPartsNZB posts each named part in 1000-byte articles and returns the
// NZB and the articles. subjects gives each part's subject name (the yEnc
// name is always the part's real name).
func splitPartsNZB(subjects []string, names []string, parts [][]byte) (string, map[string]newsArticle) {
	arts := map[string]newsArticle{}
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">`)
	for n, data := range parts {
		segs := (len(data) + 999) / 1000
		fmt.Fprintf(&b, `<file poster="p" date="1" subject="[%d/%d] &quot;%s&quot; yEnc (1/%d)"><groups><group>a.b.c</group></groups><segments>`,
			n+1, len(parts), subjects[n], segs)
		for i := range segs {
			off := i * 1000
			end := min(off+1000, len(data))
			id := fmt.Sprintf("p%ds%d@x", n+1, i+1)
			arts[id] = newsArticle{name: names[n], payload: data[off:end], fileSize: int64(len(data)), begin: int64(off + 1)}
			fmt.Fprintf(&b, `<segment bytes="%d" number="%d">%s</segment>`, (end-off)*103/100, i+1, id)
		}
		b.WriteString(`</segments></file>`)
	}
	b.WriteString(`</nzb>`)
	return b.String(), arts
}

func TestSplitMediaPartsImportAsOneWholeFile(t *testing.T) {
	part1 := mkvBytes(3000, 7)
	part2 := splitFiller(1500, 9)
	part3 := splitFiller(700, 11)
	names := []string{"Movie.mkv.001", "Movie.mkv.002", "Movie.mkv.003"}
	for _, c := range []struct {
		label    string
		subjects []string
	}{
		{"named subjects", names},
		{"obfuscated subjects", []string{"q8w7e6r5t4", "z1x2c3v4b5", "m9n8b7v6c5"}},
	} {
		t.Run(c.label, func(t *testing.T) {
			nzbXML, arts := splitPartsNZB(c.subjects, names, [][]byte{part1, part2, part3})
			files := processThroughNews(t, arts, nzbXML)
			if len(files) != 1 {
				var got []string
				for _, f := range files {
					got = append(got, fmt.Sprintf("%s (%d bytes)", f.Name, f.Size))
				}
				t.Fatalf("stored files %v, want one", got)
			}
			f := &files[0]
			// A release's only file takes the NZB's name and keeps its own
			// extension: the media one, not ".001".
			if f.Name != "Release.mkv" {
				t.Errorf("name %q, want Release.mkv", f.Name)
			}
			if want := int64(len(part1) + len(part2) + len(part3)); f.Size != want {
				t.Errorf("size %d, want %d (the three parts joined)", f.Size, want)
			}
			if fault := layoutFault(f); fault != "" {
				t.Errorf("layout: %s", fault)
			}
			if !f.LayoutCoversSize() {
				t.Error("LayoutCoversSize false")
			}
		})
	}
}

// splitGroup is a split-media group as groupProcessedFiles builds it, each
// part measured from its yEnc header as enrichGroupWithFileInfo would.
func splitGroup(t *testing.T, parts []nzbparser.NzbFile, sizes []int64) *FileGroup {
	t.Helper()
	p := &NZBParser{logger: zerolog.Nop()}
	var results []contentResult
	for i, f := range parts {
		typ := storage.NZBFileTypeUnknown
		if i == 0 {
			typ = storage.NZBFileTypeMedia
		}
		results = append(results, contentResult{file: f, fileType: typ, actualFilename: f.Filename})
	}
	groups := p.groupProcessedFiles(results)
	if len(groups) != 1 {
		t.Fatalf("groups = %d, want 1", len(groups))
	}
	for _, g := range groups {
		g.metadata = &fileAnalysisResult{segmentSize: 1000, fileSize: sizes[0], lastFileSize: sizes[len(sizes)-1]}
		for i, f := range g.Files {
			g.metadata.measure(f, sizes[i])
		}
		return g
	}
	return nil
}

func TestSplitMediaPartsAreLaidOutOneAfterAnother(t *testing.T) {
	g := splitGroup(t, []nzbparser.NzbFile{
		mediaGroupFile("Movie.mkv.002", "Movie", 2, "p2a@x", "p2b@x"),
		mediaGroupFile("Movie.mkv.001", "Movie", 1, "p1a@x", "p1b@x", "p1c@x"),
	}, []int64{1500, 3000})
	p := &NZBParser{logger: zerolog.Nop()}
	f := p.processMediaFile(g, "")
	if f == nil {
		t.Fatal("no file")
	}
	if f.Name != "Movie.mkv" {
		t.Errorf("name %q, want Movie.mkv", f.Name)
	}
	if f.Size != 4500 {
		t.Errorf("size %d, want 4500", f.Size)
	}
	if fault := layoutFault(f); fault != "" {
		t.Errorf("layout: %s", fault)
	}
	if got := f.Segments[3]; got.MessageID != "p2a@x" || got.StartOffset != 3000 {
		t.Errorf("segment 3 = %s at %d, want p2a@x at 3000 (part 2 after part 1)", got.MessageID, got.StartOffset)
	}
}

// A missing part would splice a hole into the file: refuse the group.
func TestSplitMediaPartsWithAGapAreRefused(t *testing.T) {
	g := splitGroup(t, []nzbparser.NzbFile{
		mediaGroupFile("Movie.mkv.001", "Movie", 1, "p1a@x", "p1b@x"),
		mediaGroupFile("Movie.mkv.003", "Movie", 3, "p3a@x"),
	}, []int64{2000, 500})
	p := &NZBParser{logger: zerolog.Nop()}
	if f := p.processMediaFile(g, ""); f != nil {
		t.Fatalf("file %q (%d bytes) built from parts 1 and 3, want the group refused", f.Name, f.Size)
	}
}
