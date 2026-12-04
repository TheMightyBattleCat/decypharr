package parser

import (
	"testing"

	"github.com/Tensai75/nzbparser"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A last article sized from a negative NZB bytes attribute, or from a yEnc
// size one article short of what the NZB lists, came out negative and was
// stored with its end before its start. The file must be refused instead.
// The first two cases are the fuzz inputs ede75d53f9947f19 and
// 9eff493e2c4b4544; the third is a control that must still lay out.
func TestNegativeLastSegmentRefusesFile(t *testing.T) {
	cases := []struct {
		name               string
		nzbBytes           int
		seg, size, numSegs int64
		wantFile           bool
	}{
		{"negative bytes attribute", -5000, 1000, 300, 3, false},
		{"zero bytes attribute on a size mismatch", 0, 1000, 300, 3, false},
		{"one article too many", 1000, 1000, 2600, 4, false},
		{"consistent short last article", 1000, 1000, 2600, 3, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ids := make([]string, c.numSegs)
			for i := range ids {
				ids[i] = "s" + string(rune('a'+i)) + "@x"
			}
			file := mediaGroupFile("Movie.mkv", "Movie", 1, ids...)
			file.Segments[len(file.Segments)-1].Bytes = c.nzbBytes
			g := &FileGroup{BaseName: "Movie", Type: storage.NZBFileTypeMedia, Files: []nzbparser.NzbFile{file}, Groups: map[string]struct{}{}}
			g.metadata = &fileAnalysisResult{segmentSize: c.seg, fileSize: c.size, lastFileSize: c.size}
			g.metadata.measure(file, c.size)

			size, segs := getNZBSegments(0, file, g)
			for _, s := range segs {
				if s.Bytes < 1 || s.EndOffset < s.StartOffset {
					t.Errorf("segment %s laid out as [%d,%d] bytes %d", s.MessageID, s.StartOffset, s.EndOffset, s.Bytes)
				}
			}

			p := &NZBParser{logger: zerolog.Nop()}
			f := p.processMediaFile(g, "")
			if !c.wantFile {
				if size != 0 || segs != nil {
					t.Errorf("getNZBSegments = (%d, %d segments), want the file rejected", size, len(segs))
				}
				if f != nil {
					t.Errorf("processMediaFile kept the file (size %d), want it refused", f.Size)
				}
				return
			}
			if f == nil {
				t.Fatal("a consistent file was refused")
			}
			if f.Size != c.size || !f.LayoutCoversSize() {
				t.Errorf("size %d, LayoutCoversSize %v; want %d, true", f.Size, f.LayoutCoversSize(), c.size)
			}
		})
	}
}
