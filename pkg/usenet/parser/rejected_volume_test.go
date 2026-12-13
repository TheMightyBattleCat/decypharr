package parser

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Tensai75/nzbparser"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// rejectedVolumeGroup posts each named fixture volume in articles of
// articleBytes and returns the group the RAR processor sees.
func rejectedVolumeGroup(t *testing.T, base string, names []string, articleBytes int) (*FileGroup, *postedArticles) {
	t.Helper()
	posted := newPostedArticles()
	group := &FileGroup{BaseName: base, Type: storage.NZBFileTypeRar, Groups: map[string]struct{}{"a.b.c": {}}}
	var first, last int64
	for n, name := range names {
		data := rarFixture(t, name)
		f := nzbparser.NzbFile{Filename: name, Number: n + 1}
		for i, off := 0, 0; off < len(data); i, off = i+1, off+articleBytes {
			end := min(off+articleBytes, len(data))
			id := fmt.Sprintf("<%s-%d>", name, i+1)
			posted.bodies[id] = data[off:end]
			f.Segments = append(f.Segments, nzbparser.NzbSegment{Number: i + 1, Id: id, Bytes: end - off})
		}
		group.Files = append(group.Files, f)
		if n == 0 {
			first = int64(len(data))
		}
		last = int64(len(data))
	}
	group.metadata = &fileAnalysisResult{fileSize: first, lastFileSize: last, segmentSize: int64(articleBytes)}
	return group, posted
}

// A volume whose article list is rejected (a hole in its numbering, a
// duplicate number, a blank message ID) was left out of the layout, and the
// archive was laid out from the volumes either side of it. With articles
// larger than the gap, a member that ran across it imported short with every
// byte after the gap shifted; with smaller ones the import failed without
// naming the volume. Either way the archive must fail, naming the volume.
func TestRejectedMiddleVolumeFailsTheArchive(t *testing.T) {
	sets := []struct {
		name  string
		base  string
		files []string
	}{
		{"rar5", "rar5set", []string{"rar5set.part1.rar", "rar5set.part2.rar", "rar5set.part3.rar"}},
		{"rar4", "rar4set", []string{"rar4set.rar", "rar4set.r00", "rar4set.r01"}},
	}
	breaks := []struct {
		name string
		mut  func(f *nzbparser.NzbFile)
	}{
		{"hole", func(f *nzbparser.NzbFile) { f.Segments[1].Number = 99 }},
		{"duplicate", func(f *nzbparser.NzbFile) { f.Segments[1].Number = f.Segments[0].Number }},
		{"blank id", func(f *nzbparser.NzbFile) { f.Segments[1].Id = "" }},
	}
	// 1024-byte articles leave the gap several articles long; 5100-byte ones
	// leave it under one, which the member's shortfall check let through.
	for _, articleBytes := range []int{1024, 5100} {
		for _, set := range sets {
			prefix := fmt.Sprintf("%s/%dB/", set.name, articleBytes)
			t.Run(prefix+"clean", func(t *testing.T) {
				group, posted := rejectedVolumeGroup(t, set.base, set.files, articleBytes)
				p := &RARParser{logger: zerolog.Nop(), maxConcurrent: 2, fetchBody: posted.fetch}
				files, err := p.Process(context.Background(), group, "")
				if err != nil {
					t.Fatalf("clean set: %v", err)
				}
				if len(files) != 1 || files[0].Size != 12000 || !files[0].LayoutCoversSize() {
					t.Fatalf("clean set stored %d files, want one of 12000 bytes laid out in full", len(files))
				}
			})
			for _, br := range breaks {
				t.Run(prefix+br.name, func(t *testing.T) {
					group, posted := rejectedVolumeGroup(t, set.base, set.files, articleBytes)
					br.mut(&group.Files[1])
					p := &RARParser{logger: zerolog.Nop(), maxConcurrent: 2, fetchBody: posted.fetch}
					files, err := p.Process(context.Background(), group, "")
					if err == nil {
						t.Fatalf("archive with a rejected middle volume laid out (%d files, first %d bytes), want it refused", len(files), files[0].Size)
					}
					if !strings.Contains(err.Error(), set.files[1]) || !strings.Contains(err.Error(), "cannot be laid out") {
						t.Errorf("error %q does not name the rejected volume %s and why", err, set.files[1])
					}
				})
			}
		}
	}
}

// 7z and ZIP volumes are read as one stream, so a volume left out shifts every
// offset after it. The check runs before the archive is read, so a nil
// manager reaches it.
func TestRejectedMiddleVolumeFails7zAndZip(t *testing.T) {
	group := func(names ...string) *FileGroup {
		g := &FileGroup{BaseName: "set", Groups: map[string]struct{}{"a.b.c": {}}}
		for n, name := range names {
			f := nzbparser.NzbFile{Filename: name, Number: n + 1}
			for i := 1; i <= 3; i++ {
				f.Segments = append(f.Segments, nzbparser.NzbSegment{Number: i, Id: fmt.Sprintf("<%s-%d>", name, i), Bytes: 1000})
			}
			g.Files = append(g.Files, f)
		}
		g.Files[1].Segments[1].Number = 9 // a hole in the middle volume
		g.metadata = &fileAnalysisResult{fileSize: 3000, lastFileSize: 3000, segmentSize: 1000}
		return g
	}
	t.Run("7z", func(t *testing.T) {
		g := group("set.7z.001", "set.7z.002", "set.7z.003")
		g.Type = storage.NZBFileTypeSevenZip
		_, err := NewSevenZParser(nil, 1, zerolog.Nop()).Process(context.Background(), g, nil)
		if err == nil || !strings.Contains(err.Error(), "set.7z.002") || !strings.Contains(err.Error(), "cannot be laid out") {
			t.Fatalf("got %v, want the archive refused naming set.7z.002", err)
		}
	})
	t.Run("zip", func(t *testing.T) {
		g := group("set.z01", "set.z02", "set.zip")
		g.Type = storage.NZBFileTypeZip
		_, err := NewZIPParser(nil, 1, zerolog.Nop()).Process(context.Background(), g, "")
		if err == nil || !strings.Contains(err.Error(), "set.z02") || !strings.Contains(err.Error(), "cannot be laid out") {
			t.Fatalf("got %v, want the archive refused naming set.z02", err)
		}
	})
}
