package parser

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/Tensai75/nzbparser"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A ".bin" name says nothing about the container: when the first bytes are
// Matroska or MP4 the extension is replaced, otherwise the name is kept.
func TestBinNameTakesTheSniffedVideoExtension(t *testing.T) {
	p := &NZBParser{}
	mkv := []byte{0x1A, 0x45, 0xDF, 0xA3, 0, 0, 0, 0}
	mp4 := []byte{0, 0, 0, 0x18, 'f', 't', 'y', 'p'}
	rar := []byte("Rar!\x1A\x07\x01\x00")
	other := []byte("nothing here")
	tests := []struct {
		name, yencName, posted string
		snippet                []byte
		wantName               string
	}{
		{"matroska", "a1b2.bin", "a1b2.bin", mkv, "a1b2.mkv"},
		{"mp4, upper case", "a1b2.BIN", "a1b2.BIN", mp4, "a1b2.mp4"},
		{"posted stem kept", "other.mkv", "a1b2.bin", mp4, "a1b2.mp4"},
		{"only the yEnc name", "a1b2.bin", "obfuscated", mkv, "a1b2.mkv"},
		{"no signature", "a1b2.bin", "a1b2.bin", other, "a1b2.bin"},
		{"archive bytes", "a1b2.bin", "a1b2.bin", rar, "a1b2.bin"},
		{"other video name", "a1b2.mkv", "obfuscated", mp4, "a1b2.mkv"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotType, gotName := p.typeAndNameFromContent(&nntp.YencMetadata{Name: tt.yencName, Snippet: tt.snippet}, tt.posted)
			if gotType != storage.NZBFileTypeMedia || gotName != tt.wantName {
				t.Fatalf("typeAndNameFromContent = (%q, %q), want (%q, %q)", gotType, gotName, storage.NZBFileTypeMedia, tt.wantName)
			}
		})
	}
}

// Through the real Parse and Process: a posted ".bin" is stored under the
// sniffed extension, and one that cannot be identified - unknown bytes, or a
// first article the sniff cannot read - is stored as posted, not dropped.
func TestPostedBinFileIsStoredByItsContent(t *testing.T) {
	mp4 := append([]byte{0, 0, 0, 0x18, 'f', 't', 'y', 'p'}, bytes.Repeat([]byte{7}, 992)...)
	unknown := bytes.Repeat([]byte("unidentified"), 80)
	cases := []struct {
		label, subject, yencName, want string
		payload                        []byte
	}{
		{"matroska", "4f2a9c1e.bin", "4f2a9c1e.bin", "4f2a9c1e.mkv", mkvBytes(1000, 1)},
		{"mp4", "4f2a9c1e.bin", "4f2a9c1e.bin", "4f2a9c1e.mp4", mp4},
		{"obfuscated subject", "f9e8d7c6b5a4", "4f2a9c1e.bin", "4f2a9c1e.mkv", mkvBytes(1000, 1)},
		{"unknown bytes", "4f2a9c1e.bin", "4f2a9c1e.bin", "4f2a9c1e.bin", unknown},
		{"unknown bytes, video yEnc name", "4f2a9c1e.bin", "inner.mkv", "4f2a9c1e.bin", unknown},
		{"mkv name kept", "4f2a9c1e.mkv", "4f2a9c1e.mkv", "4f2a9c1e.mkv", mp4},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			arts := map[string]newsArticle{
				"b1@x": {name: c.yencName, payload: c.payload},
				"b2@x": {name: "other.mkv", payload: mkvBytes(1000, 2)},
			}
			names := parseNamesThroughNews(t, arts, [2]string{c.subject, "b1@x"}, [2]string{"other.mkv", "b2@x"})
			slices.Sort(names)
			want := []string{c.want, "other.mkv"}
			slices.Sort(want)
			if !slices.Equal(names, want) {
				t.Fatalf("stored files %q, want %q", names, want)
			}
		})
	}
}

// The sniff's own fetch failing must leave the ".bin" file in the release.
func TestBinFileKeptWhenTheSniffFetchFails(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	cfg := config.Get()
	old := cfg.Usenet
	t.Cleanup(func() { cfg.Usenet = old })
	port := startNewsServer(t, map[string]newsArticle{})
	cfg.Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: port, MaxConnections: 1, Priority: 1}},
		MaxConnections: 1,
	}
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	p := NewParser(client, 1, zerolog.Nop())
	got := p.batchDetectContentTypes(context.Background(), []nzbparser.NzbFile{
		{Filename: "4f2a9c1e.bin", Segments: nzbparser.NzbSegments{{Number: 1, Id: "gone@x"}}},
	})
	if len(got) != 1 || got[0].fileType != storage.NZBFileTypeMedia || got[0].actualFilename != "4f2a9c1e.bin" {
		t.Fatalf("detection = %+v, want one media file named as posted", got)
	}
}

// A release holding only the ".bin" file is named after the release, with the
// sniffed extension.
func TestLoneBinFileTakesTheReleaseNameAndSniffedExtension(t *testing.T) {
	arts := map[string]newsArticle{"s1@x": {name: "4f2a9c1e.bin", payload: mkvBytes(1000, 1)}}
	names := parseNamesThroughNews(t, arts, [2]string{"4f2a9c1e.bin", "s1@x"})
	if !slices.Equal(names, []string{"Release.mkv"}) {
		t.Fatalf("stored files %q, want Release.mkv", names)
	}
}
