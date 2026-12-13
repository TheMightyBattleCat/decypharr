package parser

// File names a poster controls (the NZB subject, the yEnc name=, archive
// members, names recovered from PAR2) are joined onto the release folder by
// the download action and the symlink import, so every stored name must be
// one valid path element.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"net"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Tensai75/nzbparser"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// checkOneElement fails when name is not one valid path element.
func checkOneElement(t *testing.T, name string) {
	t.Helper()
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) || strings.HasPrefix(name, ".") {
		t.Errorf("file name %q is not one path element inside the release folder", name)
	}
	if !utf8.ValidString(name) {
		t.Errorf("file name %q is not valid UTF-8", name)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			t.Errorf("file name %q holds control character %U", name, r)
		}
	}
}

func TestSafeFileName(t *testing.T) {
	cases := []struct{ in, fallback, want string }{
		{"movie.mkv", "x", "movie.mkv"},
		{"../../../escape.mkv", "x", "-..-..-escape.mkv"},
		{"/tmp/abs.mkv", "x", "-tmp-abs.mkv"},
		{`..\..\win.mkv`, "x", `-..-win.mkv`},
		{"..", "fallback.mkv", "fallback.mkv"},
		{".", "fallback.mkv", "fallback.mkv"},
		{" . ", "fallback.mkv", "fallback.mkv"},
		{"", "fallback.mkv", "fallback.mkv"},
		{"Am\xe9lie.mkv", "x", "Amélie.mkv"},
		{"Esc\x1bName\x7f.mkv", "x", "EscName.mkv"},
		{"Amélie.mkv", "x", "Amélie.mkv"},
	}
	for _, c := range cases {
		if got := SafeFileName(c.in, c.fallback); got != c.want {
			t.Errorf("SafeFileName(%q, %q) = %q, want %q", c.in, c.fallback, got, c.want)
		}
	}
	// Nothing usable in the name or the fallback: still one element, and
	// two different names do not collide.
	a, b := SafeFileName("..", ".."), SafeFileName("...", "")
	checkOneElement(t, a)
	checkOneElement(t, b)
	if a == b {
		t.Errorf("two unusable names both became %q", a)
	}
}

// newsArticle is one posted article: its yEnc name= and decoded payload.
// fileSize and begin (1-based) place it inside a file of several articles;
// zero for both means the payload is the whole file.
type newsArticle struct {
	name     string
	payload  []byte
	fileSize int64
	begin    int64
}

func newsYEnc(a newsArticle) string {
	var b strings.Builder
	n := len(a.payload)
	size, begin := int64(n), int64(1)
	if a.fileSize > 0 {
		size, begin = a.fileSize, a.begin
	}
	fmt.Fprintf(&b, "=ybegin part=1 total=1 line=128 size=%d name=%s\r\n", size, a.name)
	fmt.Fprintf(&b, "=ypart begin=%d end=%d\r\n", begin, begin+int64(n)-1)
	col := 0
	for _, c := range a.payload {
		o := c + 42
		if o == 0 || o == '\n' || o == '\r' || o == '=' || (col == 0 && (o == '.' || o == ' ' || o == '\t')) {
			b.WriteByte('=')
			b.WriteByte(o + 64)
			col += 2
		} else {
			b.WriteByte(o)
			col++
		}
		if col >= 128 {
			b.WriteString("\r\n")
			col = 0
		}
	}
	if col > 0 {
		b.WriteString("\r\n")
	}
	fmt.Fprintf(&b, "=yend size=%d part=1 pcrc32=%08x\r\n", n, crc32.ChecksumIEEE(a.payload))
	return b.String()
}

// startNewsServer serves arts by message ID (STAT and BODY) on a local port.
func startNewsServer(t *testing.T, arts map[string]newsArticle) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	serve := func(conn net.Conn) {
		defer conn.Close()
		w := bufio.NewWriter(conn)
		_, _ = w.WriteString("200 ready\r\n")
		_ = w.Flush()
		r := bufio.NewReader(conn)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			cmd, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
			a, ok := arts[strings.TrimSuffix(strings.TrimPrefix(arg, "<"), ">")]
			switch strings.ToUpper(cmd) {
			case "STAT":
				if ok {
					fmt.Fprintf(w, "223 0 %s\r\n", arg)
				} else {
					_, _ = w.WriteString("430 no such article\r\n")
				}
			case "BODY":
				if !ok {
					_, _ = w.WriteString("430 no such article\r\n")
					break
				}
				fmt.Fprintf(w, "222 0 %s\r\n", arg)
				_, _ = w.WriteString(newsYEnc(a))
				_, _ = w.WriteString(".\r\n")
			case "DATE":
				_, _ = w.WriteString("111 20261124000000\r\n")
			case "QUIT":
				_, _ = w.WriteString("205 bye\r\n")
				_ = w.Flush()
				return
			default:
				_, _ = w.WriteString("500 unknown command\r\n")
			}
			if err := w.Flush(); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// parseNamesThroughNews runs the real Parse and Process on an NZB whose
// files are (subject name, message ID) pairs, each one article, and returns
// the stored file names.
func parseNamesThroughNews(t *testing.T, arts map[string]newsArticle, files ...[2]string) []string {
	t.Helper()
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">`)
	for i, f := range files {
		fmt.Fprintf(&b, `<file poster="p" date="1" subject="[%d/%d] &quot;%s&quot; yEnc (1/1)"><groups><group>a.b.c</group></groups><segments><segment bytes="1030" number="1">%s</segment></segments></file>`,
			i+1, len(files), f[0], f[1])
	}
	b.WriteString(`</nzb>`)
	var names []string
	for _, f := range processThroughNews(t, arts, b.String()) {
		names = append(names, f.Name)
	}
	return names
}

// processThroughNews runs the real Parse and Process on nzbXML, its articles
// served from arts, and returns the stored files.
func processThroughNews(t *testing.T, arts map[string]newsArticle, nzbXML string) []storage.NZBFile {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	cfg := config.Get()
	old := cfg.Usenet
	t.Cleanup(func() { cfg.Usenet = old })
	port := startNewsServer(t, arts)
	cfg.Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: port, MaxConnections: 2, Priority: 1}},
		MaxConnections: 2,
	}
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := NewParser(client, 2, zerolog.Nop())
	nzb, groups, err := p.Parse(ctx, "Release.nzb", []byte(nzbXML))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	res, err := p.Process(ctx, nzb, groups)
	if err != nil {
		t.Fatalf("process: %v", err)
	}
	return res.Files
}

// mkvBytes is n bytes starting with the Matroska magic.
func mkvBytes(n int, seed byte) []byte {
	b := []byte{0x1A, 0x45, 0xDF, 0xA3, 0x9F, 0x42, 0x86, 0x81, 0x01}
	for i := len(b); i < n; i++ {
		b = append(b, byte(i*31)^seed)
	}
	return b
}

func TestHostileFileNamesAreStoredAsOneElement(t *testing.T) {
	cases := []struct {
		label    string
		subject  string // the name in the NZB subject
		yencName string // the article's =ybegin name
	}{
		{"subject with ../", "../../../escape.mkv", "escape.mkv"},
		{"absolute subject", "/tmp/abs.mkv", "abs.mkv"},
		{"yEnc name with ../ (obfuscated subject)", "a1b2c3d4e5f6", "../../../yenc.mkv"},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			arts := map[string]newsArticle{
				"h1@x": {name: c.yencName, payload: mkvBytes(1000, 1)},
				"h2@x": {name: "other.mkv", payload: mkvBytes(1000, 2)},
			}
			names := parseNamesThroughNews(t, arts, [2]string{c.subject, "h1@x"}, [2]string{"other.mkv", "h2@x"})
			if len(names) != 2 {
				t.Fatalf("stored files %q, want 2", names)
			}
			for _, n := range names {
				checkOneElement(t, n)
			}
		})
	}
}

// A yEnc name= is bytes, often Windows-1252: an obfuscated subject takes the
// stored name from it. The entry store refuses a name that is not UTF-8, and
// a control character makes the folder's PROPFIND invalid XML.
func TestYencNameBytesAreStoredAsUTF8WithoutControls(t *testing.T) {
	for _, c := range []struct{ yname, want string }{
		{"Am\xe9lie.mkv", "Amélie.mkv"},
		{"Esc\x1bName.mkv", "EscName.mkv"},
	} {
		arts := map[string]newsArticle{
			"l1@x": {name: c.yname, payload: mkvBytes(1000, 7)},
			"l2@x": {name: "other.mkv", payload: mkvBytes(1000, 8)},
		}
		names := parseNamesThroughNews(t, arts, [2]string{"f9e8d7c6b5a4", "l1@x"}, [2]string{"other.mkv", "l2@x"})
		found := false
		for _, n := range names {
			checkOneElement(t, n)
			found = found || n == c.want
		}
		if !found {
			t.Errorf("yEnc name %q: stored names %q, want one named %q", c.yname, names, c.want)
		}
	}
}

// A RAR member named "x/.." has the base name "..": it must be stored under
// another name. proof5.rar holds one stored member "proof.jpg"; its name is
// replaced by one of the same length and the header CRC recomputed.
func TestRARMemberNamedDotDotGetsAnotherName(t *testing.T) {
	data := rarFixture(t, "proof5.rar")
	const hdrCRC, hdrStart = 0x18, 0x1c // the file header's CRC32 and size vint
	size := int(data[hdrStart])         // one-byte vint
	hdr := data[hdrStart : hdrStart+1+size]
	if crc32.ChecksumIEEE(hdr) != binary.LittleEndian.Uint32(data[hdrCRC:]) {
		t.Fatal("fixture layout changed: file header CRC not where expected")
	}
	i := bytes.Index(hdr, []byte("proof.jpg"))
	if i < 0 {
		t.Fatal("fixture layout changed: member name not in the file header")
	}
	copy(hdr[i:], "abcdef/..")
	binary.LittleEndian.PutUint32(data[hdrCRC:], crc32.ChecksumIEEE(hdr))

	posted := newPostedArticles()
	posted.bodies["proof-1"] = data
	group := &FileGroup{
		BaseName: "proof",
		Type:     storage.NZBFileTypeRar,
		Files: []nzbparser.NzbFile{{
			Filename: "proof.rar", Number: 1,
			Segments: nzbparser.NzbSegments{{Number: 1, Id: "proof-1", Bytes: len(data)}},
		}},
		Groups:   map[string]struct{}{"a.b.c": {}},
		metadata: &fileAnalysisResult{fileSize: int64(len(data)), lastFileSize: int64(len(data)), segmentSize: int64(len(data))},
	}
	p := &RARParser{logger: zerolog.Nop(), maxConcurrent: 1, fetchBody: posted.fetch}
	files, err := p.Process(context.Background(), group, "")
	if err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("stored %d files, want 1", len(files))
	}
	checkOneElement(t, files[0].Name)
	if files[0].Name != "proof" {
		t.Errorf("member %q stored as %q, want the archive's base name %q", files[0].InternalPath, files[0].Name, "proof")
	}
}
