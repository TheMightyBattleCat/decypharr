package realdebrid

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/common/rar"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func rarFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "usenet", "parser", "testdata", "rarvol", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// rarProvider is a provider whose one link unrestricts to archive, reported
// as filesize bytes long.
func rarProvider(t *testing.T, archive []byte, filesize int, unpack bool) *RealDebrid {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/unrestrict/link/":
			fmt.Fprintf(w, `{"link":%q,"download":%q,"filesize":%d}`, r.FormValue("link"), srv.URL+"/archive", filesize)
		case "/archive":
			http.ServeContent(w, r, "a.rar", time.Time{}, bytes.NewReader(archive))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	dc := config.Debrid{Name: "realdebrid", Provider: "realdebrid", APIKey: "key", DownloadAPIKeys: []string{"key"}, UnpackRar: unpack}
	return &RealDebrid{
		Host:                  srv.URL,
		accountsManager:       account.NewManager(dc, nil, zerolog.Nop()),
		autoExpiresLinksAfter: time.Hour,
		rarSemaphore:          make(chan struct{}, 2),
		config:                dc,
		logger:                zerolog.Nop(),
	}
}

type rdSelected struct {
	name string
	size int
}

func rarTorrentInfo(t *testing.T, links []string, selected ...rdSelected) torrentInfo {
	t.Helper()
	files := []map[string]any{}
	total := 0
	for i, f := range selected {
		files = append(files, map[string]any{"id": i + 1, "path": "/" + f.name, "bytes": f.size, "selected": 1})
		total += f.size
	}
	raw, err := json.Marshal(map[string]any{"bytes": total, "files": files, "links": links})
	if err != nil {
		t.Fatal(err)
	}
	var data torrentInfo
	if err := json.Unmarshal(raw, &data); err != nil {
		t.Fatal(err)
	}
	return data
}

// wantArchiveOnly fails unless files is the one whole-archive file, listed at
// the archive's own length.
func wantArchiveOnly(t *testing.T, files map[string]types.File, size int) {
	t.Helper()
	file, ok := files["Release.rar"]
	if len(files) != 1 || !ok {
		t.Fatalf("files = %#v, want only Release.rar", files)
	}
	if !file.IsRar || file.ByteRange != nil || file.Size != int64(size) {
		t.Fatalf("Release.rar: IsRar %v, range %v, size %d; want true, none, %d", file.IsRar, file.ByteRange, file.Size, size)
	}
}

var oneLink = []string{"https://example.test/archive"}

// A volume set's first volume holds only part of movie.mkv (RAR4), or cannot
// be read at all (RAR5): both list the archive itself.
func TestRarVolumeFallsBackAtArchiveSize(t *testing.T) {
	for _, tc := range []struct {
		fixture  string
		filesize bool // unrestrict reports the size
		unpack   bool
	}{
		{"rar4set.rar", true, true},
		{"rar5set.part1.rar", true, true},
		{"rar5set.part1.rar", false, true},
		{"rar5set.part1.rar", true, false},
	} {
		t.Run(fmt.Sprintf("%s/filesize=%v/unpack=%v", tc.fixture, tc.filesize, tc.unpack), func(t *testing.T) {
			archive := rarFixture(t, tc.fixture)
			filesize := 0
			if tc.filesize {
				filesize = len(archive)
			}
			r := rarProvider(t, archive, filesize, tc.unpack)
			data := rarTorrentInfo(t, oneLink, rdSelected{"movie.mkv", 12000}, rdSelected{"release.nfo", 3})
			files, err := r.getSelectedFiles(&types.Torrent{Id: "id", Name: "Release"}, data)
			if err != nil {
				t.Fatal(err)
			}
			wantArchiveOnly(t, files, len(archive))
		})
	}
}

// Only a whole, stored member of the provider's size is served from its byte
// range inside the archive.
func TestRarMapsOnlyWholeStoredMembers(t *testing.T) {
	archive := rarFixture(t, "proof4.rar")
	plain := rarProvider(t, archive, len(archive), true)
	reader, err := rar.NewReader(plain.Host + "/archive")
	if err != nil {
		t.Fatal(err)
	}
	members, err := reader.GetFiles()
	if err != nil || len(members) == 0 {
		t.Fatalf("members = %d, %v", len(members), err)
	}
	member := members[0]
	header := int(reader.HeaderEndPos)
	if archive[header+2] != rar.BlockFile {
		t.Fatalf("no file header at %d", header)
	}
	// The reader does not check header CRCs, so a patched header still parses.
	patched := func(patch func(h []byte)) []byte {
		data := slices.Clone(archive)
		patch(data[header:])
		return data
	}
	flag := func(bit uint16) []byte {
		return patched(func(h []byte) {
			binary.LittleEndian.PutUint16(h[3:5], binary.LittleEndian.Uint16(h[3:5])|bit)
		})
	}
	size := int(member.Size)
	// An encrypted member's packed size is padded to the 16-byte AES block,
	// so only a size of 16·n gets past the packed size check.
	if size%16 != 0 {
		t.Fatalf("member size %d is not a multiple of 16", size)
	}

	for _, tc := range []struct {
		name     string
		archive  []byte
		listSize int // the provider's size for the member
		mapped   bool
	}{
		{"stored", archive, size, true},
		{"continued from previous volume", flag(0x01), size, false},
		{"continued in next volume", flag(0x02), size, false},
		{"compressed", patched(func(h []byte) { h[25] = 0x33 }), size, false},
		{"unpacked size differs", patched(func(h []byte) { binary.LittleEndian.PutUint32(h[11:15], uint32(size+1)) }), size + 1, false},
		{"provider size differs", archive, size + 1, false},
		{"encrypted", flag(0x04), size, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := rarProvider(t, tc.archive, len(tc.archive), true)
			data := rarTorrentInfo(t, oneLink, rdSelected{member.Name(), tc.listSize}, rdSelected{"release.nfo", 3})
			files, err := r.getSelectedFiles(&types.Torrent{Id: "id", Name: "Release"}, data)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.mapped {
				wantArchiveOnly(t, files, len(tc.archive))
				return
			}
			file, ok := files[member.Name()]
			if len(files) != 1 || !ok || file.ByteRange == nil {
				t.Fatalf("files = %#v, want only %s with a byte range", files, member.Name())
			}
			got := tc.archive[file.ByteRange[0] : file.ByteRange[1]+1]
			if int64(len(got)) != file.Size || crc32.ChecksumIEEE(got) != member.CRC {
				t.Fatalf("range holds %d bytes, crc %08x; want %d, %08x", len(got), crc32.ChecksumIEEE(got), file.Size, member.CRC)
			}
		})
	}
}

func TestSelectedFilesWithoutEnoughLinksIsAnError(t *testing.T) {
	r := rarProvider(t, nil, 0, true)
	data := rarTorrentInfo(t, []string{"https://example.test/part1", "https://example.test/part2"},
		rdSelected{"a.mkv", 1}, rdSelected{"b.mkv", 1}, rdSelected{"c.mkv", 1})
	files, err := r.getSelectedFiles(&types.Torrent{Id: "id", Name: "Release"}, data)
	if err == nil {
		t.Fatalf("files = %#v with no error, want an error for 3 files and 2 links", files)
	}
}

// A stored side file or sample must not stand in for a movie that cannot be
// mapped: when the largest selected media file does not qualify, the archive
// itself is listed. Every member is a copy of proof4.rar's one member under a
// name of the same length; the selected sizes set which media file is the
// movie.
func TestRarFallsBackWhenTheMovieDoesNotQualify(t *testing.T) {
	archive := rarFixture(t, "proof4.rar")
	plain := rarProvider(t, archive, len(archive), true)
	reader, err := rar.NewReader(plain.Host + "/archive")
	if err != nil {
		t.Fatal(err)
	}
	members, err := reader.GetFiles()
	if err != nil || len(members) != 1 {
		t.Fatalf("members = %d, %v", len(members), err)
	}
	member := members[0]
	header := reader.HeaderEndPos
	end := member.DataOffset + member.CompressedSize
	block := archive[header:end]
	nameAt := bytes.Index(block, []byte(member.Path))
	if nameAt < 0 || len(member.Path) != len("proof.jpg") {
		t.Fatalf("member path %q not found in its header, or not 9 bytes", member.Path)
	}
	// build lays out the marker and main header, one copy of the member per
	// name, and the end block. The copy named compressed gets a compressed
	// method.
	build := func(compressed string, names ...string) []byte {
		out := slices.Clone(archive[:header])
		for _, name := range names {
			b := slices.Clone(block)
			copy(b[nameAt:], name)
			if name == compressed {
				b[25] = 0x33
			}
			out = append(out, b...)
		}
		return append(out, archive[end:]...)
	}
	size := int(member.Size)
	movie := func(n int) rdSelected { return rdSelected{"proof.mkv", n} }
	sample := func(n int) rdSelected { return rdSelected{"smple.mkv", n} }
	nfo := rdSelected{"proof.nfo", size}

	for _, tc := range []struct {
		name     string
		archive  []byte
		selected []rdSelected
		want     []string // mapped names; none means the archive alone
	}{
		{"compressed movie beside a stored nfo", build("proof.mkv", "proof.mkv", "proof.nfo"), []rdSelected{movie(size), nfo}, nil},
		{"stored movie beside a stored nfo", build("", "proof.mkv", "proof.nfo"), []rdSelected{movie(size), nfo}, []string{"proof.mkv", "proof.nfo"}},
		{"compressed movie beside a stored sample", build("proof.mkv", "proof.mkv", "smple.mkv"), []rdSelected{movie(size * 20), sample(size)}, nil},
		{"stored movie beside a compressed sample", build("smple.mkv", "proof.mkv", "smple.mkv"), []rdSelected{movie(size), sample(size / 2)}, []string{"proof.mkv"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := rarProvider(t, tc.archive, len(tc.archive), true)
			check, err := rar.NewReader(r.Host + "/archive")
			if err != nil {
				t.Fatal(err)
			}
			got, err := check.GetFiles()
			if err != nil || len(got) != 2 || got[0].Name() != tc.selected[0].name || got[1].Name() != tc.selected[1].name {
				t.Fatalf("fixture members = %v, %v; want %s and %s", got, err, tc.selected[0].name, tc.selected[1].name)
			}
			data := rarTorrentInfo(t, oneLink, tc.selected...)
			files, err := r.getSelectedFiles(&types.Torrent{Id: "id", Name: "Release"}, data)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == nil {
				wantArchiveOnly(t, files, len(tc.archive))
				return
			}
			if len(files) != len(tc.want) {
				t.Fatalf("files = %#v, want %v", files, tc.want)
			}
			for _, name := range tc.want {
				file, ok := files[name]
				if !ok || file.ByteRange == nil {
					t.Fatalf("%s: listed %v, range %v; want a byte range", name, ok, file.ByteRange)
				}
				body := tc.archive[file.ByteRange[0] : file.ByteRange[1]+1]
				if int64(len(body)) != file.Size || crc32.ChecksumIEEE(body) != member.CRC {
					t.Fatalf("%s: range holds %d bytes, crc %08x; want %d, %08x", name, len(body), crc32.ChecksumIEEE(body), file.Size, member.CRC)
				}
			}
		})
	}
}
