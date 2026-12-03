package manager

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

const voArticle = 700_000

// voFile builds a stored RAR file whose volumes hold the given article counts,
// in stored order. Each volume's first segment has a data start (its headers)
// and its segments are numbered from 1; message IDs are "<tag>-<n>" where tag
// names the volume.
func voFile(tags []string, articles []int) *storage.NZBFile {
	f := &storage.NZBFile{Name: "f.mkv", FileType: storage.NZBFileTypeRar}
	for k, tag := range tags {
		for n := 1; n <= articles[k]; n++ {
			s := storage.NZBSegment{Number: n, MessageID: fmt.Sprintf("%s-%d", tag, n), Bytes: voArticle}
			if n == 1 {
				s.SegmentDataStart = 100
				s.Bytes = voArticle - 100
			}
			f.Segments = append(f.Segments, s)
		}
	}
	return f
}

func rar5Head(num int) []byte {
	b := []byte("Rar!\x1a\x07\x01\x00")
	b = append(b, 0, 0, 0, 0, 0x08, 0x01, 0x00) // crc, size, type 1 (main), flags
	if num == 0 {
		return append(b, 0x01) // volume, no number field: the first volume
	}
	return append(b, 0x03, byte(num))
}

func rar4Head(first bool) []byte {
	flags := uint16(0x0001)
	if first {
		flags |= 0x0100
	}
	b := []byte("Rar!\x1a\x07\x00")
	b = append(b, 0, 0, 0x73)
	b = binary.LittleEndian.AppendUint16(b, flags)
	return binary.LittleEndian.AppendUint16(b, 13)
}

// rar4End is a volume's decoded tail ending in an end-of-archive block that
// stores num, with a valid header CRC.
func rar4End(num int) []byte {
	body := []byte{0x7B}
	body = binary.LittleEndian.AppendUint16(body, 0x400F)
	body = binary.LittleEndian.AppendUint16(body, 20)
	body = append(body, 1, 2, 3, 4) // data CRC
	body = binary.LittleEndian.AppendUint16(body, uint16(num))
	body = append(body, make([]byte, 7)...)
	crc := uint16(crc32.ChecksumIEEE(body))
	out := append([]byte("file data..."), byte(crc), byte(crc>>8))
	return append(out, body...)
}

type fakeHeads map[string]usenet.ArticleHead

func (h fakeHeads) head(_ context.Context, id string) (usenet.ArticleHead, error) {
	a, ok := h[id]
	if !ok {
		return usenet.ArticleHead{}, errors.New("430 no such article")
	}
	return a, nil
}

func TestShortVolumeBeforeFull(t *testing.T) {
	cases := []struct {
		name     string
		articles []int
		want     bool
	}{
		{"in order, final volume last", []int{10, 10, 10, 4}, false},
		// Lamplight: the short final volume stored before a full one.
		{"final volume before a full one", []int{10, 10, 4, 10}, true},
		// Kivi: the final volume far from the end.
		{"final volume in the middle", []int{10, 4, 10, 10, 10}, true},
		// A season-wide set's episode starts and ends mid-volume.
		{"partial first and last volume", []int{3, 10, 10, 10, 6}, false},
		{"two volumes", []int{4, 10}, false},
		{"no full size repeats", []int{10, 8, 6, 4}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tags := make([]string, len(c.articles))
			for k := range tags {
				tags[k] = fmt.Sprint("v", k)
			}
			f := voFile(tags, c.articles)
			if got := shortVolumeBeforeFull(layoutVolumes(f.Segments)); got != c.want {
				t.Fatalf("got %v, want %v (volumes %+v)", got, c.want, layoutVolumes(f.Segments))
			}
			if got := classifyGeometry(f, nil).shortVolume; got != c.want {
				t.Fatalf("classifyGeometry shortVolume %v, want %v", got, c.want)
			}
		})
	}
}

// Tide on Sark S02E01's .r00 volume stored as a file of its own starts
// mid-archive; its .rar volume, and a file whose header is not the one its
// data follows, do not.
func TestStartsMidArchive(t *testing.T) {
	mustHex := func(s string) []byte {
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	const tosRar = "526172211a0700b2ef7301010d00000000000000f8d974c291440014f0fa027db835fe02ee993c46864a89401430170020000000000000000000000074656e6569676874792d746f737330326530312e6d6b7600b01025761a45dfa3"
	const tosR00 = "526172211a0700f1fb7301000d00000000000000564174c391440014f0fa027db835fe026f7fe593864a89401430170020000000000000000000000074656e6569676874792d746f737330326530312e6d6b7600b010257653868dc9"
	file := func(sds int64) *storage.NZBFile {
		return &storage.NZBFile{Name: "teneighty-toss02e01.mkv", FileType: storage.NZBFileTypeRar,
			Segments: []storage.NZBSegment{{Number: 1, SegmentDataStart: sds, Bytes: 767912}}}
	}
	cases := []struct {
		name   string
		f      *storage.NZBFile
		prefix string
		want   bool
	}{
		{".r00 stored alone", file(88), tosR00, true},
		{".rar volume", file(88), tosRar, false},
		// A season-set episode starting mid-article after another file's
		// continued data: that header's data is not where this file starts.
		{"another file's header", file(500_000), tosR00, false},
		{"no data start", file(0), tosR00, false},
		{"not RAR", &storage.NZBFile{FileType: storage.NZBFileTypeMedia, Segments: []storage.NZBSegment{{SegmentDataStart: 88}}}, tosR00, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := startsMidArchive(c.f, mustHex(c.prefix)); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestLayoutVolumes(t *testing.T) {
	f := voFile([]string{"a", "b"}, []int{3, 2})
	// A volume stored without its header article still splits on the number.
	f.Segments = append(f.Segments, storage.NZBSegment{Number: 1, MessageID: "c-1", Bytes: 5}, storage.NZBSegment{Number: 2, MessageID: "c-2", Bytes: 5})
	vols := layoutVolumes(f.Segments)
	want := []layoutVolume{{first: 0, segs: 3, bytes: 3*voArticle - 100, header: true}, {first: 3, segs: 2, bytes: 2*voArticle - 100, header: true}, {first: 5, segs: 2, bytes: 10}}
	if len(vols) != len(want) {
		t.Fatalf("got %+v", vols)
	}
	for k := range want {
		if vols[k] != want[k] {
			t.Fatalf("volume %d: got %+v, want %+v", k, vols[k], want[k])
		}
	}
}

func TestCheckFileVolumeOrder(t *testing.T) {
	ctx := context.Background()
	tags := []string{"a", "b", "c", "d"}
	articles := []int{3, 3, 3, 2}

	t.Run("rar5 in order", func(t *testing.T) {
		heads := fakeHeads{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar5Head(k), Name: "obf" + tag, Part: 1}
		}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || v.misordered || v.numbered != 4 || v.source != volumeSourceRAR5Header {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	// Long Crossing: adjacent swaps.
	t.Run("rar5 swapped", func(t *testing.T) {
		heads := fakeHeads{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar5Head([]int{0, 1, 3, 2}[k]), Part: 1}
		}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || !v.misordered || v.position != 4 || v.number != 2 || v.prev != 3 || v.outOfPlace != 1 {
			t.Fatalf("got %+v, %v", v, err)
		}
		if v.detail() != "stored volume 4 of 4 is archive volume 2, after 3; 1 of 4 numbered volumes out of place (rar5_header)" {
			t.Fatalf("detail %q", v.detail())
		}
	})

	// A reused message ID serving another upload's article says nothing.
	t.Run("foreign article ignored", func(t *testing.T) {
		heads := fakeHeads{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar5Head(k), Part: 1}
		}
		heads["b-1"] = usenet.ArticleHead{Prefix: rar5Head(0), Name: "9ae7a116d98fab6b", Part: 3435}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || v.misordered || v.numbered != 3 {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	// Lamplight: RAR4 headers carry no number; the yEnc names do.
	t.Run("rar4 by yenc names", func(t *testing.T) {
		heads := fakeHeads{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar4Head(k == 0), Name: fmt.Sprintf("bpnq7qsg.part%02d.rar", []int{1, 2, 4, 3}[k]), Part: 1}
		}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || !v.misordered || v.source != volumeSourceYencName || v.position != 4 {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	t.Run("names from two sets are not trusted", func(t *testing.T) {
		heads := fakeHeads{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar4Head(k == 0), Name: fmt.Sprintf("set%d.part%02d.rar", k%2, k+1), Part: 1}
		}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || v.source != volumeSourceRAR4First || v.misordered {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	// Kivi: obfuscated names, RAR4; the end-of-archive numbers via Par2Source.
	t.Run("rar4 by end-of-archive numbers", func(t *testing.T) {
		f := voFile(tags, articles)
		heads := fakeHeads{}
		var posted []storage.PostedFileRef
		bodies := map[string][]byte{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar4Head(k == 0), Name: "obfuscated" + tag, Part: 1}
			p := storage.PostedFileRef{Name: "obfuscated" + tag}
			for n := 1; n <= articles[k]+1; n++ { // one more article: the recovery record
				p.Segments = append(p.Segments, storage.Par2SegmentRef{MessageID: fmt.Sprintf("%s-%d", tag, n)})
			}
			posted = append(posted, p)
			bodies[fmt.Sprintf("%s-%d", tag, articles[k]+1)] = rar4End([]int{0, 3, 1, 2}[k])
		}
		body := func(_ context.Context, id string) ([]byte, error) {
			if b, ok := bodies[id]; ok {
				return b, nil
			}
			return make([]byte, 64), nil
		}
		v, err := checkFileVolumeOrder(ctx, f, posted, heads.head, body)
		if err != nil || !v.misordered || v.source != volumeSourceRAR4End || v.position != 3 || v.number != 1 || v.prev != 3 {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	t.Run("rar4 first volume stored later", func(t *testing.T) {
		heads := fakeHeads{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar4Head(k == 2), Name: "obfuscated" + tag, Part: 1}
		}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || !v.misordered || v.source != volumeSourceRAR4First || v.position != 3 {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	t.Run("rar4 with nothing to order by", func(t *testing.T) {
		heads := fakeHeads{}
		for _, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar4Head(false), Name: "obfuscated" + tag, Part: 1}
		}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || v.misordered || v.source != "" {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	// Finding Ada: an episode starts inside a volume of a season-wide set; its
	// first stored article is not a volume's first.
	t.Run("file starting mid-volume", func(t *testing.T) {
		heads := fakeHeads{}
		for k, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: rar5Head(65 + k), Part: 1}
		}
		heads["a-1"] = usenet.ArticleHead{Prefix: []byte("mid-volume data, a file header of the next episode"), Part: 40}
		v, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil)
		if err != nil || v.misordered || v.numbered != 3 {
			t.Fatalf("got %+v, %v", v, err)
		}
	})

	t.Run("fetch error, no verdict", func(t *testing.T) {
		heads := fakeHeads{"a-1": {Prefix: rar5Head(0), Part: 1}}
		if _, err := checkFileVolumeOrder(ctx, voFile(tags, articles), nil, heads.head, nil); err == nil {
			t.Fatal("a failed fetch gave a verdict")
		}
	})

	t.Run("single volume", func(t *testing.T) {
		v, err := checkFileVolumeOrder(ctx, voFile([]string{"a"}, []int{3}), nil, fakeHeads{}.head, nil)
		if err != nil || v.misordered || v.volumes != 1 {
			t.Fatalf("got %+v, %v", v, err)
		}
	})
}

func TestVolumeOrderKey(t *testing.T) {
	tags, articles := []string{"a", "b", "c", "d"}, []int{3, 3, 3, 2}
	f := voFile(tags, articles)
	if volumeOrderKey("id", f) != volumeOrderKey("id", voFile(tags, articles)) {
		t.Fatal("the same layout gave two keys")
	}
	// Two volumes swapped mid-file keep the first and last articles: the
	// reordered file has to be checked again all the same.
	swapped := voFile([]string{"a", "c", "b", "d"}, articles)
	if swapped.Segments[0].MessageID != f.Segments[0].MessageID ||
		swapped.Segments[len(swapped.Segments)-1].MessageID != f.Segments[len(f.Segments)-1].MessageID {
		t.Fatal("test layout should keep its first and last articles")
	}
	if volumeOrderKey("id", f) == volumeOrderKey("id", swapped) {
		t.Fatal("a file with two middle volumes swapped kept its key")
	}
	if volumeOrderKey("id", f) == volumeOrderKey("other", f) {
		t.Fatal("another release's file shares the key")
	}
}

func TestMergeVolumeOrderChecks(t *testing.T) {
	prior := []storage.VolumeOrderCheck{
		{FileName: "b.mkv", Layout: "old"},
		{FileName: "gone.mkv", Layout: "x"},
		{FileName: "c.mkv", Layout: "kept", Misordered: true, Detail: "d"},
	}
	results := []fileResult{
		{name: "a.mkv", volumeCheck: &storage.VolumeOrderCheck{FileName: "a.mkv", Layout: "new", Misordered: true}},
		{name: "b.mkv", volumeCheck: &storage.VolumeOrderCheck{FileName: "b.mkv", Layout: "new"}},
		{name: "c.mkv"}, // no verdict this probe: the earlier one stays
		{name: "d.mkv"}, // not a multi-volume RAR file
	}
	got := mergeVolumeOrderChecks(prior, []string{"a.mkv", "b.mkv", "c.mkv", "d.mkv"}, results)
	if len(got) != 3 {
		t.Fatalf("got %+v", got)
	}
	if got[0].FileName != "a.mkv" || !got[0].Misordered || got[1].FileName != "b.mkv" || got[1].Layout != "new" ||
		got[2].FileName != "c.mkv" || got[2].Layout != "kept" || !got[2].Misordered {
		t.Fatalf("got %+v", got)
	}
	if mergeVolumeOrderChecks(nil, []string{"d.mkv"}, results[3:]) != nil {
		t.Fatal("an entry with no checks should store none")
	}
}

// A recorded verdict has to come back from the store, or every probe would
// read the volumes' headers again.
func TestVolumeOrderChecksAreStored(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, err := storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := storage.VolumeOrderCheck{FileName: "a.mkv", Layout: "0011223344556677", Volumes: 112, Numbered: 112,
		Source: volumeSourceYencName, Misordered: true, Detail: "stored volume 45 of 112 is archive volume 44, after 45",
		CheckedAt: time.Now().UTC().Truncate(time.Second)}
	h := &storage.EntryHealth{EntryName: "entry", Status: storage.HealthHealthy, VolumeOrderChecks: []storage.VolumeOrderCheck{want}}
	if err := s.SaveEntryHealth(h); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetEntryHealth("entry")
	if err != nil || got == nil || len(got.VolumeOrderChecks) != 1 || got.VolumeOrderChecks[0] != want {
		t.Fatalf("got %+v, %v", got, err)
	}
}

// Clear state on the Repair page deletes health records; the volume-order
// checks and decode stamps have to outlive it, until the stamps are cleared by
// their own action.
func TestClearStateKeepsVolumeOrderChecksAndDecodeStamps(t *testing.T) {
	s, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	check := storage.VolumeOrderCheck{FileName: "a.mkv", Layout: "k", Volumes: 3, Numbered: 3, Source: volumeSourceRAR5Header}
	stamped := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, h := range []*storage.EntryHealth{
		{EntryName: "checked", Status: storage.HealthHealthy, DecodeVerifiedFingerprint: "fp", VolumeOrderChecks: []storage.VolumeOrderCheck{check}},
		{EntryName: "plain", Status: storage.HealthHealthy},
		{EntryName: "stamped", Status: storage.HealthHealthy, LastCheckedAt: stamped,
			DecodeVerifiedAt: stamped, DecodeVerifiedFingerprint: "fp2", DecodeVerifiedCoverage: "partial"},
		{EntryName: "broken", Status: storage.HealthBroken, VolumeOrderChecks: []storage.VolumeOrderCheck{check}},
	} {
		if err := s.SaveEntryHealth(h); err != nil {
			t.Fatal(err)
		}
	}
	n, err := s.ClearEntryHealthByStatuses([]storage.HealthStatus{storage.HealthHealthy})
	if err != nil || n != 3 {
		t.Fatalf("cleared %d, %v", n, err)
	}
	if h, _ := s.GetEntryHealth("plain"); h != nil {
		t.Fatalf("a record with no checks should be deleted, got %+v", h)
	}
	h, err := s.GetEntryHealth("checked")
	if err != nil || h == nil || h.Status != storage.HealthUnknown || !h.DecodeVerifiedAt.IsZero() ||
		len(h.VolumeOrderChecks) != 1 || h.VolumeOrderChecks[0] != check {
		t.Fatalf("got %+v, %v", h, err)
	}
	h, err = s.GetEntryHealth("stamped")
	if err != nil || h == nil || h.Status != storage.HealthUnknown || !h.LastCheckedAt.IsZero() ||
		!h.DecodeVerifiedAt.Equal(stamped) || h.DecodeVerifiedFingerprint != "fp2" || h.DecodeVerifiedCoverage != "partial" {
		t.Fatalf("the decode stamp should outlive the clear: %+v, %v", h, err)
	}
	if h, _ := s.GetEntryHealth("broken"); h == nil || h.Status != storage.HealthBroken {
		t.Fatalf("a status that was not cleared changed: %+v", h)
	}
	// With the decode box ticked the page clears the stamps next.
	if n, err := s.ClearAllDecodeVerification(); err != nil || n != 1 {
		t.Fatalf("cleared %d stamps, %v", n, err)
	}
	if h, _ := s.GetEntryHealth("stamped"); h == nil || !h.DecodeVerifiedAt.IsZero() ||
		h.DecodeVerifiedFingerprint != "" || h.DecodeVerifiedCoverage != "" {
		t.Fatalf("stamp not cleared: %+v", h)
	}
}

// mkvCluster is file bytes holding a Matroska Cluster that opens at ts.
func mkvCluster(ts int) []byte {
	out := append(make([]byte, 100), []byte("video...")...)                    // 100 = voFile's data start
	out = append(out, 0x1F, 0x43, 0xB6, 0x75, 0x01, 0, 0, 0, 0, 0, 0x10, 0x00) // ID, 8-byte size
	return append(out, 0xE7, 0x83, byte(ts>>16), byte(ts>>8), byte(ts))
}

func TestClusterTimestamp(t *testing.T) {
	if ts, ok := clusterTimestamp(mkvCluster(3089336)[100:]); !ok || ts != 3089336 {
		t.Fatalf("got %d, %v", ts, ok)
	}
	// The ID bytes by chance, with no Timestamp element after the size.
	chance := []byte{9, 9, 0x1F, 0x43, 0xB6, 0x75, 0x85, 0x11, 0x22, 0x33}
	if _, ok := clusterTimestamp(chance); ok {
		t.Fatal("took chance bytes for a Cluster")
	}
	// A chance match before a real Cluster does not hide it.
	if ts, ok := clusterTimestamp(append(chance, mkvCluster(42)[100:]...)); !ok || ts != 42 {
		t.Fatalf("got %d, %v", ts, ok)
	}
	if _, ok := clusterTimestamp([]byte{0x1F, 0x43, 0xB6, 0x75}); ok {
		t.Fatal("a cut-off Cluster gave a timestamp")
	}
}

// Old RAR4 volumes with no numbers anywhere: the stored Matroska file's own
// Cluster timestamps order the volumes.
func TestCheckFileVolumeOrderByClusterTimestamps(t *testing.T) {
	ctx := context.Background()
	tags := []string{"a", "b", "c", "d"}
	articles := []int{3, 3, 3, 2}
	run := func(times map[string]int, stored bool, name string) (volumeOrderVerdict, error) {
		heads := fakeHeads{}
		for _, tag := range tags {
			heads[tag+"-1"] = usenet.ArticleHead{Prefix: []byte("no archive header here"), Name: "obf", Part: 1}
		}
		f := voFile(tags, articles)
		f.IsStored, f.Name = stored, name
		body := func(_ context.Context, id string) ([]byte, error) {
			if ts, ok := times[id]; ok {
				return mkvCluster(ts), nil
			}
			return make([]byte, 400), nil
		}
		return checkFileVolumeOrder(ctx, f, nil, heads.head, body)
	}

	v, err := run(map[string]int{"a-1": 0, "b-1": 9000, "c-1": 18000, "d-1": 27000}, true, "f.mkv")
	if err != nil || v.misordered || v.numbered != 4 || v.source != volumeSourceMatroska {
		t.Fatalf("in order: got %+v, %v", v, err)
	}
	v, err = run(map[string]int{"a-1": 0, "b-1": 18000, "c-1": 9000, "d-1": 27000}, true, "f.mkv")
	if err != nil || !v.misordered || v.position != 3 || v.outOfPlace != 1 {
		t.Fatalf("swapped: got %+v, %v", v, err)
	}
	// A volume whose first article opens no Cluster is left out, not guessed.
	v, err = run(map[string]int{"a-1": 0, "c-1": 18000, "d-1": 9000}, true, "f.mkv")
	if err != nil || !v.misordered || v.numbered != 3 || v.position != 4 {
		t.Fatalf("one unread: got %+v, %v", v, err)
	}
	// One timestamp orders nothing.
	if v, err = run(map[string]int{"b-1": 9000}, true, "f.mkv"); err != nil || v.source != "" || v.misordered {
		t.Fatalf("one timestamp: got %+v, %v", v, err)
	}
	// Compressed data and other containers are not raw Matroska.
	if v, err = run(map[string]int{"a-1": 9000, "b-1": 0}, false, "f.mkv"); err != nil || v.source != "" {
		t.Fatalf("compressed: got %+v, %v", v, err)
	}
	if v, err = run(map[string]int{"a-1": 9000, "b-1": 0}, true, "f.mp4"); err != nil || v.source != "" {
		t.Fatalf("mp4: got %+v, %v", v, err)
	}
}
