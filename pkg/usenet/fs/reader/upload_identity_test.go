package reader

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// yencArticle is one article a fake provider serves: n bytes of fill
// (decoding to fill-42) as part of total of the posted file name of size
// bytes, starting at begin (1-based).
type yencArticle struct {
	name        string
	size        int64
	part, total int
	begin, n    int
	fill        byte
	noName      bool // leave name= out of =ybegin
}

func (a yencArticle) encode() string {
	var enc strings.Builder
	name := " name=" + a.name
	if a.noName {
		name = ""
	}
	fmt.Fprintf(&enc, "=ybegin part=%d total=%d line=128 size=%d%s\r\n", a.part, a.total, a.size, name)
	fmt.Fprintf(&enc, "=ypart begin=%d end=%d\r\n", a.begin, a.begin+a.n-1)
	for i := range a.n {
		enc.WriteByte(a.fill) // 'a'..'z' need no escaping
		if (i+1)%128 == 0 {
			enc.WriteString("\r\n")
		}
	}
	if a.n%128 != 0 {
		enc.WriteString("\r\n")
	}
	fmt.Fprintf(&enc, "=yend size=%d part=%d\r\n", a.n, a.part)
	return enc.String()
}

// serveArticles starts a fake NNTP server answering BODY per Message-ID;
// an ID it does not hold gets a 430.
func serveArticles(t *testing.T, articles map[string]yencArticle) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	bodies := map[string]string{}
	for id, a := range articles {
		bodies[id] = a.encode()
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				_, _ = c.Write([]byte("200 fake ready\r\n"))
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					cmd, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
					switch strings.ToUpper(cmd) {
					case "BODY":
						if body, ok := bodies[arg]; ok {
							_, _ = c.Write([]byte("222 0 " + arg + "\r\n" + body + ".\r\n"))
						} else {
							_, _ = c.Write([]byte("430 no such article\r\n"))
						}
					case "QUIT":
						_, _ = c.Write([]byte("205 bye\r\n"))
						return
					case "DATE":
						_, _ = c.Write([]byte("111 20261202120000\r\n"))
					default:
						_, _ = c.Write([]byte("500 unknown command\r\n"))
					}
				}
			}(c)
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// identityFetcher builds a fetcher for segs over the given provider ports
// (first = highest priority; the second, if any, dialled as "localhost" so
// the two count as different hosts).
func identityFetcher(t *testing.T, segs []SegmentMeta, ports ...int) (*SegmentFetcher, *SegmentCache) {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	oldForced := forceMissingMessageIDs
	forceMissingMessageIDs = func() map[string]struct{} { return nil }
	t.Cleanup(func() { forceMissingMessageIDs = oldForced })

	hosts := []string{"127.0.0.1", "localhost"}
	var provs []config.UsenetProvider
	for i, p := range ports {
		if hosts[i] == "localhost" {
			probe, err := net.DialTimeout("tcp", net.JoinHostPort("localhost", strconv.Itoa(p)), time.Second)
			if err != nil {
				t.Skipf("localhost does not reach 127.0.0.1: %v", err)
			}
			_ = probe.Close()
		}
		provs = append(provs, config.UsenetProvider{Host: hosts[i], Port: p, MaxConnections: 2, Priority: i + 1})
	}
	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{Providers: provs, MaxConnections: 4}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	rcfg := DefaultConfig()
	rcfg.DiskPath = t.TempDir()
	rcfg.DownloadTimeout = 5 * time.Second
	ctx := context.Background()
	stats := &ReaderStats{}
	cache, err := NewSegmentCache(ctx, segs, rcfg, stats, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	sf := NewSegmentFetcher(ctx, client, cache, rcfg, stats, zerolog.Nop())
	t.Cleanup(sf.Close)
	return sf, cache
}

func fetchSeg(t *testing.T, sf *SegmentFetcher, idx int) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return sf.Fetch(ctx, idx)
}

// slotIs reports whether segment idx's cached bytes are n copies of fill-42.
func slotIs(cache *SegmentCache, idx, n int, fill byte) bool {
	got := make([]byte, n)
	m, ok := cache.ReadInto(idx, got)
	return ok && m == n && bytes.Equal(got, bytes.Repeat([]byte{fill - 42}, n))
}

const idPart = 1000

// plainSegs is a plain file of parts segments of idPart bytes, numbered 1..parts.
func plainSegs(prefix string, parts int) []SegmentMeta {
	segs := make([]SegmentMeta, parts)
	for i := range segs {
		segs[i] = SegmentMeta{
			MessageID:   fmt.Sprintf("<%s%d@test>", prefix, i+1),
			Number:      i + 1,
			Bytes:       idPart,
			StartOffset: int64(i * idPart),
			EndOffset:   int64((i+1)*idPart - 1),
		}
	}
	return segs
}

func plainArticles(prefix, name string, parts int, fill byte) map[string]yencArticle {
	out := map[string]yencArticle{}
	for i := range parts {
		out[fmt.Sprintf("<%s%d@test>", prefix, i+1)] = yencArticle{
			name: name, size: int64(parts * idPart), part: i + 1, total: parts,
			begin: i*idPart + 1, n: idPart, fill: fill,
		}
	}
	return out
}

// T-25: another upload's article with this slot's part number, part size and
// offsets but its own yEnc name, size and total is refused once two of the
// file's articles agreed on theirs. With a second provider holding the right
// copy, that copy is served; with none, the fetch fails instead of serving
// the foreign bytes.
func TestSameGeometryForeignArticleRefusedByIdentity(t *testing.T) {
	const parts = 4
	const k = 2 // third segment
	for _, p2HoldsIt := range []bool{true, false} {
		name := map[bool]string{true: "p2_holds_it", false: "one_provider"}[p2HoldsIt]
		t.Run(name, func(t *testing.T) {
			segs := plainSegs("t25"+name, parts)
			p1 := plainArticles("t25"+name, "Right.Release.2023.mkv", parts, 'a')
			id := segs[k].MessageID
			p1[id] = yencArticle{
				name: "Another.Upload.2019.mkv", size: 30 * idPart, part: k + 1, total: 30,
				begin: k*idPart + 1, n: idPart, fill: 'b',
			}
			ports := []int{serveArticles(t, p1)}
			if p2HoldsIt {
				ports = append(ports, serveArticles(t, plainArticles("t25"+name, "Right.Release.2023.mkv", parts, 'a')))
			}
			sf, cache := identityFetcher(t, segs, ports...)

			for i := range k {
				if err := fetchSeg(t, sf, i); err != nil {
					t.Fatalf("fetch segment %d: %v", i, err)
				}
			}
			err := fetchSeg(t, sf, k)
			if slotIs(cache, k, idPart, 'b') {
				t.Fatalf("the other upload's article was committed as segment %d (fetch err %v)", k, err)
			}
			if p2HoldsIt {
				if err != nil {
					t.Fatalf("fetch with the right copy on the second provider: %v", err)
				}
				if !slotIs(cache, k, idPart, 'a') {
					t.Fatal("slot does not hold the second provider's right copy")
				}
				if got := bodyForeign(t, sf.client); got["127.0.0.1"] != 1 || got["localhost"] != 0 {
					t.Fatalf("body_foreign = %v, want 127.0.0.1:1 localhost:0", got)
				}
			} else if err == nil {
				t.Fatal("fetch served something although the only provider holds another upload's article")
			}
			// The rest of the file is still accepted.
			if err := fetchSeg(t, sf, parts-1); err != nil || !slotIs(cache, parts-1, idPart, 'a') {
				t.Fatalf("last segment after the refusal: err %v", err)
			}
		})
	}
}

// volumeSegs is volume v (1-based) of an extracted member: parts segments
// numbered 1..parts, laid after the earlier volumes' parts, each article
// carrying the volume's own name, size and total. posted is the segments'
// PostedFile (0 for a record stored before segments carried one).
func volumeSegs(prefix string, v, parts, posted int, fill byte) (segs []SegmentMeta, arts map[string]yencArticle) {
	arts = map[string]yencArticle{}
	for i := range parts {
		id := fmt.Sprintf("<%svol%d-%d@test>", prefix, v, i+1)
		off := int64(((v-1)*parts + i) * idPart)
		segs = append(segs, SegmentMeta{MessageID: id, Number: i + 1, Bytes: idPart, StartOffset: off, EndOffset: off + idPart - 1, PostedFile: posted})
		arts[id] = volumeArticle(v, parts, i+1, fill)
	}
	return segs, arts
}

// volumeArticle is part of volume v as volumeSegs posts it.
func volumeArticle(v, parts, part int, fill byte) yencArticle {
	return yencArticle{
		name: fmt.Sprintf("x7f3a9.part%d.rar", v), size: int64(parts*idPart + v*17), part: part, total: parts,
		begin: (part-1)*idPart + 1, n: idPart, fill: fill,
	}
}

// An extracted RAR member stored before segments said which posted file
// they came from: two posted volumes, each with its own name, size and
// total and numbers starting again at 1. It never learns, and every real
// article of both volumes stays accepted after several commits.
func TestTwoVolumeMemberNeverLearnsIdentity(t *testing.T) {
	s1, a1 := volumeSegs("", 1, 3, 0, 'a')
	s2, a2 := volumeSegs("", 2, 3, 0, 'c')
	for id, a := range a2 {
		a1[id] = a
	}
	sf, cache := identityFetcher(t, append(s1, s2...), serveArticles(t, a1))
	for i := range 6 {
		if err := fetchSeg(t, sf, i); err != nil {
			t.Fatalf("fetch segment %d (volume %d): %v", i, i/3+1, err)
		}
		fill := byte('a')
		if i >= 3 {
			fill = 'c'
		}
		if !slotIs(cache, i, idPart, fill) {
			t.Fatalf("segment %d does not hold its volume's article", i)
		}
	}
	for _, seg := range []*SegmentMeta{&s1[0], &s2[0]} {
		if id := sf.identity.identity(seg); id != nil {
			t.Fatalf("a two-volume member without posted files learned an identity: %+v", *id)
		}
	}
}

// The same member with each segment's posted file known: each volume
// learns its own identity, every real article of both stays accepted, and
// an article of the second volume's slot carrying the first volume's name,
// size and total (same part number, part size and offsets) is refused. With
// the right copy on a second provider that copy is served; with one
// provider the fetch fails instead of storing it.
func TestTwoVolumeMemberLearnsIdentityPerVolume(t *testing.T) {
	const parts = 4
	const k = 2 // third part of volume 2
	for _, p2HoldsIt := range []bool{true, false} {
		name := map[bool]string{true: "p2_holds_it", false: "one_provider"}[p2HoldsIt]
		t.Run(name, func(t *testing.T) {
			s1, a1 := volumeSegs(name, 1, parts, 1, 'a')
			s2, a2 := volumeSegs(name, 2, parts, 2, 'c')
			right := map[string]yencArticle{}
			for id, a := range a1 {
				right[id] = a
			}
			for id, a := range a2 {
				right[id] = a
			}
			p1 := map[string]yencArticle{}
			for id, a := range right {
				p1[id] = a
			}
			foreign := volumeArticle(1, parts, k+1, 'b')
			p1[s2[k].MessageID] = foreign
			ports := []int{serveArticles(t, p1)}
			if p2HoldsIt {
				ports = append(ports, serveArticles(t, right))
			}
			segs := append(append([]SegmentMeta{}, s1...), s2...)
			sf, cache := identityFetcher(t, segs, ports...)

			for i := range parts {
				if err := fetchSeg(t, sf, i); err != nil || !slotIs(cache, i, idPart, 'a') {
					t.Fatalf("volume 1 segment %d: err %v", i, err)
				}
			}
			for i := range k {
				if err := fetchSeg(t, sf, parts+i); err != nil || !slotIs(cache, parts+i, idPart, 'c') {
					t.Fatalf("volume 2 segment %d: err %v", i, err)
				}
			}
			id1, id2 := sf.identity.identity(&segs[0]), sf.identity.identity(&segs[parts])
			if id1 == nil || id1.name != "x7f3a9.part1.rar" || id2 == nil || id2.name != "x7f3a9.part2.rar" {
				t.Fatalf("learned identities %+v / %+v, want each volume's own", id1, id2)
			}

			err := fetchSeg(t, sf, parts+k)
			if slotIs(cache, parts+k, idPart, 'b') {
				t.Fatalf("volume 1's article was committed in volume 2's slot (fetch err %v)", err)
			}
			if p2HoldsIt {
				if err != nil || !slotIs(cache, parts+k, idPart, 'c') {
					t.Fatalf("slot does not hold the second provider's right copy (err %v)", err)
				}
				if got := bodyForeign(t, sf.client); got["127.0.0.1"] != 1 || got["localhost"] != 0 {
					t.Fatalf("body_foreign = %v, want 127.0.0.1:1 localhost:0", got)
				}
			} else if err == nil {
				t.Fatal("fetch served something although the only provider holds another volume's article")
			}
			// The rest of volume 2 is still accepted.
			if err := fetchSeg(t, sf, 2*parts-1); err != nil || !slotIs(cache, 2*parts-1, idPart, 'c') {
				t.Fatalf("last segment after the refusal: err %v", err)
			}
		})
	}
}

func TestOnePostedFile(t *testing.T) {
	list := func(nums ...int) func(int) *SegmentMeta {
		return func(i int) *SegmentMeta { return &SegmentMeta{Number: nums[i]} }
	}
	tests := []struct {
		name string
		nums []int
		want bool
	}{
		{"plain file", []int{1, 2, 3, 4}, true},
		{"plain range starting mid-file", []int{5, 6, 7}, true},
		{"single segment", []int{1}, true},
		{"two volumes, numbers reset", []int{1, 2, 3, 1, 2}, false},
		{"gap", []int{1, 2, 4, 5}, false},
		{"repeat", []int{1, 2, 2, 3}, false},
		{"no numbers", []int{0, 0, 0}, false},
		{"empty", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := onePostedFile(list(tt.nums...), len(tt.nums)); got != tt.want {
				t.Fatalf("onePostedFile(%v) = %v, want %v", tt.nums, got, tt.want)
			}
		})
	}
}

func TestIdentityLearnerAndMismatch(t *testing.T) {
	part := func(n int64, name string, size, total int64) *nntp.YencMetadata {
		return &nntp.YencMetadata{Name: name, Size: size, Part: n, Total: total, PartSize: idPart}
	}
	seg := func(n int) *SegmentMeta { return &SegmentMeta{Number: n, Bytes: idPart} }
	const obf = "a8f3e1c94b7d" // obfuscated, but one name for the whole upload
	learnerFor := func(segs ...*SegmentMeta) *identityLearner {
		l := &identityLearner{}
		l.init(func(i int) *SegmentMeta { return segs[i] }, len(segs))
		return l
	}
	plainLearner := func() *identityLearner {
		return learnerFor(seg(1), seg(2), seg(3), seg(4))
	}
	learned := func(t *testing.T, metas ...*nntp.YencMetadata) *uploadIdentity {
		t.Helper()
		l := plainLearner()
		for i, m := range metas {
			l.observe(m, seg(i+1))
		}
		return l.identity(seg(1))
	}

	t.Run("learned, then another name is refused", func(t *testing.T) {
		id := learned(t, part(1, obf, 9000, 9), part(2, obf, 9000, 9))
		if id == nil {
			t.Fatal("two agreeing commits learned nothing")
		}
		if identityMismatch(part(3, "Another.Upload.mkv", 9000, 9), id) == "" {
			t.Fatal("another name was accepted")
		}
	})
	t.Run("learned, then another total size is refused", func(t *testing.T) {
		id := learned(t, part(1, obf, 9000, 9), part(2, obf, 9000, 9))
		if identityMismatch(part(3, obf, 27000, 9), id) == "" {
			t.Fatal("another file size was accepted")
		}
	})
	t.Run("learned, then another part total is refused", func(t *testing.T) {
		id := learned(t, part(1, obf, 9000, 9), part(2, obf, 9000, 9))
		if identityMismatch(part(3, obf, 9000, 30), id) == "" {
			t.Fatal("another part total was accepted")
		}
	})
	t.Run("consistent obfuscated name is accepted", func(t *testing.T) {
		id := learned(t, part(1, obf, 9000, 9), part(2, obf, 9000, 9))
		if r := identityMismatch(part(3, obf, 9000, 9), id); r != "" {
			t.Fatalf("the file's own article was refused: %s", r)
		}
	})
	t.Run("no name or size in the headers never learns", func(t *testing.T) {
		if id := learned(t, part(1, "", 0, 9), part(2, "", 0, 9), part(3, "", 0, 9)); id != nil {
			t.Fatalf("learned %+v from articles carrying no name or size", *id)
		}
	})
	t.Run("a body without name or size is accepted after learning", func(t *testing.T) {
		id := learned(t, part(1, obf, 9000, 9), part(2, obf, 9000, 9))
		if r := identityMismatch(part(3, "", 0, 0), id); r != "" {
			t.Fatalf("a header-less body was refused: %s", r)
		}
	})
	t.Run("first two disagree: learning stops", func(t *testing.T) {
		if id := learned(t, part(1, obf, 9000, 9), part(2, "Another.Upload.mkv", 30000, 30), part(3, obf, 9000, 9), part(4, obf, 9000, 9)); id != nil {
			t.Fatalf("learned %+v after the first two commits disagreed", *id)
		}
	})
	t.Run("a part number that does not match its segment does not count", func(t *testing.T) {
		l := plainLearner()
		l.observe(part(7, "Another.Upload.mkv", 30000, 30), seg(1))
		l.observe(part(2, obf, 9000, 9), seg(2))
		l.observe(part(3, obf, 9000, 9), seg(3))
		id := l.identity(seg(1))
		if id == nil || id.name != obf {
			t.Fatalf("identity = %+v, want the file's own", id)
		}
	})
	t.Run("a list without posted files that is not one run never learns", func(t *testing.T) {
		l := learnerFor(seg(1), seg(2), seg(1), seg(2))
		for i := 1; i <= 2; i++ {
			l.observe(part(int64(i), obf, 9000, 9), seg(i))
		}
		if id := l.identity(seg(1)); id != nil {
			t.Fatalf("learned %+v for two volumes without posted files", *id)
		}
	})
	vseg := func(posted, n int) *SegmentMeta { return &SegmentMeta{Number: n, Bytes: idPart, PostedFile: posted} }
	t.Run("posted files learn one identity each", func(t *testing.T) {
		l := learnerFor(vseg(1, 1), vseg(1, 2), vseg(2, 1), vseg(2, 2))
		l.observe(part(1, "v1.rar", 2000, 2), vseg(1, 1))
		l.observe(part(1, "v2.rar", 2100, 2), vseg(2, 1))
		l.observe(part(2, "v1.rar", 2000, 2), vseg(1, 2))
		l.observe(part(2, "v2.rar", 2100, 2), vseg(2, 2))
		id1, id2 := l.identity(vseg(1, 1)), l.identity(vseg(2, 1))
		if id1 == nil || id1.name != "v1.rar" || id2 == nil || id2.name != "v2.rar" {
			t.Fatalf("identities %+v / %+v, want v1.rar / v2.rar", id1, id2)
		}
		if r := identityMismatch(part(2, "v2.rar", 2100, 2), id2); r != "" {
			t.Fatalf("volume 2's own article refused: %s", r)
		}
		if identityMismatch(part(2, "v1.rar", 2000, 2), id2) == "" {
			t.Fatal("volume 1's article accepted for volume 2")
		}
	})
	t.Run("one posted file whose first two disagree stops alone", func(t *testing.T) {
		l := learnerFor(vseg(1, 1), vseg(1, 2), vseg(2, 1), vseg(2, 2), vseg(2, 3))
		l.observe(part(1, "v1.rar", 2000, 2), vseg(1, 1))
		l.observe(part(2, "x.mkv", 9000, 9), vseg(1, 2))
		l.observe(part(1, "v2.rar", 3000, 3), vseg(2, 1))
		l.observe(part(2, "v2.rar", 3000, 3), vseg(2, 2))
		if id := l.identity(vseg(1, 1)); id != nil {
			t.Fatalf("volume 1 learned %+v after its first two disagreed", *id)
		}
		if id := l.identity(vseg(2, 1)); id == nil || id.name != "v2.rar" {
			t.Fatalf("volume 2 identity %+v, want v2.rar", id)
		}
	})
	t.Run("a list with some segments lacking a posted file falls back to one run", func(t *testing.T) {
		l := learnerFor(vseg(1, 1), vseg(1, 2), vseg(0, 1), vseg(0, 2))
		if l.keyed || len(l.files) != 0 {
			t.Fatalf("learner keyed %v with %d posted files, want none", l.keyed, len(l.files))
		}
		plain := learnerFor(vseg(1, 1), vseg(0, 2), vseg(1, 3))
		if plain.keyed || len(plain.files) != 1 {
			t.Fatalf("one-run list: keyed %v with %d entries, want one unkeyed", plain.keyed, len(plain.files))
		}
	})
	t.Run("nothing learned accepts everything", func(t *testing.T) {
		if r := identityMismatch(part(3, "Another.Upload.mkv", 30000, 30), nil); r != "" {
			t.Fatalf("refused with no learned identity: %s", r)
		}
	})
}
