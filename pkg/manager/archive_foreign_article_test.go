package manager

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A RAR member spans three posted volumes, each with its own yEnc name and
// its part numbers starting again at 1. The first provider answers an
// interior article of the middle volume with another posted file's article
// of the same part number, part size and offsets: the first volume's (its
// name differs, its size and part total happen to match). Once two of the
// middle volume's articles are stored, the reader refuses it, the second
// provider's right copy is served, and the whole member reads back as
// posted. The record comes from the real parser, as an import stores it.
func TestRARMemberForeignArticleRefusedPerVolume(t *testing.T) {
	p2eStartClock(t)
	vols := []string{"rar5set.part1.rar", "rar5set.part2.rar", "rar5set.part3.rar"}
	fx := &p2eFixture{dir: t.TempDir(), all: map[string]*p2eArticle{}}
	for _, v := range vols {
		d, err := os.ReadFile(filepath.Join("..", "usenet", "parser", "testdata", "rarvol", v))
		if err != nil {
			t.Fatalf("read %s: %v", v, err)
		}
		f := &p2eFile{name: v, data: d}
		f.cutSized(fx.all, p2eArchiveArticle)
		fx.posted = append(fx.posted, f)
	}
	servers := p2eServeFixture(t, 2, fx)
	nzb := parseThroughServer(t, fx, "rar-foreign-article")
	member, rec := adoptMember(t, fx, nzb, func(name string) bool { return strings.HasSuffix(name, ".mkv") })
	if len(member.data) != p2eArchiveSize {
		t.Fatalf("member holds %d bytes, want %d", len(member.data), p2eArchiveSize)
	}

	// The middle volume's member segments, in order.
	vol1, vol2 := fx.file(vols[0]), fx.file(vols[1])
	inVol2 := map[string]bool{}
	for _, id := range vol2.ids {
		inVol2[id] = true
	}
	var idx []int
	for i, seg := range rec.Segments {
		if inVol2[seg.MessageID] {
			idx = append(idx, i)
		}
	}
	if len(idx) < 4 {
		t.Fatalf("%d member segments in %s, want at least 4", len(idx), vols[1])
	}
	target := idx[2] // two of the volume's articles come before it
	tseg := rec.Segments[target]
	right := fx.all[tseg.MessageID]
	if tseg.SegmentDataStart != 0 || len(right.data) != p2eArchiveArticle || tseg.Number >= len(vol2.ids) {
		t.Fatalf("segment %d (part %d, slot +%d) is not an interior full article of %s", target, tseg.Number, tseg.SegmentDataStart, vols[1])
	}

	h := newP2eHarnessNZB(t, servers[0], fx, nzb)
	other := bytes.Repeat([]byte{0x5a}, len(right.data))
	foreign := &p2eArticle{
		id:   "foreign-" + tseg.MessageID,
		data: other,
		body: p2eYenc(vol1.name, int64(len(vol1.data)), tseg.Number, len(vol1.ids), int64(tseg.Number-1)*p2eArchiveArticle, other),
	}
	servers[0].addArticle(foreign)
	servers[0].setWrong(tseg.MessageID, foreign.id)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	read := func(what string, off, n int64) {
		t.Helper()
		got := make([]byte, n)
		m, err := h.u.ReadCachedAt(ctx, h.nzbID, member.name, got, off)
		if err != nil || int64(m) != n {
			t.Fatalf("%s: read %d of %d bytes at %d, err %v", what, m, n, off, err)
		}
		if !bytes.Equal(got, member.data[off:off+n]) {
			at := off + int64(firstDiff(got, member.data[off:off+n]))
			if bytes.Contains(got, other[:64]) {
				t.Fatalf("%s: the foreign article's bytes were served at member offset %d", what, at)
			}
			t.Fatalf("%s: served bytes differ from the member at offset %d", what, at)
		}
	}
	// Everything up to and including the middle volume's second article,
	// then the slot P1 answers with the first volume's article.
	read("up to the second article of the middle volume", 0, rec.Segments[idx[1]].EndOffset+1)
	read("the slot answered with another volume's article", tseg.StartOffset, tseg.Bytes)

	if n := servers[0].counts().BodyWrong; n != 1 {
		t.Fatalf("P1 served the other volume's article %d times, want 1", n)
	}
	if n := servers[1].bodyCount(tseg.MessageID); n != 1 {
		t.Fatalf("P2 was asked for the article %d times, want 1", n)
	}
	read("the whole member", 0, int64(len(member.data)))
}
