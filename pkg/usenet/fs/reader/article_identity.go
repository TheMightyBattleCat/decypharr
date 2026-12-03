package reader

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/sirrobot01/decypharr/internal/nntp"
)

// partNumberTrust is how many committed articles must carry the yEnc part
// number their NZB segment number promised before a mismatch is taken to mean
// a different upload. A file whose NZB numbers segments some other way never
// gets there, so the part-number check can't reject every article of it.
const partNumberTrust = 2

// articleMismatch explains why a decoded article is not the one seg asked for,
// or returns "" when it fits.
//
// Providers can serve a different upload's article under a reused Message-ID.
// Seen live 2026-09-10 on The Gardeners S01E01 (a 3911-part FLUX post): four
// providers returned parts 143, 413 and 537 of a 630-part upload posted in
// September 2026. Such an article is complete and CRC-valid against its own
// yEnc header, so neither decoder objects, and its bytes used to be committed
// into the slot as a "short" segment and served to players.
//
// Two signals, both conservative:
//   - part number: once this file's articles have been seen to match their
//     segment numbers (numbersTrusted), a different part number is decisive;
//   - size: a part that is not its posted file's last is well under what the
//     slot reads from it. The last part is exempt because a final slot's size
//     can be an estimate.
func articleMismatch(meta *nntp.YencMetadata, seg *SegmentMeta, numbersTrusted bool) string {
	if meta == nil || seg == nil || meta.PartSize <= 0 {
		return "" // no part header to judge by
	}
	if numbersTrusted && meta.Part > 0 && seg.Number > 0 && meta.Part != int64(seg.Number) {
		return fmt.Sprintf("yEnc part %d of %d, want part %d", meta.Part, meta.Total, seg.Number)
	}

	lastPart := (meta.Total > 0 && meta.Part >= meta.Total) || (meta.Size > 0 && meta.End >= meta.Size)
	need := seg.SegmentDataStart + seg.Bytes
	// 90%: a slot's size is at most a few percent off the real part, while the
	// reused-ID parts seen live were 36% and 56% of it.
	if !lastPart && need > 0 && meta.PartSize*10 < need*9 {
		return fmt.Sprintf("yEnc part %d holds %d bytes, slot needs %d", meta.Part, meta.PartSize, need)
	}
	return ""
}

// uploadIdentity is what every article of one posted file carries in its
// yEnc header: the file's name=, its size= and its total= part count. A
// field the header leaves out is "" or 0.
type uploadIdentity struct {
	name  string
	size  int64
	total int64
}

func identityOf(meta *nntp.YencMetadata) uploadIdentity {
	return uploadIdentity{name: meta.Name, size: meta.Size, total: meta.Total}
}

// identityMismatch explains how a decoded article's yEnc name, size or total
// differs from the identity learned for its file, or returns "" when it fits
// or there is nothing to compare. A field is compared only when both sides
// carry it.
//
// The part-number and size checks in articleMismatch miss another upload's
// article whose part number, part size and offsets happen to match the
// slot's; its own name= and size= give it away.
func identityMismatch(meta *nntp.YencMetadata, learned *uploadIdentity) string {
	if meta == nil || learned == nil {
		return ""
	}
	switch {
	case learned.name != "" && meta.Name != "" && meta.Name != learned.name:
		return fmt.Sprintf("yEnc name %q, this file's articles carry %q", meta.Name, learned.name)
	case learned.size > 0 && meta.Size > 0 && meta.Size != learned.size:
		return fmt.Sprintf("yEnc file size %d, this file's articles carry %d", meta.Size, learned.size)
	case learned.total > 0 && meta.Total > 0 && meta.Total != learned.total:
		return fmt.Sprintf("yEnc total %d parts, this file's articles carry %d", meta.Total, learned.total)
	}
	return ""
}

// identityLearner learns each posted file's upload identity from the
// committed articles of that posted file, the way partNumbersMatched learns
// to trust part numbers.
//
// An extracted RAR or 7z member is built from several posted volumes, each
// with its own name=, size= and total= and its numbers starting again at 1;
// one identity for the whole list would refuse every real article of the
// second volume. So the identity is learned per posted file: when every
// segment says which posted file it came from (SegmentMeta.PostedFile), each
// posted file learns its own. A list stored before segments carried that
// (PostedFile 0) learns only when it is one run of consecutive numbers
// (onePostedFile), as one posted file; any other such list never learns.
//
// Per posted file, only an article whose part number matches its segment
// number counts, and the first two such articles must agree. A disagreement
// before then turns learning off for that posted file rather than starting
// over: a same-geometry article from another upload can be committed before
// trust exists, and learning its identity would refuse every real article.
type identityLearner struct {
	// Built once by init and only read after: by posted file when keyed,
	// else at most one entry under key 0. Empty: nothing learns.
	files map[int]*postedIdentity
	keyed bool
}

// postedIdentity is the learning state of one posted file.
type postedIdentity struct {
	mu        sync.Mutex
	candidate uploadIdentity
	seen      int
	off       bool

	learned atomic.Pointer[uploadIdentity]
}

// init decides, from the segment list, which posted files learn.
func (l *identityLearner) init(segs func(i int) *SegmentMeta, n int) {
	l.files, l.keyed = nil, false
	if keys := postedFiles(segs, n); keys != nil {
		l.files = make(map[int]*postedIdentity, len(keys))
		for _, k := range keys {
			l.files[k] = &postedIdentity{}
		}
		l.keyed = true
		return
	}
	if onePostedFile(segs, n) {
		l.files = map[int]*postedIdentity{0: {}}
	}
}

// postedFiles returns the distinct posted files of segs, or nil unless every
// segment carries one.
func postedFiles(segs func(i int) *SegmentMeta, n int) []int {
	var keys []int
	seen := map[int]bool{}
	for i := range n {
		s := segs(i)
		if s == nil || s.PostedFile <= 0 {
			return nil
		}
		if !seen[s.PostedFile] {
			seen[s.PostedFile] = true
			keys = append(keys, s.PostedFile)
		}
	}
	return keys
}

// onePostedFile reports whether segs is one run of consecutive segment
// numbers starting at the first one's: a plain file's articles, all from
// one posted file. A gap, a repeat, a reset or a missing number fails.
func onePostedFile(segs func(i int) *SegmentMeta, n int) bool {
	if n < 1 {
		return false
	}
	first := segs(0)
	if first == nil || first.Number <= 0 {
		return false
	}
	for i := 1; i < n; i++ {
		s := segs(i)
		if s == nil || s.Number != first.Number+i {
			return false
		}
	}
	return true
}

// of returns the learning state of seg's posted file, or nil when it does
// not learn.
func (l *identityLearner) of(seg *SegmentMeta) *postedIdentity {
	if seg == nil || len(l.files) == 0 {
		return nil
	}
	if !l.keyed {
		return l.files[0]
	}
	return l.files[seg.PostedFile]
}

// observe records a committed article's identity for seg's posted file.
func (l *identityLearner) observe(meta *nntp.YencMetadata, seg *SegmentMeta) {
	p := l.of(seg)
	if p == nil || meta == nil || p.learned.Load() != nil {
		return
	}
	if meta.Part <= 0 || meta.Part != int64(seg.Number) {
		return
	}
	id := identityOf(meta)
	if id.name == "" && id.size <= 0 {
		return // nothing to learn from
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.off || p.learned.Load() != nil {
		return
	}
	if p.seen > 0 && id != p.candidate {
		p.off = true
		return
	}
	p.candidate = id
	p.seen++
	if p.seen >= partNumberTrust {
		learned := p.candidate
		p.learned.Store(&learned)
	}
}

// identity returns the identity learned for seg's posted file, or nil while
// there is none.
func (l *identityLearner) identity(seg *SegmentMeta) *uploadIdentity {
	if p := l.of(seg); p != nil {
		return p.learned.Load()
	}
	return nil
}
