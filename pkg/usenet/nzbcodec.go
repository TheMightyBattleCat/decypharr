package usenet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
	"unsafe"

	"github.com/klauspost/compress/zstd"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// On-disk NZB metadata format v2.
//
// Goals: small on disk, fast to decode, and low allocation pressure when
// loading. The format is split into three independently zstd-framed regions so
// that header-only reads (status/path/file-list, by far the most common access
// pattern) never decompress or allocate the multi-megabyte segment map:
//
//	[1]        magic byte (codecMagicV2)
//	[uvarint]  len(zstd(header))   + zstd(header)     -- NZB scalars + per-file meta (no segments)
//	[uvarint]  len(zstd(segMeta))  + zstd(segMeta)    -- columnar numeric/group columns for all segments
//	[...]      zstd(msgIDs)                            -- concatenated message-id bytes, length-prefixed
//
// Full decode produces a *storage.NZB whose segments live in ONE contiguous
// []NZBSegment backing array (each file takes a sub-slice, no per-file copy),
// whose Group strings are interned (one allocation per unique group), and whose
// MessageID strings alias the single decompressed msgIDs buffer via
// unsafe.String (one allocation for all ids instead of one per segment).
const codecMagicV2 = 0xB1

var (
	zstdEnc *zstd.Encoder
	zstdDec *zstd.Decoder
)

func init() {
	// EncodeAll/DecodeAll on these shared instances are safe for concurrent use.
	zstdEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	zstdDec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
}

// ---------------------------------------------------------------------------
// byte writer
// ---------------------------------------------------------------------------

type byteWriter struct {
	buf []byte
}

func (w *byteWriter) uvarint(v uint64) { w.buf = binary.AppendUvarint(w.buf, v) }
func (w *byteWriter) varint(v int64)   { w.buf = binary.AppendVarint(w.buf, v) }
func (w *byteWriter) str(s string) {
	w.uvarint(uint64(len(s)))
	w.buf = append(w.buf, s...)
}
func (w *byteWriter) raw(b []byte) {
	w.uvarint(uint64(len(b)))
	w.buf = append(w.buf, b...)
}
func (w *byteWriter) boolean(b bool) {
	if b {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}
func (w *byteWriter) f64(f float64) {
	w.buf = binary.LittleEndian.AppendUint64(w.buf, math.Float64bits(f))
}

// ---------------------------------------------------------------------------
// byte reader
// ---------------------------------------------------------------------------

type byteReader struct {
	buf []byte
	pos int
}

func (r *byteReader) uvarint() (uint64, error) {
	v, n := binary.Uvarint(r.buf[r.pos:])
	if n <= 0 {
		return 0, fmt.Errorf("nzbcodec: bad uvarint at %d", r.pos)
	}
	r.pos += n
	return v, nil
}

func (r *byteReader) varint() (int64, error) {
	v, n := binary.Varint(r.buf[r.pos:])
	if n <= 0 {
		return 0, fmt.Errorf("nzbcodec: bad varint at %d", r.pos)
	}
	r.pos += n
	return v, nil
}

// remaining is how many bytes are left to read. Lengths and counts decoded
// from the blob are compared against it as uint64: int(n) of a corrupt
// length >= 2^63 is negative, passed the old pos+int(n) check and panicked
// the slice expression.
func (r *byteReader) remaining() uint64 {
	if r.pos >= len(r.buf) {
		return 0
	}
	return uint64(len(r.buf) - r.pos)
}

// countFits rejects a decoded element count the rest of the buffer cannot
// hold (every element takes at least one byte), before it sizes a make: a
// corrupt count panicked makeslice or asked for gigabytes.
func (r *byteReader) countFits(n uint64, what string) error {
	if n > r.remaining() {
		return fmt.Errorf("nzbcodec: %s count %d exceeds the %d bytes left", what, n, r.remaining())
	}
	return nil
}

func (r *byteReader) span() ([]byte, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n > r.remaining() {
		return nil, fmt.Errorf("nzbcodec: span out of range")
	}
	b := r.buf[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return b, nil
}

// strCopy returns an owned copy (use for small/long-lived header strings).
func (r *byteReader) strCopy() (string, error) {
	b, err := r.span()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// strAlias returns a string aliasing r.buf without copying. The caller must
// keep r.buf alive for as long as the returned string is used.
func (r *byteReader) strAlias() (string, error) {
	b, err := r.span()
	if err != nil {
		return "", err
	}
	if len(b) == 0 {
		return "", nil
	}
	return unsafe.String(&b[0], len(b)), nil
}

func (r *byteReader) bytesCopy() ([]byte, error) {
	b, err := r.span()
	if err != nil {
		return nil, err
	}
	if len(b) == 0 {
		return nil, nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out, nil
}

// skip advances past one length-prefixed span without materializing it.
func (r *byteReader) skip() error {
	n, err := r.uvarint()
	if err != nil {
		return err
	}
	if n > r.remaining() {
		return fmt.Errorf("nzbcodec: skip out of range")
	}
	r.pos += int(n)
	return nil
}

func (r *byteReader) boolean() (bool, error) {
	if r.pos >= len(r.buf) {
		return false, fmt.Errorf("nzbcodec: bool out of range")
	}
	b := r.buf[r.pos]
	r.pos++
	return b != 0, nil
}

func (r *byteReader) f64() (float64, error) {
	if r.pos+8 > len(r.buf) {
		return 0, fmt.Errorf("nzbcodec: float out of range")
	}
	v := binary.LittleEndian.Uint64(r.buf[r.pos:])
	r.pos += 8
	return math.Float64frombits(v), nil
}

// ---------------------------------------------------------------------------
// encode
// ---------------------------------------------------------------------------

func encodeNZBV2(nzb *storage.NZB) ([]byte, error) {
	header := encodeHeader(nzb)
	segMeta, msgIDs := encodeSegments(nzb)

	hc := zstdEnc.EncodeAll(header, nil)
	sc := zstdEnc.EncodeAll(segMeta, nil)
	mc := zstdEnc.EncodeAll(msgIDs, nil)

	out := make([]byte, 0, 1+binary.MaxVarintLen64*2+len(hc)+len(sc)+len(mc))
	out = append(out, codecMagicV2)
	out = binary.AppendUvarint(out, uint64(len(hc)))
	out = append(out, hc...)
	out = binary.AppendUvarint(out, uint64(len(sc)))
	out = append(out, sc...)
	out = append(out, mc...)
	return out, nil
}

func encodeHeader(nzb *storage.NZB) []byte {
	w := &byteWriter{}
	w.str(nzb.ID)
	w.str(nzb.Name)
	w.str(nzb.Title)
	w.str(nzb.Path)
	w.varint(nzb.TotalSize)
	w.varint(nzb.DatePosted.Unix())
	w.str(nzb.Category)
	w.uvarint(uint64(len(nzb.Groups)))
	for _, g := range nzb.Groups {
		w.str(g)
	}
	w.boolean(nzb.Downloaded)
	w.varint(nzb.AddedOn.Unix())
	w.varint(nzb.LastActivity.Unix())
	w.str(nzb.Status)
	w.f64(nzb.Progress)
	w.f64(nzb.Percentage)
	w.varint(nzb.SizeDownloaded)
	w.varint(nzb.ETA)
	w.varint(nzb.Speed)
	w.varint(nzb.CompletedOn.Unix())
	w.boolean(nzb.IsBad)
	w.str(nzb.Storage)
	w.str(nzb.FailMessage)
	w.str(nzb.Password)

	w.uvarint(uint64(len(nzb.Files)))
	for i := range nzb.Files {
		f := &nzb.Files[i]
		// NzbID is omitted (filled from nzb.ID on decode).
		w.str(f.Name)
		w.str(f.InternalPath)
		w.varint(f.Size)
		w.varint(f.StartOffset)
		w.uvarint(uint64(len(f.Groups)))
		for _, g := range f.Groups {
			w.str(g)
		}
		w.str(string(f.FileType))
		w.str(f.Password)
		w.boolean(f.IsDeleted)
		w.boolean(f.IsStored)
		w.varint(f.SegmentSize)
		w.raw(f.EncryptionKey)
		w.raw(f.EncryptionIV)
		w.boolean(f.IsEncrypted)
		w.uvarint(uint64(len(f.Segments)))
	}

	// PAR2 fields, appended after the original v2 layout: an old blob simply
	// ends here, so decodeHeader's r.pos < len(buf) check after the file loop
	// is what tells old (no PAR2 data) and new blobs apart on decode.
	writePar2FileRefs(w, nzb.Par2Files)
	writePar2FileRefs(w, nzb.Par2Source)

	// Real-provenance bits for every retained PAR2 segment, appended after the
	// PAR2 refs exactly as those were appended after the original v2 layout: a
	// blob written before this change ends above, and its segments decode with
	// Real=false. Flattened order is Par2Files segments then Par2Source
	// segments, each file's segments in slice order.
	writeRealBitset(w, par2RealTargets(nzb.Par2Files, nzb.Par2Source)...)

	// Posted-file match cache, appended after the Real bitset exactly as that
	// was appended after the PAR2 refs: a blob written before this change
	// ends above and decodes with Par2Match nil. Always written (uvarint 0
	// when empty) so the decode-side append-only guard stays a simple
	// "is there more?" check.
	writePar2MatchRefs(w, nzb.Par2Match)

	// ContentHash of the raw source .nzb, appended after the Par2Match cache
	// on the same append-only terms. It is set at parse time but was never
	// persisted before this field, and the raw .nzb is deleted the moment the
	// NZB completes - so without this the posted-articles identity a re-grab
	// of a genuinely-dead release would hash to is lost as soon as the
	// download finishes. Always written (empty string when unknown) so the
	// decode-side guard stays a plain "is there more?" check.
	w.str(nzb.ContentHash)

	// Per-file VolumeOrderVerified, appended after ContentHash on the same
	// append-only terms: a blob written before this field ends above and
	// decodes with the flag false on every file, so the repair sweep reads
	// those files' volume headers itself. One byte per file, in Files order.
	w.uvarint(uint64(len(nzb.Files)))
	for i := range nzb.Files {
		w.boolean(nzb.Files[i].VolumeOrderVerified)
	}

	// Trailers a later build appended after the ones above, kept by
	// decodeHeader and written back unchanged so a re-save by this build
	// does not drop them. A new trailer goes above this line, and its
	// decode step must run before decodeHeader keeps the rest.
	w.buf = append(w.buf, nzb.UnknownTrailer...)

	return w.buf
}

// writePar2MatchRefs writes uvarint(count) then, per entry: the posted-file
// name (length-prefixed), the 16-byte FileID, and the NameMismatch bool.
func writePar2MatchRefs(w *byteWriter, refs []storage.Par2MatchRef) {
	w.uvarint(uint64(len(refs)))
	for _, m := range refs {
		w.str(m.PostedName)
		w.buf = append(w.buf, m.FileID[:]...)
		w.boolean(m.NameMismatch)
	}
}

// readPar2MatchRefs reads the cache written by writePar2MatchRefs. A count of
// zero (the common case - most records have never had a repair pass) yields
// a nil slice, identical to a blob that predates this trailer.
func readPar2MatchRefs(r *byteReader) ([]storage.Par2MatchRef, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	if n > uint64(len(r.buf)) {
		return nil, fmt.Errorf("nzbcodec: par2 match count %d implausible", n)
	}
	out := make([]storage.Par2MatchRef, n)
	for i := range out {
		if out[i].PostedName, err = r.strCopy(); err != nil {
			return nil, err
		}
		if r.pos+16 > len(r.buf) {
			return nil, fmt.Errorf("nzbcodec: par2 match file id out of range")
		}
		copy(out[i].FileID[:], r.buf[r.pos:r.pos+16])
		r.pos += 16
		if out[i].NameMismatch, err = r.boolean(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// par2RealTargets returns each retained PAR2 file's segment slice in the
// canonical Real-bitset order (Par2Files first, then Par2Source). The returned
// slices alias the stored segments, so readRealBitset can set .Real in place.
func par2RealTargets(par2 []storage.Par2FileRef, source []storage.PostedFileRef) [][]storage.Par2SegmentRef {
	out := make([][]storage.Par2SegmentRef, 0, len(par2)+len(source))
	for i := range par2 {
		out = append(out, par2[i].Segments)
	}
	for i := range source {
		out = append(out, source[i].Segments)
	}
	return out
}

// writeRealBitset writes uvarint(total segment count) followed by
// ceil(total/8) packed bytes: bit i (MSB-first within each byte) is set when
// the i-th segment - counting across segLists in order, flattened
// left-to-right - has Real=true.
func writeRealBitset(w *byteWriter, segLists ...[]storage.Par2SegmentRef) {
	total := 0
	for _, l := range segLists {
		total += len(l)
	}
	w.uvarint(uint64(total))
	if total == 0 {
		return
	}
	bits := make([]byte, (total+7)/8)
	i := 0
	for _, l := range segLists {
		for j := range l {
			if l[j].Real {
				bits[i>>3] |= 1 << (7 - uint(i&7))
			}
			i++
		}
	}
	w.buf = append(w.buf, bits...)
}

// readRealBitset reads the packed bitset written by writeRealBitset and sets
// .Real on each retained PAR2 segment, walking segLists in the same flattened
// order the writer used (Par2Files segments then Par2Source segments). A
// stored count that disagrees with the actual segment total is treated as
// schema drift: it logs a warning and leaves Real=false rather than failing
// the whole decode.
func readRealBitset(r *byteReader, segLists ...[]storage.Par2SegmentRef) error {
	total, err := r.uvarint()
	if err != nil {
		return err
	}
	if total > uint64(8*len(r.buf)) {
		return fmt.Errorf("nzbcodec: real bitset count %d implausible", total)
	}
	nbytes := int((total + 7) / 8)
	if r.pos+nbytes > len(r.buf) {
		return fmt.Errorf("nzbcodec: real bitset out of range")
	}
	bits := r.buf[r.pos : r.pos+nbytes]
	r.pos += nbytes

	actual := 0
	for _, l := range segLists {
		actual += len(l)
	}
	if uint64(actual) != total {
		l := logger.Default()
		l.Warn().
			Uint64("bitset_count", total).
			Int("segment_count", actual).
			Msg("nzbcodec: PAR2 Real bitset count mismatch, leaving Real=false")
		return nil
	}

	i := 0
	for _, l := range segLists {
		for j := range l {
			l[j].Real = bits[i>>3]&(1<<(7-uint(i&7))) != 0
			i++
		}
	}
	return nil
}

// writePar2FileRefs encodes a []storage.Par2FileRef or []storage.PostedFileRef
// (both share the same {Name, Size, Segments} shape) via the Par2FileRefLike
// accessor, avoiding a duplicate encoder per concrete type.
func writePar2FileRefs[T par2FileRefLike](w *byteWriter, files []T) {
	w.uvarint(uint64(len(files)))
	for _, f := range files {
		name, size, segs := f.Par2Fields()
		w.str(name)
		w.varint(size)
		w.uvarint(uint64(len(segs)))
		for _, seg := range segs {
			w.str(seg.MessageID)
			w.varint(seg.Bytes)
		}
	}
}

// par2FileRefLike lets writePar2FileRefs encode storage.Par2FileRef and
// storage.PostedFileRef through one generic function despite being distinct
// types with an identical shape.
type par2FileRefLike interface {
	Par2Fields() (name string, size int64, segments []storage.Par2SegmentRef)
}

// encodeSegments produces two buffers: segMeta (columnar numeric + group data
// for every segment across all files, in file order) and msgIDs (the
// concatenated, length-prefixed message ids).
func encodeSegments(nzb *storage.NZB) (segMeta, msgIDs []byte) {
	total := 0
	for i := range nzb.Files {
		total += len(nzb.Files[i].Segments)
	}

	mw := &byteWriter{buf: make([]byte, 0, total*48)}
	sw := &byteWriter{}

	// Group interning table.
	groupIdx := make(map[string]uint64)
	var groups []string
	idxOf := func(g string) uint64 {
		if id, ok := groupIdx[g]; ok {
			return id
		}
		id := uint64(len(groups))
		groupIdx[g] = id
		groups = append(groups, g)
		return id
	}

	// Pre-walk to build the group table and per-segment index column data.
	idxCol := make([]uint64, 0, total)
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			idxCol = append(idxCol, idxOf(nzb.Files[i].Segments[j].Group))
		}
	}

	// Group table.
	sw.uvarint(uint64(len(groups)))
	for _, g := range groups {
		sw.str(g)
	}

	// Numeric columns (grouped by field for better compression).
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			sw.varint(int64(nzb.Files[i].Segments[j].Number))
		}
	}
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			sw.varint(nzb.Files[i].Segments[j].Bytes)
		}
	}
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			sw.varint(nzb.Files[i].Segments[j].StartOffset)
		}
	}
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			sw.varint(nzb.Files[i].Segments[j].EndOffset)
		}
	}
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			sw.varint(nzb.Files[i].Segments[j].SegmentDataStart)
		}
	}
	for _, idx := range idxCol {
		sw.uvarint(idx)
	}
	// Posted-file column, appended after the group column: a blob written
	// before it ends above and decodes with PostedFile 0 (unknown) on every
	// segment. A build that predates it stops reading before it.
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			sw.uvarint(uint64(nzb.Files[i].Segments[j].PostedFile))
		}
	}

	// Message id region (its own buffer so a full decode retains only these
	// bytes, not the numeric columns).
	for i := range nzb.Files {
		for j := range nzb.Files[i].Segments {
			mw.str(nzb.Files[i].Segments[j].MessageID)
		}
	}

	return sw.buf, mw.buf
}

// ---------------------------------------------------------------------------
// decode
// ---------------------------------------------------------------------------

// isCodecV2 reports whether data uses the v2 format (vs legacy protobuf).
func isCodecV2(data []byte) bool {
	return len(data) > 0 && data[0] == codecMagicV2
}

// splitRegions returns the three compressed regions of a v2 blob.
func splitRegions(data []byte) (hc, sc, mc []byte, err error) {
	if !isCodecV2(data) {
		return nil, nil, nil, fmt.Errorf("nzbcodec: not a v2 blob")
	}
	r := &byteReader{buf: data, pos: 1}
	hLen, err := r.uvarint()
	if err != nil {
		return nil, nil, nil, err
	}
	if hLen > r.remaining() {
		return nil, nil, nil, fmt.Errorf("nzbcodec: header region out of range")
	}
	hc = data[r.pos : r.pos+int(hLen)]
	r.pos += int(hLen)

	sLen, err := r.uvarint()
	if err != nil {
		return nil, nil, nil, err
	}
	if sLen > r.remaining() {
		return nil, nil, nil, fmt.Errorf("nzbcodec: seg region out of range")
	}
	sc = data[r.pos : r.pos+int(sLen)]
	r.pos += int(sLen)

	mc = data[r.pos:]
	return hc, sc, mc, nil
}

// decodeNZBV2Header decodes only the NZB scalars and per-file metadata. The
// returned files have nil Segments. It never decompresses the segment regions.
func decodeNZBV2Header(data []byte) (*storage.NZB, error) {
	hc, _, _, err := splitRegions(data)
	if err != nil {
		return nil, err
	}
	header, err := zstdDec.DecodeAll(hc, nil)
	if err != nil {
		return nil, fmt.Errorf("nzbcodec: decompress header: %w", err)
	}
	nzb, _, err := decodeHeader(header)
	return nzb, err
}

// decodeNZBV2 fully decodes an NZB including its segment map.
func decodeNZBV2(data []byte) (*storage.NZB, error) {
	hc, sc, mc, err := splitRegions(data)
	if err != nil {
		return nil, err
	}
	header, err := zstdDec.DecodeAll(hc, nil)
	if err != nil {
		return nil, fmt.Errorf("nzbcodec: decompress header: %w", err)
	}
	nzb, counts, err := decodeHeader(header)
	if err != nil {
		return nil, err
	}

	segMeta, err := zstdDec.DecodeAll(sc, nil)
	if err != nil {
		return nil, fmt.Errorf("nzbcodec: decompress seg meta: %w", err)
	}
	// msgIDs is retained (aliased by MessageID strings); keep this buffer alive.
	msgIDs, err := zstdDec.DecodeAll(mc, nil)
	if err != nil {
		return nil, fmt.Errorf("nzbcodec: decompress msg ids: %w", err)
	}

	if err := decodeSegments(nzb, counts, segMeta, msgIDs); err != nil {
		return nil, err
	}
	return nzb, nil
}

// decodeHeader returns the NZB (segments nil) and the per-file segment counts.
func decodeHeader(buf []byte) (*storage.NZB, []int, error) {
	r := &byteReader{buf: buf}
	nzb := &storage.NZB{}

	var err error
	get := func(dst *string, alias bool) bool {
		var s string
		if alias {
			s, err = r.strAlias()
		} else {
			s, err = r.strCopy()
		}
		if err != nil {
			return false
		}
		*dst = s
		return true
	}

	// Header strings are long-lived and few; copy them so the (small) header
	// buffer can be freed.
	if !get(&nzb.ID, false) || !get(&nzb.Name, false) || !get(&nzb.Title, false) || !get(&nzb.Path, false) {
		return nil, nil, err
	}
	if nzb.TotalSize, err = r.varint(); err != nil {
		return nil, nil, err
	}
	if nzb.DatePosted, err = readTime(r); err != nil {
		return nil, nil, err
	}
	if !get(&nzb.Category, false) {
		return nil, nil, err
	}
	if nzb.Groups, err = readStrings(r); err != nil {
		return nil, nil, err
	}
	if nzb.Downloaded, err = r.boolean(); err != nil {
		return nil, nil, err
	}
	if nzb.AddedOn, err = readTime(r); err != nil {
		return nil, nil, err
	}
	if nzb.LastActivity, err = readTime(r); err != nil {
		return nil, nil, err
	}
	if !get(&nzb.Status, false) {
		return nil, nil, err
	}
	if nzb.Progress, err = r.f64(); err != nil {
		return nil, nil, err
	}
	if nzb.Percentage, err = r.f64(); err != nil {
		return nil, nil, err
	}
	if nzb.SizeDownloaded, err = r.varint(); err != nil {
		return nil, nil, err
	}
	if nzb.ETA, err = r.varint(); err != nil {
		return nil, nil, err
	}
	if nzb.Speed, err = r.varint(); err != nil {
		return nil, nil, err
	}
	if nzb.CompletedOn, err = readTime(r); err != nil {
		return nil, nil, err
	}
	if nzb.IsBad, err = r.boolean(); err != nil {
		return nil, nil, err
	}
	if !get(&nzb.Storage, false) || !get(&nzb.FailMessage, false) || !get(&nzb.Password, false) {
		return nil, nil, err
	}

	nFiles, err := r.uvarint()
	if err != nil {
		return nil, nil, err
	}
	if err := r.countFits(nFiles, "file"); err != nil {
		return nil, nil, err
	}
	nzb.Files = make([]storage.NZBFile, nFiles)
	counts := make([]int, nFiles)
	for i := range nFiles {
		f := &nzb.Files[i]
		f.NzbID = nzb.ID
		var ft string
		if !get(&f.Name, false) || !get(&f.InternalPath, false) {
			return nil, nil, err
		}
		if f.Size, err = r.varint(); err != nil {
			return nil, nil, err
		}
		if f.StartOffset, err = r.varint(); err != nil {
			return nil, nil, err
		}
		if f.Groups, err = readStrings(r); err != nil {
			return nil, nil, err
		}
		if !get(&ft, false) {
			return nil, nil, err
		}
		f.FileType = storage.NZBFileType(ft)
		if !get(&f.Password, false) {
			return nil, nil, err
		}
		if f.IsDeleted, err = r.boolean(); err != nil {
			return nil, nil, err
		}
		if f.IsStored, err = r.boolean(); err != nil {
			return nil, nil, err
		}
		if f.SegmentSize, err = r.varint(); err != nil {
			return nil, nil, err
		}
		if f.EncryptionKey, err = r.bytesCopy(); err != nil {
			return nil, nil, err
		}
		if f.EncryptionIV, err = r.bytesCopy(); err != nil {
			return nil, nil, err
		}
		if f.IsEncrypted, err = r.boolean(); err != nil {
			return nil, nil, err
		}
		c, err := r.uvarint()
		if err != nil {
			return nil, nil, err
		}
		if c > maxSegmentsPerFile {
			return nil, nil, fmt.Errorf("nzbcodec: file %d segment count %d exceeds %d", i, c, maxSegmentsPerFile)
		}
		counts[i] = int(c)
	}

	// PAR2 fields were added after the original v2 layout: a header blob
	// written before this change ends exactly here, so their absence (rather
	// than a version byte) is what identifies a record that predates them -
	// Par2Files/Par2Source are simply left nil, and the repair job's lazy
	// backfill helper re-derives them from the stored original .nzb on disk.
	if r.pos < len(buf) {
		if nzb.Par2Files, err = readPar2FileRefs(r); err != nil {
			return nil, nil, err
		}
		if nzb.Par2Source, err = readPostedFileRefs(r); err != nil {
			return nil, nil, err
		}
		// Real-provenance bitset, appended after the PAR2 refs. A blob written
		// before this field ends above, leaving Real=false everywhere -
		// identical to the pre-field behaviour.
		if r.pos < len(buf) {
			if err = readRealBitset(r, par2RealTargets(nzb.Par2Files, nzb.Par2Source)...); err != nil {
				return nil, nil, err
			}
			// Posted-file match cache, appended after the Real bitset. A blob
			// written before this field ends above, leaving Par2Match nil.
			if r.pos < len(buf) {
				if nzb.Par2Match, err = readPar2MatchRefs(r); err != nil {
					return nil, nil, err
				}
				// ContentHash, appended after the Par2Match cache. A blob
				// written before this field ends above, leaving it empty.
				if r.pos < len(buf) {
					if nzb.ContentHash, err = r.strCopy(); err != nil {
						return nil, nil, err
					}
					// Per-file VolumeOrderVerified, appended after ContentHash.
					// A blob written before this field ends above.
					if r.pos < len(buf) {
						n, err := r.uvarint()
						if err != nil {
							return nil, nil, err
						}
						if n != uint64(len(nzb.Files)) {
							return nil, nil, fmt.Errorf("nzbcodec: volume order flags for %d files, record has %d", n, len(nzb.Files))
						}
						for i := range nzb.Files {
							if nzb.Files[i].VolumeOrderVerified, err = r.boolean(); err != nil {
								return nil, nil, err
							}
						}
						// Anything left was appended by a later build. Keep it
						// (copied: buf is freed) so encodeHeader writes it back.
						if r.pos < len(buf) {
							nzb.UnknownTrailer = bytes.Clone(buf[r.pos:])
						}
					}
				}
			}
		}
	}
	return nzb, counts, nil
}

func readPar2FileRefs(r *byteReader) ([]storage.Par2FileRef, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	if err := r.countFits(n, "par2 file"); err != nil {
		return nil, err
	}
	out := make([]storage.Par2FileRef, n)
	for i := range out {
		if out[i].Name, err = r.strCopy(); err != nil {
			return nil, err
		}
		if out[i].Size, err = r.varint(); err != nil {
			return nil, err
		}
		if out[i].Segments, err = readPar2Segments(r); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func readPostedFileRefs(r *byteReader) ([]storage.PostedFileRef, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	if err := r.countFits(n, "posted file"); err != nil {
		return nil, err
	}
	out := make([]storage.PostedFileRef, n)
	for i := range out {
		if out[i].Name, err = r.strCopy(); err != nil {
			return nil, err
		}
		if out[i].Size, err = r.varint(); err != nil {
			return nil, err
		}
		if out[i].Segments, err = readPar2Segments(r); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func readPar2Segments(r *byteReader) ([]storage.Par2SegmentRef, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	if err := r.countFits(n, "segment"); err != nil {
		return nil, err
	}
	out := make([]storage.Par2SegmentRef, n)
	for i := range out {
		if out[i].MessageID, err = r.strCopy(); err != nil {
			return nil, err
		}
		if out[i].Bytes, err = r.varint(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// decodeSegments fills nzb.Files[*].Segments from the columnar segMeta and the
// aliased msgIDs buffer. All segments share one backing array; each file takes
// a sub-slice. msgIDs must remain alive for the lifetime of the NZB.
// maxSegmentsPerFile bounds a file's decoded segment count. The count sizes
// the segment slice (and the sample of message IDs the sweep reads), so a
// corrupt one near 2^63 panicked makeslice. A real file never comes close:
// 4M articles of the usual ~700 KB is nearly 3 TB.
const maxSegmentsPerFile = 1 << 22

func decodeSegments(nzb *storage.NZB, counts []int, segMeta, msgIDs []byte) error {
	total := 0
	for _, c := range counts {
		total += c
	}
	// Every segment's number and size take at least a byte each in segMeta,
	// so a total beyond its length is corrupt: refuse it before the make.
	if total > len(segMeta) {
		return fmt.Errorf("nzbcodec: %d segments cannot fit in %d bytes of segment data", total, len(segMeta))
	}

	r := &byteReader{buf: segMeta}

	// Group table.
	groups, err := readStrings(r)
	if err != nil {
		return err
	}

	segs := make([]storage.NZBSegment, total)

	for i := 0; i < total; i++ {
		v, err := r.varint()
		if err != nil {
			return err
		}
		segs[i].Number = int(v)
	}
	for i := 0; i < total; i++ {
		if segs[i].Bytes, err = r.varint(); err != nil {
			return err
		}
	}
	for i := 0; i < total; i++ {
		if segs[i].StartOffset, err = r.varint(); err != nil {
			return err
		}
	}
	for i := 0; i < total; i++ {
		if segs[i].EndOffset, err = r.varint(); err != nil {
			return err
		}
	}
	for i := 0; i < total; i++ {
		if segs[i].SegmentDataStart, err = r.varint(); err != nil {
			return err
		}
	}
	for i := 0; i < total; i++ {
		idx, err := r.uvarint()
		if err != nil {
			return err
		}
		if int(idx) >= len(groups) {
			return fmt.Errorf("nzbcodec: group index %d out of range", idx)
		}
		segs[i].Group = groups[idx]
	}
	if r.pos < len(segMeta) {
		for i := 0; i < total; i++ {
			v, err := r.uvarint()
			if err != nil {
				return err
			}
			if v > math.MaxInt32 {
				return fmt.Errorf("nzbcodec: posted-file index %d out of range", v)
			}
			segs[i].PostedFile = int(v)
		}
	}

	// Message ids alias the msgIDs buffer (no per-id allocation).
	mr := &byteReader{buf: msgIDs}
	for i := 0; i < total; i++ {
		if segs[i].MessageID, err = mr.strAlias(); err != nil {
			return err
		}
	}

	// Hand out sub-slices to each file (no copy).
	off := 0
	for i := range nzb.Files {
		c := counts[i]
		nzb.Files[i].Segments = segs[off : off+c : off+c]
		off += c
	}
	return nil
}

// errSampleAmbiguousName is decodeFileMessageIDsSampled's answer when more
// than one live record has the file's name; the caller decodes in full and
// samples the record GetFileByName picks.
var errSampleAmbiguousName = errors.New("nzbcodec: several records share this file name")

// decodeFileMessageIDsSampled decodes only the sampled message ids of a single
// file. It decompresses just the header and the message-id region (never the
// numeric segMeta), builds no NZBSegment structs, and returns owned copies of
// only the sampled ids so the large decompressed buffer is freed immediately.
// This is the low-memory path used by repair availability probes.
//
// It returns (nil, -1, nil) when the file is not found or has no segments.
func decodeFileMessageIDsSampled(data []byte, filename string, percent int) (ids []string, segCount int, err error) {
	hc, _, mc, err := splitRegions(data)
	if err != nil {
		return nil, 0, err
	}
	header, err := zstdDec.DecodeAll(hc, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("nzbcodec: decompress header: %w", err)
	}
	nzb, counts, err := decodeHeader(header)
	if err != nil {
		return nil, 0, err
	}

	// Locate the requested (non-deleted) file and its segment range.
	target := -1
	before := 0
	live := 0
	for i := range nzb.Files {
		if nzb.Files[i].Name == filename && !nzb.Files[i].IsDeleted {
			live++
			if target == -1 {
				target = i
				before = 0
				for j := 0; j < i; j++ {
					before += counts[j]
				}
			}
		}
	}
	if target == -1 {
		return nil, -1, nil
	}
	if live > 1 {
		// Streaming serves the record NZB.GetFileByName picks among
		// same-name records, which needs segment data this path never
		// decodes. Sampling the first could STAT a record nobody reads.
		return nil, 0, errSampleAmbiguousName
	}
	c := counts[target]
	if c == 0 {
		return nil, 0, nil
	}

	want := sampleIndices(c, percent)
	wantSet := make(map[int]struct{}, len(want))
	for _, idx := range want {
		wantSet[idx] = struct{}{}
	}

	msgIDs, err := zstdDec.DecodeAll(mc, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("nzbcodec: decompress msg ids: %w", err)
	}
	mr := &byteReader{buf: msgIDs}

	// Skip earlier files' ids without allocating.
	for i := 0; i < before; i++ {
		if err := mr.skip(); err != nil {
			return nil, 0, err
		}
	}

	out := make([]string, 0, len(want))
	for j := range c {
		if _, ok := wantSet[j]; ok {
			// Owned copy: lets the decompressed buffer be collected.
			s, err := mr.strCopy()
			if err != nil {
				return nil, 0, err
			}
			out = append(out, s)
			continue
		}
		if err := mr.skip(); err != nil {
			return nil, 0, err
		}
	}
	return out, c, nil
}

// sampleIndices returns the segment indices to probe for availability: always
// the first and last, plus a uniform sample of the middle. Mirrors the
// distribution of sampleSegments but works on indices alone.
func sampleIndices(total, percent int) []int {
	if total == 0 {
		return nil
	}
	if percent >= 100 || total <= 3 {
		out := make([]int, total)
		for i := range out {
			out[i] = i
		}
		return out
	}

	targetCount := max((total*percent)/100, 2)
	if targetCount > total {
		targetCount = total
	}

	out := make([]int, 0, targetCount)
	out = append(out, 0)
	middleCount := targetCount - 2
	if middleCount > 0 {
		mlen := total - 2
		step := float64(mlen) / float64(middleCount+1)
		for i := range middleCount {
			idx := int(step * float64(i+1))
			if idx >= mlen {
				idx = mlen - 1
			}
			out = append(out, 1+idx)
		}
	}
	out = append(out, total-1)
	return out
}

func readStrings(r *byteReader) ([]string, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	if err := r.countFits(n, "string"); err != nil {
		return nil, err
	}
	out := make([]string, n)
	for i := range out {
		// Group/header strings copied: few unique, long-lived.
		if out[i], err = r.strCopy(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func readTime(r *byteReader) (time.Time, error) {
	sec, err := r.varint()
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(sec, 0), nil
}
