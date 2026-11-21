package usenet

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

// trailerSampleNZB fills every trailer the codec knows (PAR2 refs, Real
// bits, match cache, ContentHash, volume-order flags) so the last known
// trailer is not empty.
func trailerSampleNZB() *storage.NZB {
	nzb := sampleNZBWithPar2()
	nzb.CompletedOn = time.Unix(2000, 0)
	nzb.LastActivity = time.Unix(2000, 0)
	nzb.Status = "completed"
	nzb.Par2Files[0].Segments[0].Real = true
	nzb.Par2Source[0].Segments[1].Real = true
	nzb.Par2Match = []storage.Par2MatchRef{
		{PostedName: "Some.Release.2024.rar", FileID: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
	}
	nzb.ContentHash = "abc123"
	nzb.Files[0].VolumeOrderVerified = true
	return nzb
}

// goldenTrailerHeader is encodeHeader(trailerSampleNZB()) as written before
// unknown trailers were kept. A record with nothing after the known
// trailers must still encode to exactly these bytes, so records already on
// disk are not rewritten by this change.
const goldenTrailerHeader = "056e7a622d3111536f6d652e52656c656173652e323032340000c801d00f000000d00fa01f09636f6d706c6574656400000000000000000000000000000000000000a01f000000000115536f6d652e52656c656173652e323032342e6d6b7600c80100000000000000000000010216536f6d652e52656c656173652e323032342e70617232904e01113c70617232696478406578616d706c653e904e20536f6d652e52656c656173652e323032342e766f6c3030302b30312e70617232807d01113c70617232766f6c406578616d706c653e807d0115536f6d652e52656c656173652e323032342e7261728087a70e020e3c72617231406578616d706c653ee0c65b0e3c72617232406578616d706c653ee0c65b04900115536f6d652e52656c656173652e323032342e7261720102030405060708090a0b0c0d0e0f1000066162633132330101"

// blobWithHeader builds a v2 record the way encodeNZBV2 does, but with the
// given header bytes, so a test can stand in for a record written by a later
// build that appended a trailer this build does not know.
func blobWithHeader(t *testing.T, nzb *storage.NZB, header []byte) []byte {
	t.Helper()
	segMeta, msgIDs := encodeSegments(nzb)
	hc := zstdEnc.EncodeAll(header, nil)
	sc := zstdEnc.EncodeAll(segMeta, nil)
	mc := zstdEnc.EncodeAll(msgIDs, nil)
	out := []byte{codecMagicV2}
	out = binary.AppendUvarint(out, uint64(len(hc)))
	out = append(out, hc...)
	out = binary.AppendUvarint(out, uint64(len(sc)))
	out = append(out, sc...)
	return append(out, mc...)
}

func TestNZBCodecV2KnownTrailersOnlyEncodeUnchanged(t *testing.T) {
	nzb := trailerSampleNZB()
	header := encodeHeader(nzb)
	if got := hex.EncodeToString(header); got != goldenTrailerHeader {
		t.Fatalf("header encoding changed:\n got %s\nwant %s", got, goldenTrailerHeader)
	}

	data, err := encodeNZBV2(nzb)
	if err != nil {
		t.Fatalf("encodeNZBV2: %v", err)
	}
	got, err := decodeNZBV2(data)
	if err != nil {
		t.Fatalf("decodeNZBV2: %v", err)
	}
	if len(got.UnknownTrailer) != 0 {
		t.Fatalf("UnknownTrailer = %x, want empty for a record with only known trailers", got.UnknownTrailer)
	}
	again, err := encodeNZBV2(got)
	if err != nil {
		t.Fatalf("re-encode: %v", err)
	}
	if !bytes.Equal(again, data) {
		t.Fatalf("decode then encode changed a record with only known trailers")
	}
}

// TestNZBCodecV2KeepsUnknownTrailerOnResave stands in for a record written by
// a later build with one more trailer: this build must keep those bytes and
// write them back unchanged when it re-saves the record, rather than drop
// them as older builds do with this build's trailers.
func TestNZBCodecV2KeepsUnknownTrailerOnResave(t *testing.T) {
	nzb := trailerSampleNZB()
	extra := []byte{0x03, 0xde, 0xad, 0xbe, 0xef, 0x00, 0x7f}
	header := append(encodeHeader(nzb), extra...)
	blob := blobWithHeader(t, nzb, header)

	got, err := decodeNZBV2(blob)
	if err != nil {
		t.Fatalf("decodeNZBV2: %v", err)
	}
	if !bytes.Equal(got.UnknownTrailer, extra) {
		t.Fatalf("UnknownTrailer = %x, want %x", got.UnknownTrailer, extra)
	}
	// The known fields still decode as written.
	if got.ContentHash != nzb.ContentHash || !got.Files[0].VolumeOrderVerified || len(got.Par2Match) != 1 {
		t.Fatalf("known trailers misread: hash %q, verified %v, match %d", got.ContentHash, got.Files[0].VolumeOrderVerified, len(got.Par2Match))
	}

	// A status change and re-save keeps the later build's bytes after ours.
	resaved, err := encodeNZBV2(got)
	if err != nil {
		t.Fatalf("re-encode: %v", err)
	}
	if !bytes.Equal(resaved, blob) {
		t.Fatalf("re-save is not byte-identical to the record as read")
	}
	got.Status = "failed"
	changed, err := encodeNZBV2(got)
	if err != nil {
		t.Fatalf("re-encode after a change: %v", err)
	}
	back, err := decodeNZBV2(changed)
	if err != nil {
		t.Fatalf("decode after a change: %v", err)
	}
	if back.Status != "failed" || !bytes.Equal(back.UnknownTrailer, extra) {
		t.Fatalf("after a change: status %q, UnknownTrailer %x, want failed and %x", back.Status, back.UnknownTrailer, extra)
	}

	// The header-only read keeps them too, and owns its copy.
	headerOnly, err := decodeNZBV2Header(blob)
	if err != nil {
		t.Fatalf("decodeNZBV2Header: %v", err)
	}
	if !bytes.Equal(headerOnly.UnknownTrailer, extra) {
		t.Fatalf("header-only UnknownTrailer = %x, want %x", headerOnly.UnknownTrailer, extra)
	}
	h, _, err := decodeHeader(header)
	if err != nil {
		t.Fatalf("decodeHeader: %v", err)
	}
	header[len(header)-1] ^= 0xff
	if !bytes.Equal(h.UnknownTrailer, extra) {
		t.Fatalf("UnknownTrailer aliases the decode buffer")
	}

	// Not part of the JSON the API and UI serve.
	js, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json: %v", err)
	}
	if strings.Contains(strings.ToLower(string(js)), "unknown") {
		t.Fatalf("UnknownTrailer is serialised to JSON: %s", js)
	}
}
