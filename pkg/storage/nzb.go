package storage

import (
	"fmt"
	"time"
)

type NZBFileType string

const (
	NZBFileTypeMedia    NZBFileType = "media"   // Media files (.mkv, .mp4, .avi, .mp3, etc.)
	NZBFileTypeRar      NZBFileType = "rar"     // RAR archives (.rar, .r00, .r01, etc.)
	NZBFileTypeSevenZip NZBFileType = "7z"      // 7z archives (.7z, .001, .002, etc.)
	NZBFileTypeZip      NZBFileType = "zip"     // ZIP archives (.zip, .z01, .z02, etc.)
	NZBFileTypePar2     NZBFileType = "par2"    // PAR2 files (.par2)
	NZBFileTypeIgnore   NZBFileType = "ignore"  // Files to ignore (.nfo, .txt,par2 etc.)
	NZBFileTypeUnknown  NZBFileType = "unknown" // Unknown file type
)

// NZB represents a torrent-like structure for NZB files
type NZB struct {
	ID             string    `json:"id" msgpack:"id"`
	Name           string    `json:"name" msgpack:"name"`
	Title          string    `json:"title,omitempty" msgpack:"title,omitempty"`
	Path           string    `json:"path,omitempty" msgpack:"path,omitempty"`
	TotalSize      int64     `json:"total_size" msgpack:"total_size"`
	DatePosted     time.Time `json:"date_posted" msgpack:"date_posted"`
	Category       string    `json:"category" msgpack:"category"`
	Groups         []string  `json:"groups" msgpack:"groups"`
	Files          []NZBFile `json:"logical_files" msgpack:"logical_files"`
	Downloaded     bool      `json:"downloaded" msgpack:"downloaded"`
	AddedOn        time.Time `json:"added_on" msgpack:"added_on"`
	LastActivity   time.Time `json:"last_activity" msgpack:"last_activity"`
	Status         string    `json:"status" msgpack:"status"`
	Progress       float64   `json:"progress" msgpack:"progress"`
	Percentage     float64   `json:"percentage" msgpack:"percentage"`
	SizeDownloaded int64     `json:"size_downloaded" msgpack:"size_downloaded"`
	ETA            int64     `json:"eta" msgpack:"eta"`
	Speed          int64     `json:"speed" msgpack:"speed"`
	CompletedOn    time.Time `json:"completed_on" msgpack:"completed_on"`
	IsBad          bool      `json:"is_bad" msgpack:"is_bad"`
	Storage        string    `json:"storage" msgpack:"storage"`
	FailMessage    string    `json:"fail_message,omitempty" msgpack:"fail_message,omitempty"`
	Password       string    `json:"password,omitempty" msgpack:"password,omitempty"`
	// Passwords lists every password the NZB carries, for the archive
	// processors to try in turn. Parse fills it and Process reads it in the
	// same run; it is never stored (Password keeps the one that worked).
	Passwords []string `json:"-" msgpack:"-"`

	// ContentHash is a hash of the raw NZB content this record was parsed
	// from - the release's identity independent of ID (a fresh UUID every
	// grab) or Name/Category. Used to key a short-lived negative cache of
	// confirmed-unavailable postings, so an Arr re-grabbing the identical
	// dead release doesn't pay for re-parsing/re-probing it again within the
	// cache's TTL - see pkg/usenet's deadPostingCache.
	ContentHash string `json:"content_hash,omitempty" msgpack:"content_hash,omitempty"`

	// Par2Files retains the release's PAR2 index/recovery-volume files
	// (parsed but otherwise discarded before this field existed) purely for
	// PAR2 repair - see pkg/usenet/par2. Never exposed as mount entries.
	Par2Files []Par2FileRef `json:"par2_files,omitempty" msgpack:"par2_files,omitempty"`

	// Par2Source records, for every posted file in the release (the RAR
	// volumes etc.), its exact as-posted segment layout. This is essential:
	// Files above are EXTRACTED entries whose segment StartOffset/EndOffset
	// live in extracted-output space, but PAR2 recovery data protects the
	// POSTED files - repair needs this un-extracted layout so a dead
	// article's cumulative segment bytes give its byte range within the
	// posted file PAR2 actually covers.
	Par2Source []PostedFileRef `json:"par2_source,omitempty" msgpack:"par2_source,omitempty"`

	// Par2Match caches the posted-file -> PAR2 FileDesc pairing a past
	// par2.MatchFiles run resolved for this release (see Par2MatchRef).
	// MatchFiles breaks a posted-file length tie by fetching that file's
	// first article over NNTP and hashing its leading 16KB - on a release of
	// near-uniform-size volumes that is one fetch per volume, run
	// sequentially, and it dominates a repair pass's startup. The pairing
	// never changes (Par2Source and every FileDesc.Length are write-once), so
	// it is persisted here once and reused by every later attempt. Only
	// written when MatchFiles fully resolved every posted file; left empty
	// otherwise so a cache hit can never hide an unmatched file.
	Par2Match []Par2MatchRef `json:"par2_match,omitempty" msgpack:"par2_match,omitempty"`

	// UnknownTrailer holds the bytes a later build appended to this record's
	// header after the last trailer this build knows. The codec writes them
	// back unchanged on every re-save, so running this build after a newer
	// one keeps the newer build's fields instead of dropping them.
	UnknownTrailer []byte `json:"-" msgpack:"-"`
}

// Par2MatchRef is one cached posted-file -> PAR2 FileDesc pairing - see
// NZB.Par2Match. Keyed by the posted file's Name rather than its index in
// Par2Source so the cache survives Par2Source being re-derived (backfill).
type Par2MatchRef struct {
	PostedName   string   `json:"posted_name" msgpack:"posted_name"`
	FileID       [16]byte `json:"file_id" msgpack:"file_id"`
	NameMismatch bool     `json:"name_mismatch,omitempty" msgpack:"name_mismatch,omitempty"`
}

// Par2SegmentRef is one posted article's message ID and raw decoded byte
// length. Deliberately not a full NZBSegment: StartOffset/EndOffset and
// SegmentDataStart only make sense in extracted-output space, which neither
// a PAR2 file nor a posted-file byte range is - a Par2SegmentRef's position
// within its owning file is implicit (its index / the cumulative Bytes of
// the ones before it), not stored per-segment.
type Par2SegmentRef struct {
	MessageID string `json:"message_id" msgpack:"message_id"`
	Bytes     int64  `json:"bytes" msgpack:"bytes"`
	Real      bool   `json:"real,omitempty" msgpack:"real,omitempty"`
}

// Par2FileRef is one retained PAR2 file (the index file or a recovery
// volume) from the release.
type Par2FileRef struct {
	Name     string           `json:"name" msgpack:"name"`
	Size     int64            `json:"size" msgpack:"size"`
	Segments []Par2SegmentRef `json:"segments" msgpack:"segments"`
}

// PostedFileRef is one posted (pre-extraction) file from the release exactly
// as it exists on the news server - e.g. one RAR volume - in upload order.
type PostedFileRef struct {
	Name     string           `json:"name" msgpack:"name"`
	Size     int64            `json:"size" msgpack:"size"`
	Segments []Par2SegmentRef `json:"segments" msgpack:"segments"`
}

// Par2Fields lets the on-disk codec (pkg/usenet/nzbcodec.go) encode
// Par2FileRef and PostedFileRef through one generic function despite being
// distinct types with an identical shape.
func (f Par2FileRef) Par2Fields() (string, int64, []Par2SegmentRef) {
	return f.Name, f.Size, f.Segments
}
func (f PostedFileRef) Par2Fields() (string, int64, []Par2SegmentRef) {
	return f.Name, f.Size, f.Segments
}

// NZBFile represents a grouped file with its Segments
type NZBFile struct {
	NzbID         string       `json:"nzo_id" msgpack:"nzo_id"`
	Name          string       `json:"name" msgpack:"name"`
	InternalPath  string       `json:"internal_path,omitempty" msgpack:"internal_path,omitempty"` // Path within archive (for archived files)
	Size          int64        `json:"size" msgpack:"size"`
	StartOffset   int64        `json:"start_offset" msgpack:"start_offset"`
	Segments      []NZBSegment `json:"segments" msgpack:"segments"`
	Groups        []string     `json:"groups" msgpack:"groups"`
	FileType      NZBFileType  `json:"archive_type,omitempty" msgpack:"archive_type,omitempty"` // Type of the file (media, rar, 7z, zip, par2, ignore, unknown)
	Password      string       `json:"password,omitempty" msgpack:"password,omitempty"`
	IsDeleted     bool         `json:"is_deleted" msgpack:"is_deleted"`
	IsStored      bool         `json:"is_stored,omitempty" msgpack:"is_stored,omitempty"`           // True if stored without compression (seekable)
	SegmentSize   int64        `json:"segment_size,omitempty" msgpack:"segment_size,omitempty"`     // Size of each segment in bytes, if applicable
	EncryptionKey []byte       `json:"encryption_key,omitempty" msgpack:"encryption_key,omitempty"` // AES-256 key for encrypted files (32 bytes)
	EncryptionIV  []byte       `json:"encryption_iv,omitempty" msgpack:"encryption_iv,omitempty"`   // AES IV for encrypted files (16 bytes, from file extra area)
	IsEncrypted   bool         `json:"is_encrypted,omitempty" msgpack:"is_encrypted,omitempty"`     // True if file data is encrypted
	// VolumeOrderVerified: the import read a volume number for every archive
	// volume and laid the file out by them, so the repair sweep has no need to
	// read the volumes' headers again (see manager.volumeOrderOnce).
	VolumeOrderVerified bool `json:"volume_order_verified,omitempty" msgpack:"volume_order_verified,omitempty"`
}

// GetFileByName returns the live file record named name.
//
// A meta can hold more than one live record under one name: on a production install
// (2026-09-16) every Tide on Sark S02 episode was stored whole (4.21 GB) and
// again as its first RAR volume (49,999,892 B), and Fear Light & Clocks
// S04E02 as a media file and as a "rar" record laid out to twice its size.
// Streaming took the last such record and every check the first, so a check
// read one copy and playback served another. Both now take the same one: the
// last record, as streaming always did, unless its articles do not run
// contiguously from byte 0 to exactly its size and another record's do (the
// largest such). Size alone does not decide: Tide on Sark's larger record is
// the set's .r00-.r83 volumes without the .rar volume the smaller one holds,
// so neither is the episode (4,264,933,501 B) and the larger one serves no
// Matroska header at all.
func (nzb *NZB) GetFileByName(name string) *NZBFile {
	var last, best *NZBFile
	for i := range nzb.Files {
		f := &nzb.Files[i]
		if f.IsDeleted || f.Name != name {
			continue
		}
		last = f
		if f.LayoutCoversSize() && (best == nil || f.Size >= best.Size) {
			best = f
		}
	}
	if best != nil && last != nil && !last.LayoutCoversSize() {
		return best
	}
	return last
}

// FileNameCount returns how many live file records are named name.
func (nzb *NZB) FileNameCount(name string) int {
	n := 0
	for i := range nzb.Files {
		if !nzb.Files[i].IsDeleted && nzb.Files[i].Name == name {
			n++
		}
	}
	return n
}

// LayoutCoversSize reports whether f's articles run without gap or overlap
// from byte 0 to exactly f.Size.
func (f *NZBFile) LayoutCoversSize() bool {
	segs := f.Segments
	if f.Size <= 0 || len(segs) == 0 || segs[0].StartOffset != 0 {
		return false
	}
	for i := 1; i < len(segs); i++ {
		if segs[i].StartOffset != segs[i-1].EndOffset+1 {
			return false
		}
	}
	return segs[len(segs)-1].EndOffset+1 == f.Size
}

func (nzb *NZB) MarkFileAsRemoved(fileName string) error {
	for i, file := range nzb.Files {
		if file.Name == fileName {
			// Mark the file as deleted
			nzb.Files[i].IsDeleted = true
			return nil
		}
	}
	return fmt.Errorf("file %s not found in NZB %s", fileName, nzb.ID)
}

func (nf *NZBFile) GetCacheKey() string {
	return fmt.Sprintf("rar_%s_%d", nf.Name, nf.Size)
}

func (nzb *NZB) GetFiles() []NZBFile {
	files := make([]NZBFile, 0, len(nzb.Files))
	for _, file := range nzb.Files {
		if !file.IsDeleted {
			files = append(files, file)
		}
	}
	return files[:len(files):len(files)] // Return a slice to avoid aliasing
}

// NZBSegment represents a segment with all necessary download info
type NZBSegment struct {
	Number           int    `json:"number" msgpack:"number"`
	MessageID        string `json:"message_id" msgpack:"message_id"`
	Bytes            int64  `json:"bytes" msgpack:"bytes"`                           // Size of data to read from this segment
	StartOffset      int64  `json:"start_offset" msgpack:"start_offset"`             // Position in the OUTPUT file where this segment's data goes
	EndOffset        int64  `json:"end_offset" msgpack:"end_offset"`                 // End position in the OUTPUT file
	Group            string `json:"group"`                                           // Newsgroup
	SegmentDataStart int64  `json:"segment_data_start" msgpack:"segment_data_start"` // Offset within the decoded NNTP segment where reading should begin (for sliced reads)
	// PostedFile tells apart the posted files (the NZB's <file> entries)
	// this file's segments come from: one more than the posted file's
	// position in its group, the same for every segment of one posted file.
	// An extracted RAR or 7z file spans several. 0 = unknown (a record
	// stored before this field).
	PostedFile int `json:"posted_file,omitempty" msgpack:"posted_file,omitempty"`
}

// ArchiveVolumeInfo holds metadata about archive volumes (internal parser use only)
type ArchiveVolumeInfo struct {
	Name         string
	Size         int64
	SegmentStart int
	SegmentEnd   int
}

// ExtractedFileInfo contains metadata for an extracted file from an archive
type ExtractedFileInfo struct {
	FileName     string
	InternalPath string
	FileSize     int64
	DataOffset   int64 // Offset within the archive where file data starts
	IsStored     bool
	Segments     []NZBSegment
}
