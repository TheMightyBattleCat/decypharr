package parser

import (
	"fmt"
	"hash/crc32"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/encoding/charmap"

	"github.com/Tensai75/nzbparser"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/types"
)

var numericExtPattern = regexp.MustCompile(`^\.(\d+)$`)

// getRARVolumeOrder returns a sort key for RAR volume ordering.
// .rar or .part01.rar = 0 (first volume)
// .r00 = 1, .r01 = 2, etc.
// .part02.rar = 2, .part03.rar = 3, etc.
// .001, .002, ... = 1, 2, ... (numeric-suffix split scheme; forms its own
// monotonic run keyed on the number — this scheme is never mixed with
// .rar/.rNN/.partNN.rar within one real release, so no collision with those
// ordinals is possible in practice).
func getRARVolumeOrder(filename string) int {
	lower := strings.ToLower(filename)
	ext := filepath.Ext(lower)
	base := strings.TrimSuffix(lower, ext)

	// Old-style naming: .rar, .r00, .r01, ...
	if ext == ".rar" {
		// Check for .partXX.rar pattern (new style)
		partPattern := regexp.MustCompile(`\.part(\d+)$`)
		if matches := partPattern.FindStringSubmatch(base); len(matches) == 2 {
			num, _ := strconv.Atoi(matches[1])
			return num // .part01.rar = 1, .part02.rar = 2
		}
		// Plain .rar is the first volume
		return 0
	}

	// .rXX pattern (old style continuation)
	if len(ext) == 4 && ext[0:2] == ".r" {
		numStr := ext[2:]
		if num, err := strconv.Atoi(numStr); err == nil {
			return num + 1 // .r00 = 1, .r01 = 2, etc.
		}
	}

	// Purely numeric extension (.001, .002, ...) — e.g. a RAR set split with
	// the generic numeric-suffix convention rather than .rNN.
	if matches := numericExtPattern.FindStringSubmatch(ext); len(matches) == 2 {
		if num, err := strconv.Atoi(matches[1]); err == nil {
			return num
		}
	}

	// Unknown pattern, put at end
	return 999999
}

// RAR volume naming schemes, as rarVolumeScheme tells them apart.
const (
	rarSchemeNone    = ""
	rarSchemePart    = "partNN.rar"
	rarSchemeOld     = "rar/rNN"
	rarSchemeNumeric = "NNN"
)

var rarPartSuffix = regexp.MustCompile(`\.part\d+\.rar$`)

// rarVolumeScheme names the volume naming scheme filename follows, or
// rarSchemeNone for a name that carries no volume order (an obfuscated name).
func rarVolumeScheme(filename string) string {
	lower := strings.ToLower(filename)
	ext := filepath.Ext(lower)
	switch {
	case rarPartSuffix.MatchString(lower):
		return rarSchemePart
	case ext == ".rar":
		return rarSchemeOld
	case len(ext) == 4 && ext[1] == 'r' && numericExtPattern.MatchString("."+ext[2:]):
		return rarSchemeOld
	case numericExtPattern.MatchString(ext):
		return rarSchemeNumeric
	}
	return rarSchemeNone
}

// dropOddSchemeVolumes removes from a RAR group the files whose volume naming
// scheme differs from the one most of its named files use. One archive's
// volumes are all named one way, so a file named another way is some other
// archive that shares the base name - and getRARVolumeOrder sorts a plain
// .rar (order 0) ahead of .part001.rar (order 1), which makes it the first
// volume. Far from the Hurried Crowd KRaLiMaRKo posts a 1-article, 10 KB
// "name.rar" beside "name.part001.rar" to "name.part134.rar".
//
// Files with no scheme (obfuscated names) are kept. A tie between schemes
// leaves the group as it was: there is no majority to trust.
func dropOddSchemeVolumes(files []nzbparser.NzbFile) (kept []nzbparser.NzbFile, dropped []string) {
	counts := map[string]int{}
	for _, f := range files {
		if s := rarVolumeScheme(f.Filename); s != rarSchemeNone {
			counts[s]++
		}
	}
	if len(counts) < 2 {
		return files, nil
	}
	majority, best, tie := "", 0, false
	for s, n := range counts {
		switch {
		case n > best:
			majority, best, tie = s, n, false
		case n == best:
			tie = true
		}
	}
	if tie {
		return files, nil
	}
	kept = make([]nzbparser.NzbFile, 0, len(files))
	for _, f := range files {
		if s := rarVolumeScheme(f.Filename); s != rarSchemeNone && s != majority {
			dropped = append(dropped, f.Filename)
			continue
		}
		kept = append(kept, f)
	}
	return kept, dropped
}

// namesOrderVolumes reports whether files' names give each a distinct
// getRARVolumeOrder, so the volume sort did not have to fall back to subject
// numbers or NZB order. A single file needs no order.
func namesOrderVolumes(files []nzbparser.NzbFile) bool {
	names := make([]string, len(files))
	for i, f := range files {
		names[i] = f.Filename
	}
	return namesGiveDistinctOrder(names)
}

func namesGiveDistinctOrder(names []string) bool {
	seen := make(map[int]bool, len(names))
	for _, name := range names {
		o := getRARVolumeOrder(name)
		if seen[o] {
			return false
		}
		seen[o] = true
	}
	return true
}

func wrapNZBFile(f *storage.NZBFile) ([]*storage.NZBFile, error) {
	if f == nil {
		return nil, fmt.Errorf("nzb file is nil")
	}
	return []*storage.NZBFile{f}, nil
}

// fileMetaKey returns a key naming one posted file, for per-file metadata
// such as a measured size.
//
// It is the message ID of the file's lowest-numbered article: unique per
// file, and the same whatever order the segments are in (getNZBSegments sorts
// them in place). The subject's file number is not unique - some posters
// scramble the [n/m] counter, so a season's volumes share numbers - and keying
// by it gave a final volume another volume's measured size. That size did not
// fit its article count, so its last article fell back to the 0.97 estimate
// and the served file ended 3% of an article short, cutting the Matroska index
// (Greta S03E03 and most of the tail-truncated re-grabs on a production install,
// 2026-09-14).
func fileMetaKey(file nzbparser.NzbFile) string {
	if len(file.Segments) > 0 {
		first := file.Segments[0]
		for _, seg := range file.Segments[1:] {
			if seg.Number < first.Number {
				first = seg
			}
		}
		if first.Id != "" {
			return "m:" + first.Id
		}
	}
	if file.Subject != "" {
		return "s:" + file.Subject
	}
	if file.Number > 0 {
		return fmt.Sprintf("n:%d", file.Number)
	}
	return ""
}

func getGroupsList(groups map[string]struct{}) []string {
	result := make([]string, 0, len(groups))
	for g := range groups {
		result = append(result, g)
	}
	return result
}

// determineNZBName names a release after its NZB filename (without the
// extension), else the NZB's Name or title meta. The name becomes a folder
// inside the category folder, so it is cleaned to one path element ('/'
// and '\' become '-', leading dots go): "AC/DC.nzb" names "AC-DC" and
// a source left empty (as "..nzb" is) falls to the next. It returns "" when
// none gives a usable name; Parse then uses the NZB's ID.
func determineNZBName(filename string, meta map[string]string) string {
	// Prefer filename if it exists
	if filename != "" {
		filename = strings.TrimSuffix(filename, filepath.Ext(filename))
	}
	for _, candidate := range []string{filename, meta["Name"], meta["title"]} {
		if name := utils.PathElementName(candidate, ""); name != "" {
			return name
		}
	}
	return ""
}

func determineExtension(group *FileGroup) string {
	// Try to determine extension from filenames
	for _, file := range group.Files {
		ext := filepath.Ext(file.Filename)
		if ext != "" {
			return ext
		}
	}
	return ""
}

func getNZBSegments(index int, file nzbparser.NzbFile, group *FileGroup) (int64, []storage.NZBSegment) {
	if len(file.Segments) == 0 {
		return 0, nil
	}

	sort.Slice(file.Segments, func(i, j int) bool {
		return file.Segments[i].Number < file.Segments[j].Number
	})

	// Segment numbers must form one contiguous range (usually 1..N, some
	// posters number from 0). A file with holes or duplicates cannot produce
	// a consistent offset map: the old code zero-filled missing slots, which
	// leaked segments with empty message-ids and offset 0 into the .meta
	// files, the streaming reader (non-monotonic offset table breaks its
	// binary search), and Download. Reject such files outright.
	minSegNum, maxSegNum := file.Segments[0].Number, file.Segments[0].Number
	for _, seg := range file.Segments {
		if seg.Number < minSegNum {
			minSegNum = seg.Number
		}
		if seg.Number > maxSegNum {
			maxSegNum = seg.Number
		}
	}
	if maxSegNum-minSegNum+1 != len(file.Segments) {
		return 0, nil
	}

	nzbSegments := make([]storage.NZBSegment, len(file.Segments))

	currentOffset := int64(0)
	metadata := group.getMetadata()

	// A file measured from its own yEnc header is sized by that measurement.
	// Position is only a fallback for estimated metadata: an archive processor
	// may have reordered the volumes since enrichGroupWithFileInfo measured "the
	// last file", so the file at the last index need not be that file (see
	// measureUnsizedVolumes).
	fileSize := metadata.fileSize
	if measured := metadata.measuredSize(file); measured > 0 {
		fileSize = measured
	} else if index == len(group.Files)-1 && len(metadata.measured) == 0 {
		fileSize = metadata.lastFileSize
	}

	for idx, segment := range file.Segments {
		// A segment without a message id can never be fetched; it would also
		// defeat the empty-slot duplicate check below.
		if segment.Id == "" {
			return 0, nil
		}
		segSize := metadata.segmentSize
		if idx == len(file.Segments)-1 {
			// Last segment may be smaller
			// Last segment calculation
			// Check if the file size metadata assumes a different file (e.g. mixed groups)
			// Expected total size if all segments were full
			fullSegsSize := metadata.segmentSize * int64(len(file.Segments)-1) // size of all previous segments

			// If fileSize is inconsistent with the number of segments (too small or too large),
			// fallback to estimation for this last segment.
			// Threshold: if difference > 1.5 segments
			isSizeMismatch := false
			expectedTotal := fullSegsSize + metadata.segmentSize // rough estimate
			diff := fileSize - expectedTotal
			if diff < 0 {
				diff = -diff
			}
			if diff > (metadata.segmentSize*3)/2 {
				isSizeMismatch = true
			}

			if isSizeMismatch {
				// Fallback: estimate from encoded bytes. A bytes attribute of
				// zero or less is unknown, which leaves nothing to size the
				// article by.
				segSize = 0
				if segment.Bytes > 0 {
					segSize = int64(float64(segment.Bytes) * 0.97)
				}
			} else {
				segSize = fileSize - fullSegsSize
			}
		}
		// An article of no length or less (a negative bytes attribute, or an
		// NZB listing more articles than the yEnc size holds) would store an
		// end before its start and a wrong file size. Reject the file rather
		// than floor it into a layout that does not match the posting.
		if segSize < 1 {
			return 0, nil
		}
		seg := storage.NZBSegment{
			Number:      segment.Number,
			MessageID:   segment.Id,
			Bytes:       segSize,
			StartOffset: currentOffset,
			EndOffset:   currentOffset + segSize - 1,
			Group:       group.BaseName,
			PostedFile:  index + 1,
		}

		// Normalize to the range base so 0- and 1-indexed numbering both map
		// onto a dense array. A duplicate number means the range check above
		// passed on count alone while another slot stays empty — reject.
		segIdx := segment.Number - minSegNum
		if nzbSegments[segIdx].MessageID != "" {
			return 0, nil
		}
		nzbSegments[segIdx] = seg
		currentOffset += segSize
	}
	return currentOffset, nzbSegments
}

func buildBaseSegments(group *FileGroup) ([]storage.NZBSegment, []storage.ArchiveVolumeInfo, int64) {
	if len(group.Files) == 0 {
		return nil, nil, 0
	}

	baseSegments := make([]storage.NZBSegment, 0)
	volumeInfos := make([]storage.ArchiveVolumeInfo, 0, len(group.Files))
	currentOffset := int64(0)

	for idx, nzbFile := range group.Files {
		totalSize, segments := getNZBSegments(idx, nzbFile, group)
		if totalSize == 0 || len(segments) == 0 {
			continue
		}
		start := len(baseSegments)
		baseSegments = append(baseSegments, segments...)
		volumeInfos = append(volumeInfos, storage.ArchiveVolumeInfo{
			Name:         nzbFile.Filename,
			Size:         totalSize,
			SegmentStart: start,
			SegmentEnd:   len(baseSegments),
		})
		currentOffset += totalSize
	}

	return baseSegments, volumeInfos, currentOffset
}

func buildArchiveVolumeDescriptors(group *FileGroup) []*types.Volume {
	var volumes []*types.Volume

	if len(group.Files) == 0 {
		return volumes
	}

	for idx, nzbFile := range group.Files {
		if len(nzbFile.Segments) == 0 {
			continue
		}

		totalSize, volumeSegments := getNZBSegments(idx, nzbFile, group)
		if totalSize == 0 || len(volumeSegments) == 0 {
			continue
		}

		volumeName := nzbFile.Filename
		if volumeName == "" {
			volumeName = fmt.Sprintf("%s.part%03d", group.BaseName, idx+1)
		}

		volumes = append(volumes, &types.Volume{
			Index:    idx,
			Name:     volumeName,
			Size:     totalSize,
			Segments: volumeSegments,
		})
	}

	return volumes
}

func buildExtractedArchiveFiles(
	group *FileGroup,
	password string,
	fileType storage.NZBFileType,
	baseSegments []storage.NZBSegment,
	volumeInfos []storage.ArchiveVolumeInfo,
	infos []*storage.ExtractedFileInfo,
) []*storage.NZBFile {
	if len(baseSegments) == 0 {
		return nil
	}
	files := make([]*storage.NZBFile, 0, len(infos))

	for _, info := range infos {
		if info == nil || info.FileSize <= 0 {
			continue
		}
		if info.InternalPath == "" {
			info.InternalPath = NormalizeArchivePath(info.FileName)
		}
		name := SafeFileName(info.FileName, group.BaseName)

		// Use pre-sliced segments if available, otherwise slice based on offset
		var segments []storage.NZBSegment
		if len(info.Segments) > 0 {
			// Use pre-computed segments (from RAR parser, etc.)
			segments = info.Segments
		} else if info.DataOffset > 0 || info.FileSize > 0 {
			// Slice segments for this file's byte range
			sliced, err := sliceSegmentsForRangeSimple(baseSegments, info.DataOffset, info.FileSize)
			if err != nil || len(sliced) == 0 {
				// Fallback to all segments if slicing fails
				segments = make([]storage.NZBSegment, len(baseSegments))
				copy(segments, baseSegments)
			} else {
				segments = sliced
			}
		} else {
			// No offset info, use all segments
			segments = make([]storage.NZBSegment, len(baseSegments))
			copy(segments, baseSegments)
		}

		files = append(files, &storage.NZBFile{
			Name:         name,
			InternalPath: info.InternalPath,
			Groups:       getGroupsList(group.Groups),
			Segments:     segments,
			Password:     password,
			FileType:     fileType,
			Size:         info.FileSize,
			IsStored:     info.IsStored,
		})
	}

	return files
}

// SafeFileName makes a file name taken from inside an NZB (a subject, a
// yEnc name=, an archive member, a name recovered from PAR2) one valid
// path element, since callers join it onto the release folder. Bytes that
// are not UTF-8 are read as Windows-1252, control characters are dropped,
// '/' and '\' are replaced and leading dots and spaces are stripped, so
// "../x" and ".." can never leave the release folder. When nothing is
// left it uses fallback, cleaned the same way, and then a name made from
// a checksum of the original, so two such files still get two names.
func SafeFileName(name, fallback string) string {
	if s := cleanFileName(name); s != "" {
		return s
	}
	if s := cleanFileName(fallback); s != "" {
		return s
	}
	return fmt.Sprintf("file-%08x", crc32.ChecksumIEEE([]byte(name)))
}

func cleanFileName(name string) string {
	if !utf8.ValidString(name) {
		if s, err := charmap.Windows1252.NewDecoder().String(name); err == nil {
			name = s
		} else {
			name = strings.ToValidUTF8(name, "\uFFFD")
		}
	}
	name = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, name)
	name = utils.PathElementName(name, "")
	if name == "." || name == ".." {
		return ""
	}
	return name
}

func NormalizeArchivePath(name string) string {
	trimmed := strings.TrimSpace(name)
	trimmed = strings.TrimLeft(trimmed, "./")
	if trimmed == "" {
		return ""
	}
	trimmed = strings.ReplaceAll(trimmed, "\\", "/")
	trimmed = path.Clean(trimmed)
	trimmed = strings.Trim(trimmed, "/")
	return trimmed
}
