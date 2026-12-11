package parser

import (
	"context"
	"crypto/aes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"

	"github.com/javi11/sevenzip"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/fs"
	"github.com/sourcegraph/conc/iter"
)

// SevenZParser parses 7z archives from NNTP segments
type SevenZParser struct {
	manager       *nntp.Client
	maxConcurrent int
	logger        zerolog.Logger
	rarParser     *RARParser
}

// NewSevenZParser creates a new 7z parser
func NewSevenZParser(manager *nntp.Client, maxConcurrent int, logger zerolog.Logger) *SevenZParser {
	return &SevenZParser{
		manager:       manager,
		maxConcurrent: maxConcurrent,
		logger:        logger.With().Str("component", "7z_parser").Logger(),
		rarParser:     NewRARParser(manager, maxConcurrent, logger.With().Str("component", "rar_parser_embedded").Logger()),
	}
}

// Process lists a 7z archive's entries and maps each to its segments.
// passwords are the candidates for an encrypted archive, best first.
func (p *SevenZParser) Process(ctx context.Context, group *FileGroup, passwords []string) ([]*storage.NZBFile, error) {
	sort.Slice(group.Files, func(i, j int) bool {
		return group.Files[i].Filename < group.Files[j].Filename
	})

	measureArchiveVolumes(ctx, group, p.manager, p.logger)

	volumes := buildArchiveVolumeDescriptors(group)
	if len(volumes) == 0 {
		return nil, fmt.Errorf("no volumes built from group")
	}
	if err := checkNoDroppedVolumes(group, volumes); err != nil {
		return nil, err
	}

	baseSegments, volumeInfos, _ := buildBaseSegments(group)
	if len(baseSegments) == 0 {
		return nil, fmt.Errorf("no base segments built from group")
	}

	usenetFS, err := fs.NewFS(ctx, p.manager, p.maxConcurrent, 0, volumes, p.logger) // 0 prefetch for parsing
	if err != nil {
		return nil, fmt.Errorf("failed to create usenet FS: %w", err)
	}

	readerAt, size, cleanup, err := usenetFS.CreateReaderAt()
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// An encrypted header (7z -mhe) needs the password before anything can
	// be listed; a plain one opens with any candidate. The library derives
	// that key at the archive's stated cost and cannot be stopped, so a
	// header that asks for more rounds than 7-Zip writes is refused first.
	if cycles, ok := sevenZipHeaderKDFCycles(readerAt, size); ok && 1<<cycles > max7zKDFIterations {
		return nil, fmt.Errorf("7z header asks for 2^%d key rounds; refused", cycles)
	}
	tries := passwords
	if len(tries) == 0 {
		tries = []string{""}
	}
	var reader *sevenzip.Reader
	for _, candidate := range tries {
		if reader, err = sevenzip.NewReaderWithPassword(readerAt, size, candidate); err == nil {
			// The header's password first: it is the archive's.
			passwords = passwordCandidates([]string{candidate}, passwords)
			break
		}
	}
	if err != nil {
		if sevenZipHeaderEncrypted(readerAt, size) {
			return nil, fmt.Errorf("7z file list is encrypted, %d password candidates: %w (last: %v)", len(passwords), ErrArchivePassword, err)
		}
		if len(passwords) > 1 {
			return nil, fmt.Errorf("failed to open sevenzip reader with any of %d passwords: %w", len(passwords), err)
		}
		return nil, fmt.Errorf("failed to open sevenzip reader: %w", err)
	}

	fileList, err := reader.ListFilesWithOffsets()
	if err != nil {
		return nil, fmt.Errorf("failed to list files with offsets: %w", err)
	}

	password, err := p.encryptionPassword(fileList, readerAt, passwords)
	if err != nil {
		return nil, err
	}
	folderFiles := make(map[int]int)
	for _, file := range fileList {
		folderFiles[file.FolderIndex]++
	}

	// Separate RAR files from non-RAR files
	var rarFiles []sevenzip.FileInfo
	var nonRARFiles []sevenzip.FileInfo

	for _, file := range fileList {
		if isRARFile(file.Name) {
			rarFiles = append(rarFiles, file)
		} else {
			nonRARFiles = append(nonRARFiles, file)
		}
	}

	var files []*storage.NZBFile

	// Parse RAR files by reading their headers directly from readerAt
	for _, file := range rarFiles {
		if file.Encrypted {
			// The RAR parser reads volume headers straight from the 7z's
			// bytes, which here are ciphertext.
			return nil, fmt.Errorf("RAR volumes inside an encrypted 7z are not supported (%s)", file.Name)
		}
	}
	if len(rarFiles) > 0 {
		rarNZBFiles, err := p.processRARFilesFromPositions(ctx, rarFiles, group, readerAt, baseSegments, volumeInfos, password)
		if err != nil {
			p.logger.Warn().
				Err(err).
				Msg("Failed to process RAR files from 7z, continuing with non-RAR files")
		} else {
			files = append(files, rarNZBFiles...)
		}
	}

	// Parse non-RAR files as regular files
	plain, err := sevenZipPlainFiles(nonRARFiles, folderFiles, password, baseSegments, group.Groups)
	if err != nil {
		return nil, err
	}
	files = append(files, plain...)

	if len(files) == 0 {
		return nil, fmt.Errorf("no files found in 7z archive")
	}

	p.logger.Info().
		Int("total_extracted", len(files)).
		Msg("7z archive processing complete")

	return files, nil
}

// sevenZipPlainFiles maps the 7z's non-RAR entries to files. A compressed
// entry cannot be streamed: its offset is real but the bytes there are
// LZMA data, not the file. A compressed media file fails the import, as
// a compressed RAR does; any other compressed entry (an .nfo) is skipped.
func sevenZipPlainFiles(entries []sevenzip.FileInfo, folderFiles map[int]int, password string, baseSegments []storage.NZBSegment, groups map[string]struct{}) ([]*storage.NZBFile, error) {
	var files []*storage.NZBFile
	for _, file := range entries {
		internal := NormalizeArchivePath(file.Name)
		if internal == "" {
			continue
		}

		name := SafeFileName(filepath.Base(internal), "")

		if file.Encrypted {
			nzbFile, err := encrypted7zFile(file, folderFiles[file.FolderIndex], password, baseSegments)
			if err != nil {
				return nil, err
			}
			nzbFile.Name = name
			nzbFile.InternalPath = internal
			nzbFile.Groups = getGroupsList(groups)
			files = append(files, nzbFile)
			continue
		}

		if file.Compressed {
			if utils.IsMediaFile(file.Name) {
				return nil, fmt.Errorf("%s is compressed inside a 7z; cannot stream (re-pack with -mx0)", file.Name)
			}
			continue
		}

		// Slice segments for this file's byte range using offset from sevenzip
		var segments []storage.NZBSegment
		if file.Offset >= 0 && file.Size > 0 {
			sliced, err := sliceSegmentsForRangeSimple(baseSegments, file.Offset, int64(file.Size))
			if err != nil || len(sliced) == 0 {
				// Fallback to all segments
				segments = make([]storage.NZBSegment, len(baseSegments))
				copy(segments, baseSegments)
			} else {
				segments = sliced
			}
		} else {
			segments = make([]storage.NZBSegment, len(baseSegments))
			copy(segments, baseSegments)
		}

		files = append(files, &storage.NZBFile{
			Name:         name,
			InternalPath: internal,
			Size:         int64(file.Size),
			IsStored:     true,
			Groups:       getGroupsList(groups),
			Segments:     segments,
			Password:     password,
			FileType:     storage.NZBFileTypeSevenZip,
		})
	}

	return files, nil
}

// encryptionPassword returns the candidate that opens fileList's encrypted
// entries, or the first candidate when none is encrypted. It reads one AES
// block of each encrypted media entry - one article each - to tell.
func (p *SevenZParser) encryptionPassword(fileList []sevenzip.FileInfo, readerAt io.ReaderAt, passwords []string) (string, error) {
	heads := make(map[int][]byte)
	encrypted := 0
	for i, file := range fileList {
		if !file.Encrypted || isRARFile(file.Name) {
			continue
		}
		encrypted++
		if known, _ := mediaHeadMatches(file.Name, make([]byte, 16)); !known || file.Offset < 0 || len(heads) >= 2 {
			continue
		}
		head := make([]byte, 16)
		if _, err := readerAt.ReadAt(head, file.Offset); err != nil {
			return "", fmt.Errorf("read the first AES block of %s: %w", file.Name, err)
		}
		heads[i] = head
	}
	if encrypted == 0 {
		if len(passwords) > 0 {
			return passwords[0], nil
		}
		return "", nil
	}
	password, verified, err := choose7zPassword(fileList, heads, passwords)
	if err != nil {
		return "", fmt.Errorf("7z with %d encrypted entries, %d password candidates: %w", encrypted, len(passwords), err)
	}
	if !verified {
		p.logger.Warn().Int("encrypted", encrypted).
			Msg("Encrypted 7z holds no media whose opening proves a password; using the first candidate unverified")
	}
	return password, nil
}

// encrypted7zFile maps an encrypted 7z entry to its segments and AES
// parameters. The segments cover the entry's packed bytes - its size padded
// to whole AES blocks - since the last block decrypts only whole.
func encrypted7zFile(file sevenzip.FileInfo, folderFiles int, password string, baseSegments []storage.NZBSegment) (*storage.NZBFile, error) {
	if err := check7zStreamable(file, folderFiles); err != nil {
		return nil, err
	}
	key, err := sevenZipKey(password, file.AESSalt, file.KDFIterations)
	if err != nil {
		return nil, err
	}
	if file.Offset < 0 {
		return nil, fmt.Errorf("%s: encrypted 7z entry has no data offset", file.Name)
	}
	segments, err := sliceSegmentsForRangeSimple(baseSegments, file.Offset, int64(file.PackedSize))
	if err != nil || len(segments) == 0 {
		return nil, fmt.Errorf("%s: cannot map encrypted 7z entry to its segments: %v", file.Name, err)
	}
	iv := make([]byte, aes.BlockSize)
	copy(iv, file.AESIV)
	return &storage.NZBFile{
		Size:          int64(file.Size),
		IsStored:      true,
		Segments:      segments,
		Password:      password,
		FileType:      storage.NZBFileTypeSevenZip,
		IsEncrypted:   true,
		EncryptionKey: key,
		EncryptionIV:  iv,
	}, nil
}

// sortRARFilesByVolumeOrder sorts RAR volumes by volume-name order (.rar
// first, then .r00, .r01, etc. — mirrors RARParser.Process's plain-path
// sort), falling back to physical offset within the 7z for names that don't
// match a known scheme. Physical offset alone is NOT content order:
// 7z-embedded RAR volumes are typically posted .r00, .r01, ..., .r51, .rar —
// opposite of RAR's logical naming — and some obfuscated postings strip
// every volume's RAR5 header volume number (see resolveVolumeOrder), leaving
// filename as the only signal.
func sortRARFilesByVolumeOrder(rarFiles []sevenzip.FileInfo) {
	sort.Slice(rarFiles, func(i, j int) bool {
		oi := getRARVolumeOrder(filepath.Base(rarFiles[i].Name))
		oj := getRARVolumeOrder(filepath.Base(rarFiles[j].Name))
		if oi != oj {
			return oi < oj
		}
		return rarFiles[i].Offset < rarFiles[j].Offset
	})
}

// processRARFilesFromPositions creates volume descriptors for RAR files based on their positions
// within the 7z archive and passes them to the RAR parser
func (p *SevenZParser) processRARFilesFromPositions(
	ctx context.Context,
	rarFiles []sevenzip.FileInfo,
	group *FileGroup,
	readerAt io.ReaderAt,
	baseSegments []storage.NZBSegment,
	volumeInfos []storage.ArchiveVolumeInfo,
	password string,
) ([]*storage.NZBFile, error) {
	if len(rarFiles) == 0 {
		return nil, nil
	}

	sortRARFilesByVolumeOrder(rarFiles)
	// Detect RAR version from first volume (by logical order)
	firstRAR := rarFiles[0]
	versionBuf := make([]byte, 8)
	if _, err := readerAt.ReadAt(versionBuf, firstRAR.Offset); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("failed to read RAR signature: %w", err)
	}
	version := detectRARVersion(versionBuf)
	if version == RARVersionUnknown {
		return nil, fmt.Errorf("unknown RAR format in 7z")
	}

	// Parse headers from every volume in the 7z archive, in parallel (bounded
	// by maxConcurrent, mirroring RARParser.parseArchive's worker pool).
	//
	// Each RAR volume in a split archive carries its own local file header for
	// the piece of data physically stored in that volume — there is no central
	// manifest in the first volume describing every other volume's parts — so
	// every volume must be read to discover a file's full VolumeParts. A file's
	// name/metadata being visible in the first volume scanned says nothing
	// about how many other volumes also hold pieces of that same file.
	type volumeHeaderResult struct {
		index  int
		files  []*RARFileEntry
		num    int  // true 0-based volume number from RAR5 main header
		hasNum bool // whether num was parsed
		ok     bool // header read + parse succeeded (no ReadAt error)
	}

	maxWorkers := min(len(rarFiles), p.maxConcurrent)
	mapper := iter.Mapper[int, volumeHeaderResult]{
		MaxGoroutines: maxWorkers,
	}
	indices := make([]int, len(rarFiles))
	for i := range rarFiles {
		indices[i] = i
	}

	results := mapper.Map(indices, func(input *int) volumeHeaderResult {
		volIndex := *input
		rarFile := rarFiles[volIndex]

		// Optimization: RAR headers are small - 64KB is usually enough
		headerSize := min(int64(64*1024), int64(rarFile.Size))

		headerData := make([]byte, headerSize)
		n, err := readerAt.ReadAt(headerData, rarFile.Offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return volumeHeaderResult{index: volIndex}
		}
		headerData = headerData[:n]

		// Parse headers from this volume
		var volumeFiles []*RARFileEntry
		var num int
		var hasNum bool
		switch version {
		case RARVersion5:
			volumeFiles, num, hasNum, _ = p.rarParser.parseRAR5Headers(headerData, volIndex, filepath.Base(rarFile.Name), password)
		case RARVersion4:
			volumeFiles, num, hasNum, _ = p.rarParser.parseRAR4Headers(headerData, volIndex, filepath.Base(rarFile.Name))
		}
		return volumeHeaderResult{index: volIndex, files: volumeFiles, num: num, hasNum: hasNum, ok: true}
	})

	// iter.Mapper.Map returns results positionally aligned with the input
	// slice, so this preserves physical volume order regardless of which
	// goroutine finished first.
	var allRawFiles []*RARFileEntry
	for _, result := range results {
		allRawFiles = append(allRawFiles, result.files...)
	}

	if len(allRawFiles) == 0 {
		return nil, fmt.Errorf("no files found in RAR volumes")
	}

	// Aggregate file parts across volumes (files spanning multiple volumes will have multiple entries)
	rarFileEntries := p.rarParser.aggregateFileParts(allRawFiles)

	// If the RAR volumes were posted out of true content order under
	// obfuscated filenames — physical offset in the 7z no longer matches RAR
	// volume sequence — recover the true order from RAR5 main-header volume
	// numbers (mirrors RARParser.Process's handling for the plain
	// multi-volume path) and renumber VolumeParts.PartNumber so
	// buildSegmentsForRARFile's (PartNumber, DataOffset) sort stitches
	// content in the right order. A nil result (ordering unknown, or already
	// in posting order) is a no-op, leaving the already-working non-obfuscated
	// case untouched.
	volEntries := make([]volEntry, 0, len(results))
	for _, r := range results {
		if !r.ok {
			continue
		}
		volEntries = append(volEntries, volEntry{idx: r.index, num: r.num, hasNum: r.hasNum})
	}
	if volumeOrder := p.rarParser.resolveVolumeOrderFor(volEntries, len(results), version == RARVersion5); volumeOrder != nil {
		if inverse := buildInversePermutation(volumeOrder, len(rarFiles)); inverse != nil {
			p.rarParser.renumberVolumeParts(rarFileEntries, inverse)
			p.logger.Debug().
				Int("volumes", len(rarFiles)).
				Msg("RAR volumes in 7z reordered to true volume sequence for assembly")
		}
	}

	// Build a map of RAR filename -> offset in 7z, and -> the volume's own
	// physical size in the 7z. The size map lets buildSegmentsForRARFile clip
	// each part's read to what actually physically exists in that volume,
	// rather than trusting PackedSize (see the comment on RARVolumePart.PackedSize
	// in rar.go for why that field can't be used directly here).
	rarFileOffsets := make(map[string]int64)
	rarFileSizes := make(map[string]int64)
	for _, rarFile := range rarFiles {
		base := filepath.Base(rarFile.Name)
		rarFileOffsets[base] = rarFile.Offset
		rarFileSizes[base] = int64(rarFile.Size)
	}

	// Build NZBFile list
	var files []*storage.NZBFile
	for _, rarEntry := range rarFileEntries {
		if rarEntry.IsDirectory {
			continue
		}

		// Only support stored RAR files for streaming
		if !rarEntry.IsStored {
			continue
		}

		filename := SafeFileName(filepath.Base(rarEntry.Name), "")
		if rarEntry.RAR4Encrypted {
			return nil, fmt.Errorf("%s: RAR4 (RAR 2.9/3.x) encryption is not supported", rarEntry.Name)
		}

		// get segments for this file by processing all its volume parts
		fileSegments, err := p.buildSegmentsForRARFile(rarEntry, rarFileOffsets, rarFileSizes, baseSegments, volumeInfos)
		if err != nil {
			p.logger.Warn().
				Err(err).
				Str("file", rarEntry.Name).
				Msg("Failed to build segments for RAR file")
			continue
		}

		if len(fileSegments) == 0 {
			p.logger.Warn().
				Str("file", rarEntry.Name).
				Msg("No segments found for RAR file")
			continue
		}

		p.logger.Debug().
			Str("file", rarEntry.Name).
			Int("segment_count", len(fileSegments)).
			Int64("file_size", rarEntry.UncompressedSize).
			Msg("Built segments for RAR file in 7z")

		files = append(files, &storage.NZBFile{
			Name:         filename,
			InternalPath: rarEntry.Name,
			Size:         rarEntry.UncompressedSize,
			IsStored:     true,
			Segments:     fileSegments,
			Groups:       getGroupsList(group.Groups),
			Password:     password,
			FileType:     storage.NZBFileTypeRar,
			// requireKeys refuses an encrypted entry the password did not open.
			IsEncrypted:   rarEntry.IsEncrypted,
			EncryptionKey: rarEntry.EncryptionKey,
			EncryptionIV:  rarEntry.EncryptionIV,
		})
	}

	return files, nil
}

// buildSegmentsForRARFile builds the segment list for a file across all RAR volume parts
func (p *SevenZParser) buildSegmentsForRARFile(
	rarEntry *RARFileEntry,
	rarFileOffsets map[string]int64,
	rarFileSizes map[string]int64,
	baseSegments []storage.NZBSegment,
	volumeInfos []storage.ArchiveVolumeInfo,
) ([]storage.NZBSegment, error) {
	if len(rarEntry.VolumeParts) == 0 {
		return nil, fmt.Errorf("no volume parts for file %s", rarEntry.Name)
	}

	// Ensure volume parts are ordered by volume index and data offset (mirrors
	// RARParser.buildSegmentsForFile). Header scanning runs in parallel across
	// volumes now, so parts can arrive in any order.
	partsSorted := true
	for i := 1; i < len(rarEntry.VolumeParts); i++ {
		prev := rarEntry.VolumeParts[i-1]
		cur := rarEntry.VolumeParts[i]
		if cur.PartNumber < prev.PartNumber ||
			(cur.PartNumber == prev.PartNumber && cur.DataOffset < prev.DataOffset) {
			partsSorted = false
			break
		}
	}
	if !partsSorted {
		sort.Slice(rarEntry.VolumeParts, func(i, j int) bool {
			if rarEntry.VolumeParts[i].PartNumber == rarEntry.VolumeParts[j].PartNumber {
				return rarEntry.VolumeParts[i].DataOffset < rarEntry.VolumeParts[j].DataOffset
			}
			return rarEntry.VolumeParts[i].PartNumber < rarEntry.VolumeParts[j].PartNumber
		})
	}

	var fileSegments []storage.NZBSegment
	var currentFileOffset int64 // Offset within the final extracted file

	// part.PackedSize is the RAR-internal packed size of the file's data as
	// recorded in the volume's own local header — it is NOT clipped to what
	// physically remains in this volume (see the note on
	// RARVolumePart.PackedSize in rar.go). In the plain multi-volume path
	// each volume is read through its own reader, so an oversized PackedSize
	// harmlessly runs out of bytes at that volume's EOF. Here every volume
	// lives back-to-back inside one flat 7z byte stream, so an oversized
	// PackedSize silently reads on into the next volume's bytes instead of
	// stopping - duplicating data instead of erroring. Clip every part's read
	// to two independent budgets: what's physically left in its own volume
	// (avail), and what's left of the file's total advertised size
	// (remainingBudget) so the parts collectively can never emit more than
	// UncompressedSize bytes.
	remainingBudget := rarEntry.UncompressedSize

	// Parse each volume part of this file
	for partIdx, part := range rarEntry.VolumeParts {
		if part.PackedSize <= 0 || remainingBudget <= 0 {
			continue
		}

		// get the RAR volume file's offset within the 7z
		rarVolumeName := filepath.Base(part.Name)
		rarVolumeOffset, ok := rarFileOffsets[rarVolumeName]
		if !ok {
			p.logger.Warn().
				Str("part_name", part.Name).
				Str("file", rarEntry.Name).
				Msg("RAR part not found in 7z file list")
			continue
		}

		volPhysical, ok := rarFileSizes[rarVolumeName]
		if !ok {
			p.logger.Warn().
				Str("part_name", part.Name).
				Str("file", rarEntry.Name).
				Msg("RAR volume size not found in 7z file list")
			continue
		}

		avail := volPhysical - part.DataOffset
		if avail <= 0 {
			continue
		}
		clipLen := min(avail, remainingBudget)

		// The file data starts at: rarVolumeOffset (in 7z) + part.DataOffset (in RAR volume)
		absoluteDataOffset := rarVolumeOffset + part.DataOffset

		// Slice segments from the base 7z segments for this part's data range
		partSegments, err := sliceSegmentsForRange(
			baseSegments,
			volumeInfos,
			absoluteDataOffset,
			clipLen,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to slice segments for part %d of %s: %w", partIdx, rarEntry.Name, err)
		}
		remainingBudget -= clipLen

		if len(partSegments) == 0 {
			p.logger.Warn().
				Str("file", rarEntry.Name).
				Int("part_index", partIdx).
				Int64("offset", absoluteDataOffset).
				Int64("size", clipLen).
				Msg("No segments found for RAR part")
			continue
		}

		// Assign output-file positions cumulatively across parts (same
		// pattern as RARParser.buildSegmentsForFile), then append.
		for i := range partSegments {
			partSegments[i].StartOffset = currentFileOffset
			partSegments[i].EndOffset = currentFileOffset + partSegments[i].Bytes - 1
			currentFileOffset += partSegments[i].Bytes
		}
		fileSegments = append(fileSegments, partSegments...)
	}

	return fileSegments, nil
}

// sliceSegmentsForRange extracts segments covering [offset, offset+length) within the 7z archive
func sliceSegmentsForRange(
	baseSegments []storage.NZBSegment,
	volumeInfos []storage.ArchiveVolumeInfo,
	offset int64,
	length int64,
) ([]storage.NZBSegment, error) {
	if length <= 0 {
		return nil, nil
	}
	if offset < 0 {
		return nil, fmt.Errorf("negative offset: %d", offset)
	}

	targetStart := offset
	targetEnd := offset + length - 1

	// Build cumulative offset map for volumes
	var absPos int64
	volumeOffsets := make([]struct {
		startOffset int64
		endOffset   int64
		info        storage.ArchiveVolumeInfo
	}, len(volumeInfos))

	for i, info := range volumeInfos {
		volumeOffsets[i].startOffset = absPos
		volumeOffsets[i].endOffset = absPos + info.Size
		volumeOffsets[i].info = info
		absPos += info.Size
	}

	var result []storage.NZBSegment

	// Parse each volume
	for _, volOffset := range volumeOffsets {
		// Check if this volume overlaps with target range
		if volOffset.endOffset <= targetStart || volOffset.startOffset > targetEnd {
			continue
		}

		// get segments for this volume
		segStart := volOffset.info.SegmentStart
		segEnd := volOffset.info.SegmentEnd

		if segStart < 0 || segEnd > len(baseSegments) || segStart >= segEnd {
			continue
		}

		// Parse each segment in this volume
		segAbsPos := volOffset.startOffset
		for idx := segStart; idx < segEnd; idx++ {
			seg := baseSegments[idx]
			segSize := seg.Bytes

			segAbsStart := segAbsPos
			segAbsEnd := segAbsPos + segSize - 1

			// Check if segment overlaps with target range
			if segAbsEnd < targetStart {
				segAbsPos += segSize
				continue
			}
			if segAbsStart > targetEnd {
				break
			}

			// Calculate overlap
			overlapStart := max(segAbsStart, targetStart)

			overlapEnd := min(segAbsEnd, targetEnd)

			// relStart = where to start reading within this NNTP segment's
			// decoded data (goes in SegmentDataStart, matching the other
			// slicers — sliceSegmentsForRangeSimple and
			// buildSegmentsForVolumePart). StartOffset/EndOffset are output-
			// file positions and are assigned by the caller once all parts of
			// the file have been collected.
			relStart := overlapStart - segAbsStart

			slicedSeg := storage.NZBSegment{
				Number:           seg.Number,
				MessageID:        seg.MessageID,
				Bytes:            overlapEnd - overlapStart + 1,
				SegmentDataStart: relStart,
				Group:            seg.Group,
				PostedFile:       seg.PostedFile,
			}

			result = append(result, slicedSeg)

			if overlapEnd == targetEnd {
				// We've covered the entire range
				return result, nil
			}

			segAbsPos += segSize
		}
	}

	return result, nil
}

// isRARFile checks if a filename is a RAR file
func isRARFile(filename string) bool {
	lower := strings.ToLower(filename)
	return strings.HasSuffix(lower, ".rar") ||
		strings.HasSuffix(lower, ".r00") ||
		strings.HasSuffix(lower, ".r01") ||
		strings.HasSuffix(lower, ".r02") ||
		strings.HasSuffix(lower, ".r03") ||
		strings.HasSuffix(lower, ".r04") ||
		strings.HasSuffix(lower, ".r05") ||
		strings.HasSuffix(lower, ".r06") ||
		strings.HasSuffix(lower, ".r07") ||
		strings.HasSuffix(lower, ".r08") ||
		strings.HasSuffix(lower, ".r09") ||
		(len(lower) > 3 && lower[len(lower)-4] == '.' && lower[len(lower)-3] == 'r' &&
			lower[len(lower)-2] >= '0' && lower[len(lower)-2] <= '9' &&
			lower[len(lower)-1] >= '0' && lower[len(lower)-1] <= '9')
}
