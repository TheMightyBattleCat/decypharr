package manager

import (
	"slices"
	"sync/atomic"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/overlay"
)

// dfsCacheRangeReader is satisfied by the DFS mount's manager.MountManager
// implementation (pkg/mount/dfs.Manager) - narrowed to just the read this
// package needs. Checked via a type assertion against
// Manager.MountManager() rather than an import, since pkg/mount/dfs already
// imports this package (via *manager.Manager) and a direct import back
// would cycle. A failed assertion (rclone mode, no mount, mount not ready)
// just means no cache source is available this run; the existing Usenet
// fetch path is always the fallback.
type dfsCacheRangeReader interface {
	// PeekCachedRange reads [off, off+len(p)) of filename's cache item under
	// entryName directly from local disk if already fully cached, WITHOUT
	// triggering a download. False means nothing to read from here.
	PeekCachedRange(entryName, filename string, p []byte, off int64) bool
}

// dfsCachePresenceChecker is satisfied by the same DFS mount MountManager as
// dfsCacheRangeReader (same type-assertion seam). It answers what
// PeekCachedRange would answer without reading the bytes, so a check that
// only needs to know the data is there (the warm sweep preflight) costs no
// disk read.
type dfsCachePresenceChecker interface {
	// PeekHasCachedRange reports whether PeekCachedRange would find
	// [off, off+length) of filename's cache item under entryName fully
	// cached.
	PeekHasCachedRange(entryName, filename string, off, length int64) bool
}

// dfsCacheRangeForgetter is satisfied by the same DFS mount MountManager as
// dfsCacheRangeReader (same type-assertion seam - a direct import would
// cycle). A failed assertion (rclone mode, no mount) just means there is no
// durable cache to invalidate this run.
type dfsCacheRangeForgetter interface {
	// ForgetCachedRange drops [off, off+length) from filename's cache item
	// under entryName so a subsequent read re-downloads (and overwrites)
	// it. No-op if the file was never cached. Used after a PAR2 repair
	// produces corrected bytes for a range a prior playback zero-fill
	// padded - nothing else invalidates that stale copy, since the overlay
	// patch is only consulted on a live article-fetch failure, which a
	// cache hit skips entirely.
	ForgetCachedRange(entryName, filename string, off, length int64)
}

// dfsCacheFolder returns the name the DFS cache files nzbID's entry under:
// the mount folder, entry.GetFolder(), which follows folder_naming. That is
// entry.Name only with the default naming, so PAR2 must not use the name
// it logs. fallback is used when the entry can't be read. It names one
// folder, enough to read intact bytes from; anything that drops a cached
// copy must use dfsCacheFolders, since a split season pack serves its files
// under more than one folder.
func (p *Par2Repair) dfsCacheFolder(nzbID, fallback string) string {
	if p.manager != nil {
		if entry, err := p.manager.GetEntry(nzbID); err == nil && entry != nil {
			if folder := entry.GetFolder(); folder != "" && folder != "." {
				return folder
			}
		}
	}
	return fallback
}

// dfsCacheFolders returns every folder the DFS cache may hold file of
// nzbID under. A season split out of a multi-season NZB is an entry of its
// own, with its own folder on WebDAV and the mount, while its files keep
// the pack's NZB ID as their InfoHash; the pack itself stays stored under
// nzbID. A viewer reading through a season folder caches the bytes under
// that folder, so the list is the parent's folder plus the folder of every
// stored entry whose copy of file belongs to nzbID, without duplicates.
// fallback is the only folder when none resolves.
func (m *Manager) dfsCacheFolders(nzbID, file, fallback string) []string {
	var folders []string
	add := func(e *storage.Entry) {
		folder := e.GetFolder()
		if folder == "" || folder == "." || slices.Contains(folders, folder) {
			return
		}
		folders = append(folders, folder)
	}
	if m != nil && m.storage != nil {
		if entry, err := m.GetEntry(nzbID); err == nil && entry != nil {
			add(entry)
		}
		_ = m.storage.ForEach(func(e *storage.Entry) error {
			if e.InfoHash == nzbID {
				return nil
			}
			if f := e.Files[file]; f != nil && f.InfoHash == nzbID {
				add(e)
			}
			return nil
		})
	}
	if len(folders) == 0 && fallback != "" {
		folders = append(folders, fallback)
	}
	return folders
}

// dfsCacheForgetter resolves the DFS range-invalidation seam via the same
// MountManager() type-assertion dfsCacheRangeReader uses. nil when no DFS
// mount is available - callers treat that as "no durable cache to
// invalidate" and do nothing.
func (p *Par2Repair) dfsCacheForgetter() dfsCacheRangeForgetter {
	mgr := p.manager.MountManager()
	if mgr == nil {
		return nil
	}
	fw, _ := mgr.(dfsCacheRangeForgetter)
	return fw
}

// cacheMapEntry records one extracted, uncompressed (IsStored) file's claim
// on part of one posted article's decoded body: the article-local byte
// range [DataStart, DataEnd) that article contributes to the extracted
// output, and where in that output file (OutputStart) it lands. Built once
// per repair pass by buildCacheSegmentMap.
type cacheMapEntry struct {
	fileName    string
	dataStart   int64 // inclusive, offset within the article's decoded body
	dataEnd     int64 // exclusive
	outputStart int64 // corresponding offset in the extracted output file
}

// buildCacheSegmentMap indexes every retained, uncompressed (IsStored)
// extracted file's segments by MessageID, for mapping a posted article's
// decoded-body byte range onto the local DFS cache's copy of the extracted
// output file it was unpacked into. A RAW posted file (never archived) and
// a STORE-mode RAR member both go through this same mapping - the
// difference between them is just whether SegmentDataStart happens to be 0
// for every segment (raw: no header to skip) or not (store-mode: header
// bytes precede the useful data within some articles).
//
// An encrypted member is excluded too: the cache holds its decrypted bytes,
// while PAR2 covers the posted ciphertext.
//
// A compressed archive member is deliberately excluded: its extracted bytes
// have no direct byte-for-byte relationship to the posted article bytes (a
// real decompression pass produced them), so there is nothing here to map -
// and per the overlay's IsVideoContainer/PAR2 design, a compressed member
// isn't a repair candidate in the first place. Those callers always fall
// through to the existing Usenet fetch path.
func buildCacheSegmentMap(nzb *storage.NZB) map[string][]cacheMapEntry {
	out := make(map[string][]cacheMapEntry)
	for _, f := range nzb.Files {
		if f.IsDeleted || !f.IsStored || f.IsEncrypted {
			continue
		}
		for _, seg := range f.Segments {
			out[seg.MessageID] = append(out[seg.MessageID], cacheMapEntry{
				fileName:    f.Name,
				dataStart:   seg.SegmentDataStart,
				dataEnd:     seg.SegmentDataStart + seg.Bytes,
				outputStart: seg.StartOffset,
			})
		}
	}
	return out
}

// outputByteRange is a [start, end) byte range within one extracted file's
// output space.
type outputByteRange struct {
	start, end int64
}

// buildDeadOutputRanges maps pending's overlay dead/padded segments - the
// unknowns this whole repair pass exists to solve for - onto their output
// byte ranges in each affected extracted file, keyed by filename.
// overlay.DeadSegment.Index is the index of the segment WITHIN that file's
// own NZBFile.Segments (see pkg/usenet/fs/reader.NewSegmentMetaSlice, which
// preserves that same indexing when it's what recorded the segment as dead
// in the first place), so it's looked up directly. These ranges are
// EXCLUDED from cache-sourcing everywhere, not just for the file(s) this
// particular call is patching: on disk they read back as the padding
// feature's zero-fill, never real bytes, regardless of which repair pass
// happens to be looking at them right now.
func buildDeadOutputRanges(nzb *storage.NZB, pending map[string][]overlay.DeadSegment) map[string][]outputByteRange {
	out := make(map[string][]outputByteRange, len(pending))
	for file, segs := range pending {
		nf := nzb.GetFileByName(file)
		if nf == nil {
			continue
		}
		for _, d := range segs {
			if d.Index < 0 || d.Index >= len(nf.Segments) {
				continue
			}
			seg := nf.Segments[d.Index]
			r := outputByteRange{start: seg.StartOffset, end: seg.EndOffset + 1}
			if nf.IsEncrypted {
				r = widenForCBC(r, nf.Size)
			}
			out[file] = append(out[file], r)
		}
	}
	return out
}

// widenForCBC widens a padded ciphertext range to every plaintext byte the
// pad can have corrupted. The reader decrypts AES-CBC above the segment
// cache, and a plaintext block depends on its own ciphertext block and the
// one before it. A zero-filled [start, end) therefore spoils plaintext from
// the start of the block holding start to the end of the block after the
// one holding end-1: up to 15 bytes before and 16 to 31 after. size <= 0
// leaves the end unclamped.
func widenForCBC(r outputByteRange, size int64) outputByteRange {
	const block = 16
	r.start &^= block - 1
	r.end = ((r.end + block - 1) &^ (block - 1)) + block
	if size > 0 && r.end > size {
		r.end = size
	}
	return r
}

func outputRangeOverlapsAny(rs []outputByteRange, start, end int64) bool {
	for _, r := range rs {
		if start < r.end && end > r.start {
			return true
		}
	}
	return false
}

// cacheSlicedSource resolves whether a posted article's decoded-body byte
// range is already on local disk via the DFS mount cache, for the streaming
// repair pass to source intact slices from instead of Usenet. A nil
// *cacheSlicedSource (or one with a nil reader) always misses - every
// caller falls back to fetching, matching pre-cache-sourcing behavior
// exactly.
type cacheSlicedSource struct {
	reader      dfsCacheRangeReader
	entryName   string // the DFS cache folder (dfsCacheFolder), not the entry's display name
	byMessageID map[string][]cacheMapEntry
	deadRanges  map[string][]outputByteRange
	cacheBytes  *int64
	progress    *par2JobProgressState // nil-safe; live cache_bytes for the progress API
	// presence, when set, turns readCached into a probe: it checks the range
	// is cached and returns ok with nil bytes, reading nothing from disk. For
	// the warm sweep preflight only, which needs to know every intact slice
	// is cached but not its bytes; the pass that follows reads them.
	presence dfsCachePresenceChecker
}

// newCacheSource builds a pass's cacheSlicedSource, keyed by the entry's DFS
// cache folder (dfsCacheFolder; entryName is the fallback). reader,
// cacheBytes and progress may be nil.
func (p *Par2Repair) newCacheSource(nzbID, entryName string, reader dfsCacheRangeReader, nzb *storage.NZB, pending map[string][]overlay.DeadSegment, cacheBytes *int64, progress *par2JobProgressState) *cacheSlicedSource {
	return &cacheSlicedSource{
		reader:      reader,
		entryName:   p.dfsCacheFolder(nzbID, entryName),
		byMessageID: buildCacheSegmentMap(nzb),
		deadRanges:  buildDeadOutputRanges(nzb, pending),
		cacheBytes:  cacheBytes,
		progress:    progress,
	}
}

// readCached returns exactly n bytes if [dataStart, dataStart+n) of
// messageID's decoded article body is entirely covered by one cache-mapped
// extracted file's segment, that output range is not part of the overlay's
// current dead/padded set for that file (never trust cache bytes for the
// unknowns being solved for - see buildDeadOutputRanges), and the DFS cache
// actually has those output bytes present right now. ok=false for any
// other reason at all - the caller must fetch from Usenet instead. With
// presence set, a hit returns nil bytes: the range is cached, nothing was
// read.
func (s *cacheSlicedSource) readCached(messageID string, dataStart, n int64) ([]byte, bool) {
	if s == nil || s.reader == nil || n <= 0 {
		return nil, false
	}
	dataEnd := dataStart + n
	for _, m := range s.byMessageID[messageID] {
		if m.fileName == "" || dataStart < m.dataStart || dataEnd > m.dataEnd {
			continue // no mapping for this article, or doesn't fully cover our sub-range
		}
		outStart := m.outputStart + (dataStart - m.dataStart)
		outEnd := outStart + n
		if outputRangeOverlapsAny(s.deadRanges[m.fileName], outStart, outEnd) {
			continue // overlaps a dead/padded range - that's zeros on disk, not real data
		}
		if s.presence != nil {
			if !s.presence.PeekHasCachedRange(s.entryName, m.fileName, outStart, n) {
				continue
			}
			return nil, true
		}
		buf := make([]byte, n)
		if !s.reader.PeekCachedRange(s.entryName, m.fileName, buf, outStart) {
			continue // not (fully) present in the cache right now
		}
		if s.cacheBytes != nil {
			atomic.AddInt64(s.cacheBytes, n)
		}
		s.progress.AddCacheBytes(n)
		return buf, true
	}
	return nil, false
}
