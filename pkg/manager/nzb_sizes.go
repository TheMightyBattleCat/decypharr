package manager

import (
	"context"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func (m *Manager) fixNZBFileSizes(ctx context.Context) {
	if m.usenet == nil {
		return
	}

	ids, err := m.usenet.NZBStorage().GetAllNZBIDs()
	if err != nil {
		m.logger.Warn().Err(err).Msg("Failed to list NZB IDs for size correction")
		return
	}

	updated := 0
	for _, id := range ids {
		select {
		case <-ctx.Done():
			return
		default:
		}

		nzb, err := m.usenet.GetNZB(id)
		if err != nil || nzb == nil {
			continue
		}

		changed, total, kept := normalizeNZBFileSizes(nzb)
		for _, k := range kept {
			m.logger.Info().Str("nzb_id", nzb.ID).Str("file", k.name).
				Int64("declared", k.declared).Int64("posted_end", k.postedEnd).
				Msg("NZB size correction left a file alone: its articles stop short of the declared size by an article or more")
		}

		wrote := false
		if changed {
			if err := m.usenet.NZBStorage().AddNZB(nzb); err != nil {
				m.logger.Warn().Err(err).Str("nzb_id", nzb.ID).Msg("Failed to update NZB metadata during size correction")
				continue
			}
			wrote = true
		}

		// Compare the entry with the record on every run, so an entry
		// write that failed or was cut off in an earlier run is finished.
		if entry, err := m.storage.Get(nzb.ID); err == nil && entry != nil && entry.Protocol == config.ProtocolNZB {
			changedEntry := false
			names := make(map[string]int, len(nzb.Files))
			for _, nzbFile := range nzb.Files {
				names[nzbFile.Name]++
			}
			for _, nzbFile := range nzb.Files {
				// Same-name records: the entry holds one size for them
				// all, so a comparison would rewrite it on every run.
				if names[nzbFile.Name] > 1 {
					continue
				}
				if file, ok := entry.Files[nzbFile.Name]; ok && file != nil && file.Size != nzbFile.Size {
					file.Size = nzbFile.Size
					changedEntry = true
				}
			}

			if changedEntry || (changed && (entry.Size != total || entry.Bytes != total)) {
				entry.Size = total
				entry.Bytes = total
				// Add usenet placement to update it
				_ = entry.AddUsenetProvider(nzb)
				if err := m.storage.AddOrUpdate(entry); err != nil {
					m.logger.Warn().Err(err).Str("nzb_id", nzb.ID).Msg("Failed to update entry during NZB size correction")
				} else {
					wrote = true
				}
			}
		}

		if wrote {
			updated++
		}
	}

	if updated > 0 {
		m.logger.Info().Int("updated", updated).Msg("Corrected NZB file sizes")
	}
}

// nzbSizeKept is a file whose declared size normalizeNZBFileSizes left
// alone because its articles end short of it by an article or more.
type nzbSizeKept struct {
	name      string
	declared  int64
	postedEnd int64
}

// normalizeNZBFileSizes corrects the legacy over-statement of a file's size
// (a size taken from the encoded article bytes, a little larger than the
// decoded end). The record has no encoded size, so the over-statement is
// recognised by its shape: the declared size is past the last article's end
// by less than that article's length. A file that ends short by an article
// or more is a posting missing its last articles; its declared size is
// kept and the file is returned in kept. An unknown size is always filled.
func normalizeNZBFileSizes(nzb *storage.NZB) (bool, int64, []nzbSizeKept) {
	if nzb == nil {
		return false, 0, nil
	}

	changed := false
	var total int64
	var kept []nzbSizeKept

	for i := range nzb.Files {
		file := &nzb.Files[i]
		streamSize, lastBytes := streamSizeFromSegments(file.Segments)
		switch {
		case streamSize <= 0:
		case file.Size <= 0:
			file.Size = streamSize
			changed = true
		case file.Size > streamSize && file.Size-streamSize < lastBytes:
			file.Size = streamSize
			changed = true
		case file.Size > streamSize:
			kept = append(kept, nzbSizeKept{name: file.Name, declared: file.Size, postedEnd: streamSize})
		}
		total += file.Size
	}

	if nzb.TotalSize != total {
		nzb.TotalSize = total
		changed = true
	}

	return changed, total, kept
}

// streamSizeFromSegments returns the end of the last article (or the sum of
// the article lengths when no offsets are laid out) and that last
// article's length.
func streamSizeFromSegments(segments []storage.NZBSegment) (int64, int64) {
	if len(segments) == 0 {
		return 0, 0
	}

	var maxEnd, maxEndBytes int64
	var sum int64
	for _, seg := range segments {
		if seg.Bytes > 0 {
			sum += seg.Bytes
		}
		if seg.EndOffset+1 > maxEnd {
			maxEnd = seg.EndOffset + 1
			maxEndBytes = seg.Bytes
		}
	}

	if maxEnd > 0 {
		return maxEnd, maxEndBytes
	}
	return sum, segments[len(segments)-1].Bytes
}
