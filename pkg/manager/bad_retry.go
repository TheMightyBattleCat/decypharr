package manager

import (
	"context"
	"math/rand/v2"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

const (
	// badEntryRetryLimit caps how many Bad torrent entries one daily run
	// tries to re-insert: each is a magnet submit and a status poll.
	badEntryRetryLimit = 20
	// badEntryRetryTime is when the daily retry runs (local time).
	badEntryRetryTime = "05:00"
)

// retryBadEntries gives up to limit torrent entries marked Bad one more
// re-insert, picked at random so a large set is covered over the days. A
// success clears Bad (MoveTorrent saves the entry); a failure leaves it.
// Nothing runs during the post-restore hold. It returns how many entries
// came back.
func (m *Manager) retryBadEntries(ctx context.Context, limit int) int {
	if m == nil || m.fixer == nil || m.storage == nil || limit <= 0 {
		return 0
	}
	if m.PostRestoreHold() {
		m.logger.Info().Msg("Bad entry retry skipped: post-restore hold")
		return 0
	}
	var hashes []string
	_ = m.storage.ForEachMeta(func(meta *storage.EntryMetaInfo) error {
		if meta.Bad && meta.Protocol != string(config.ProtocolNZB) {
			hashes = append(hashes, meta.InfoHash)
		}
		return nil
	})
	if len(hashes) == 0 {
		return 0
	}
	rand.Shuffle(len(hashes), func(i, j int) { hashes[i], hashes[j] = hashes[j], hashes[i] })
	if len(hashes) > limit {
		hashes = hashes[:limit]
	}

	cleared := 0
	for _, infoHash := range hashes {
		if ctx.Err() != nil {
			break
		}
		entry, err := m.GetEntry(infoHash)
		if err != nil || entry == nil || !entry.Bad || !entry.IsTorrent() {
			continue
		}
		// The marks from the attempts that made it Bad would skip every
		// debrid.
		m.fixer.ResetFailureState(infoHash)
		if err := m.ReinsertEntry(ctx, entry); err != nil {
			m.logger.Debug().Err(err).Str("entry", entry.Name).Msg("Bad entry retry: re-insert failed, still bad")
			continue
		}
		cleared++
		m.logger.Info().Str("entry", entry.Name).Msg("Bad entry retry: re-inserted, no longer bad")
	}
	if cleared > 0 {
		m.InvalidateEntryCache()
		if err := m.RefreshMount(); err != nil {
			m.logger.Error().Err(err).Msg("Mount refresh failed")
		}
	}
	m.logger.Info().Int("tried", len(hashes)).Int("cleared", cleared).Msg("Bad entry retry finished")
	return cleared
}
