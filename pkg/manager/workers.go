package manager

import (
	"context"
	"strings"

	"github.com/go-co-op/gocron/v2"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// runInitialCalls performs any initial calls of worker functions
// for example, call the processQueuedEntries function once
func (m *Manager) runInitialCalls(ctx context.Context) {
	go m.refreshDownloadLinks(ctx)
	m.startDownloadTask(m.processQueuedEntries)
	go m.syncAccounts()
}

// ownsDownload reports whether downloadID (an Arr queue item's downloadId)
// is one of decypharr's downloads: an entry or a queued download with that
// NZB ID or torrent hash. The Arr may report a torrent hash in upper case,
// so the lower-case form is tried too. An unreadable store answers false.
func (m *Manager) ownsDownload(downloadID string) bool {
	id := strings.TrimSpace(downloadID)
	if id == "" || m.storage == nil {
		return false
	}
	for _, key := range []string{id, strings.ToLower(id)} {
		if ok, err := m.storage.Exists(key); err == nil && ok {
			return true
		}
	}
	_, err := m.storage.GetQueued(id)
	return err == nil
}

func (m *Manager) syncAccounts() {
	// Sync accounts for all debrids
	m.clients.Range(func(debridName string, debridClient debrid.Client) bool {
		if debridClient == nil {
			return true
		}
		debridClient.SyncAccounts()
		return true
	})
}

func (m *Manager) refreshDownloadLinks(ctx context.Context) {
	// Refresh download links for all debrids
	m.clients.Range(func(debridName string, debridClient debrid.Client) bool {
		if debridClient == nil {
			return true
		}
		m.refreshDebridDownloadLinks(ctx, debridName, debridClient)
		return true
	})
}

// defaultQueueProcessorInterval is the refresh_interval default (config.go).
const defaultQueueProcessorInterval = "30s"

// queueProcessorInterval returns the interval the queue-processing job runs
// on: the configured one when the scheduler can use it (a duration above
// zero, a clock time or a cron expression), otherwise the default with ok
// false. Without the fallback a value such as "30" or "0s" left queued
// downloads with no job to retry them.
func queueProcessorInterval(configured string) (interval string, ok bool) {
	if strings.TrimSpace(configured) == "" {
		return defaultQueueProcessorInterval, true
	}
	if d, err := utils.ParseDuration(configured); err == nil {
		if d > 0 {
			return configured, true
		}
		return defaultQueueProcessorInterval, false
	}
	if _, err := utils.ConvertToJobDef(configured); err == nil {
		return configured, true
	}
	return defaultQueueProcessorInterval, false
}

func (m *Manager) addQueueProcessorJob(ctx context.Context) error {
	// This function is responsible for starting queue processing scheduled tasks

	interval, ok := queueProcessorInterval(m.config.RefreshInterval)
	if !ok {
		m.logger.Warn().Str("refresh_interval", m.config.RefreshInterval).Str("using", interval).
			Msg("refresh_interval is not a duration above zero, a time or a cron expression; using the default")
	}
	if jd, err := utils.ConvertToJobDef(interval); err != nil {
		m.logger.Error().Err(err).Msg("Failed to convert queue processing interval to job definition")
	} else {
		// Schedule the job
		if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
			m.processQueuedEntries()
		}), gocron.WithContext(ctx)); err != nil {
			m.logger.Error().Err(err).Msg("Failed to create slots tracking job")
		} else {
			m.logger.Debug().Msgf("Queue processing job scheduled for every %s", interval)
		}
	}

	if m.queue.RemovesStalled() {
		// Stalled torrents removal job
		if jd, err := utils.ConvertToJobDef("1m"); err != nil {
			m.logger.Error().Err(err).Msg("Failed to convert remove stalled torrents interval to job definition")
		} else {
			// Schedule the job
			if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
				err := m.queue.DeleteStalled(m.queueRestored.Load(), func(infoHash string) bool {
					return m.jobQueue.FindJob(infoHash) != nil
				}, func(t *storage.Entry) {
					_ = m.RemoveFromProvider(t.GetActiveProvider())
				})
				if err != nil {
					m.logger.Error().Err(err).Msg("Failed to process remove stalled torrents")
				}
			}), gocron.WithContext(ctx)); err != nil {
				m.logger.Error().Err(err).Msg("Failed to create remove stalled torrents job")
			} else {
				m.logger.Debug().Msgf("Remove stalled torrents job scheduled for every %s", "1m")
			}
		}
	}

	// NZB refresh job for pending archives (every 5 minutes)
	if m.usenet != nil {
		if jd, err := utils.ConvertToJobDef("10m"); err != nil {
			m.logger.Error().Err(err).Msg("Failed to convert NZB refresh interval to job definition")
		} else {
			if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
				if err := m.syncNZBs(ctx); err != nil {
					m.logger.Error().Err(err).Msg("Failed to refresh NZBs")
				}
			}), gocron.WithContext(ctx), gocron.WithName("nzb-refresh")); err != nil {
				m.logger.Error().Err(err).Msg("Failed to create NZB refresh job")
			} else {
				m.logger.Debug().Msg("NZB refresh job scheduled for every 5m")
			}
		}
	}
	return nil
}

func (m *Manager) StartWorker(ctx context.Context) error {
	// Stop any existing jobs before starting new ones
	m.scheduler.RemoveByTags("decypharr")

	// Call the initial calls
	m.runInitialCalls(ctx)

	if err := m.addQueueProcessorJob(ctx); err != nil {
		return err
	}
	// Schedule per-debrid refresh jobs
	m.clients.Range(func(debridName string, debridClient debrid.Client) bool {
		if debridClient == nil {
			return true
		}

		debridConfig := debridClient.Config()

		// Schedule download link refresh job for this debrid
		if jd, err := utils.ConvertToJobDef(debridConfig.DownloadLinksRefreshInterval); err != nil {
			m.logger.Error().Err(err).Str("debrid", debridName).Msg("Failed to convert download link refresh interval to job definition")
		} else {
			jobName := debridName + "-download-links"
			if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
				m.refreshDebridDownloadLinks(ctx, debridName, debridClient)
			}), gocron.WithContext(ctx), gocron.WithName(jobName)); err != nil {
				m.logger.Error().Err(err).Str("debrid", debridName).Msg("Failed to create download link refresh job")
			} else {
				m.logger.Debug().Str("debrid", debridName).Msgf("Download link refresh job scheduled for every %s", debridConfig.DownloadLinksRefreshInterval)
			}
		}

		// Schedule torrent refresh job for this debrid
		if jd, err := utils.ConvertToJobDef(debridConfig.TorrentsRefreshInterval); err != nil {
			m.logger.Error().Err(err).Str("debrid", debridName).Msg("Failed to convert torrent refresh interval to job definition")
		} else {
			jobName := debridName + "-torrents"
			if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
				if err := m.refreshTorrents(ctx, debridName, debridClient); err != nil {
					m.logger.Error().Err(err).Str("debrid", debridName).Msg("Torrent refresh failed")
				}
				m.InvalidateEntryCache()
				if err := m.RefreshMount(); err != nil {
					m.logger.Error().Err(err).Msg("Mount refresh failed")
				}
			}), gocron.WithContext(ctx), gocron.WithName(jobName)); err != nil {
				m.logger.Error().Err(err).Str("debrid", debridName).Msg("Failed to create torrent refresh job")
			} else {
				m.logger.Debug().Str("debrid", debridName).Msgf("Torrent refresh job scheduled for every %s", debridConfig.TorrentsRefreshInterval)
			}
		}

		// Schedule account syncTorrents job for this debrid
		if jd, err := utils.ConvertToJobDef(config.DefaultAccountSyncInterval); err != nil {
			m.logger.Error().Err(err).Str("debrid", debridName).Msg("Failed to convert account syncTorrents interval to job definition")
		} else {
			jobName := debridName + "-account-syncTorrents"
			if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
				debridClient.SyncAccounts()
			}), gocron.WithContext(ctx), gocron.WithName(jobName)); err != nil {
				m.logger.Error().Err(err).Str("debrid", debridName).Msg("Failed to create account syncTorrents job")
			} else {
				m.logger.Debug().Str("debrid", debridName).Msgf("Account syncTorrents job scheduled for every %s", config.DefaultAccountSyncInterval)
			}
		}

		return true
	})

	// Schedule the reset invalid links job
	// This job will run every at 00:00 CET
	// and reset the invalid links in the cache
	if jd, err := utils.ConvertToJobDef("00:00"); err != nil {
		m.logger.Error().Err(err).Msg("Failed to convert link reset interval to job definition")
	} else {
		// Schedule the job
		if _, err := m.cetScheduler.NewJob(jd, gocron.NewTask(func() {
			// Reset link cache at midnight CET
			m.linkService.Clear()
			m.logger.Debug().Msg("Cleared link service cache")
		}), gocron.WithContext(ctx)); err != nil {
			m.logger.Error().Err(err).Msg("Failed to create link reset job")
		} else {
			m.logger.Debug().Msgf("Link reset job scheduled for every midnight, CET")
		}
	}

	// Daily retry of torrent entries marked Bad (all their re-inserts
	// failed): a debrid may have the torrent cached again.
	if m.fixer != nil {
		if jd, err := utils.ConvertToJobDef(badEntryRetryTime); err != nil {
			m.logger.Error().Err(err).Msg("Failed to convert bad entry retry time to job definition")
		} else if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
			m.retryBadEntries(ctx, badEntryRetryLimit)
		}), gocron.WithContext(ctx), gocron.WithName("bad-entry-retry")); err != nil {
			m.logger.Error().Err(err).Msg("Failed to create bad entry retry job")
		} else {
			m.logger.Debug().Msgf("Bad entry retry job scheduled daily at %s", badEntryRetryTime)
		}
	}

	// Arr monitoring job
	if jd, err := utils.ConvertToJobDef("10s"); err != nil {
		m.logger.Error().Err(err).Msg("Failed to convert arr monitoring interval to job definition")
	} else {
		// Schedule the job
		if _, err := m.scheduler.NewJob(jd, gocron.NewTask(func() {
			// Clean up the Arr queues, acting only on decypharr's own downloads
			m.arr.Monitor(m.ownsDownload)
		}), gocron.WithContext(ctx)); err != nil {
			m.logger.Error().Err(err).Msg("Failed to create arr monitoring job")
		} else {
			m.logger.Debug().Msgf("Arr monitoring job scheduled for every %s", "10s")
		}
	}

	// Register the health checker sweep with the scheduler if enabled.
	if m.repair != nil {
		if err := m.repair.Start(ctx); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to start repair service")
		}
	}

	// Start the PAR2 repair worker. Always started (it's a no-op consumer
	// otherwise): whether it does anything is gated live per-job by
	// config.Repair.Par2RepairEnabled, not by whether it was started.
	if m.par2Repair != nil {
		m.par2Repair.Start(ctx)
	}

	// Start the precache playback-progress poll loop. Always started (it's a
	// no-op consumer otherwise): whether it does anything is gated live per-
	// tick by config.Plex/config.Repair, not by whether it was started.
	if m.precache != nil {
		m.precache.Start(ctx)
	}

	// Start the Plex stale-version reaper worker. Like precache it is always
	// started; config.Plex.ReapMode gates it live per tick.
	if m.plexReaper != nil {
		m.plexReaper.Start(ctx)
	}

	// Register each Arr's scheduled wanted search. A bad schedule only skips
	// that Arr's job; settings saves reject one before it gets here.
	if m.wantedSearch != nil {
		if err := m.wantedSearch.Start(ctx); err != nil {
			m.logger.Warn().Err(err).Msg("Some wanted searches were not scheduled")
		}
	}

	// Register the backup jobs and the settings watcher that reschedules
	// them after a save.
	if m.backupSvc != nil {
		if err := m.backupSvc.Start(ctx); err != nil {
			m.logger.Warn().Err(err).Msg("Some backup jobs were not scheduled")
		}
	}

	// Start the scheduler
	m.scheduler.Start()
	m.cetScheduler.Start()
	return nil
}
