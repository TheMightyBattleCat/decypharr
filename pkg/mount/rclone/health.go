package rclone

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/rclone"
)

// relaunchBackoff is the wait before each relaunch of an exited rcd; the
// last value repeats. It starts again after a healthy check.
var relaunchBackoff = []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute}

// healthFailLimit is the number of consecutive failed checks of a running
// rcd before the mount is redone. One failure can be a hiccup.
const healthFailLimit = 2

// healthStatTimeout bounds the stat of the mount point: a dead FUSE mount
// can hang it.
const healthStatTimeout = 5 * time.Second

// RecoverMount brings the mount back: it relaunches rcd if it has exited,
// otherwise it mounts again through the running rcd.
func (m *Manager) RecoverMount(ctx context.Context) error {
	m.recoverMu.Lock()
	defer m.recoverMu.Unlock()
	return m.recoverLocked(ctx)
}

// recoverLocked runs under recoverMu.
func (m *Manager) recoverLocked(ctx context.Context) error {
	if m.getMountInfo() == nil {
		return fmt.Errorf("no mount info available for recovery")
	}
	m.logger.Warn().Msg("Attempting to recover mount")

	if !m.serverStarted.Load() {
		// rcd has exited: its mounts went with it. Relaunch it after a
		// backoff; the new launch mounts once it answers.
		m.setMountState(false, "rclone RC server exited")
		wait := relaunchBackoff[min(m.relaunches, len(relaunchBackoff)-1)]
		m.relaunches++
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.ctx.Done():
			return m.ctx.Err()
		case <-time.After(wait):
		}
		if m.stopping.Load() || m.ctx.Err() != nil {
			return fmt.Errorf("rclone manager is stopping")
		}
		if err := m.Start(context.Background()); err != nil {
			return fmt.Errorf("failed to relaunch rclone: %w", err)
		}
		m.logger.Info().Msg("Relaunched rclone RC server")
		return nil
	}

	// rcd runs but the mount is gone or broken: mount again through it.
	if m.IsMounted() {
		m.unmount(ctx)
	}
	m.setMountState(false, "Health check failed")
	if err := m.mountWithRetry(ctx, 3); err != nil {
		return fmt.Errorf("failed to remount: %w", err)
	}
	m.logger.Info().Msg("Successfully recovered mount")
	return nil
}

// recoverAfterExit relaunches rcd after it exited on its own. Unlike the
// ticker's check it waits for a check in progress rather than skipping.
func (m *Manager) recoverAfterExit() {
	m.recoverMu.Lock()
	defer m.recoverMu.Unlock()
	if m.stopping.Load() || m.ctx.Err() != nil || m.serverStarted.Load() {
		return
	}
	if err := m.recoverLocked(m.ctx); err != nil {
		m.logger.Error().Err(err).Msg("Failed to recover mount")
	}
}

// MonitorMounts continuously monitors mount health and attempts recovery
func (m *Manager) MonitorMounts(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second) // Check every 30 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			m.logger.Debug().Msg("Mount monitoring stopped")
			return
		case <-ticker.C:
			m.performMountHealthCheck()
		}
	}
}

// performMountHealthCheck checks the mount and recovers it when needed. An
// exited rcd is relaunched at once; a running one must fail healthFailLimit
// checks in a row before the mount is redone. A check that finds a
// recovery already running does nothing.
func (m *Manager) performMountHealthCheck() {
	if !m.recoverMu.TryLock() {
		return
	}
	defer m.recoverMu.Unlock()
	if m.stopping.Load() || m.ctx.Err() != nil {
		return
	}

	if !m.serverStarted.Load() {
		m.logger.Warn().Msg("rclone RC server is not running, relaunching")
		if err := m.recoverLocked(m.ctx); err != nil {
			m.logger.Error().Err(err).Msg("Failed to recover mount")
		}
		return
	}

	err, rcErr := m.checkMountHealth(m.ctx)
	if err == nil && rcErr != nil {
		// rcd did not answer but the mount point still answers: no
		// evidence the mount is gone, so nothing is done or counted.
		m.logger.Warn().Err(rcErr).Msg("Mount health check: rclone RC did not answer, mount point is fine")
		return
	}
	if err != nil {
		m.healthFails++
		if m.healthFails < healthFailLimit {
			m.logger.Warn().Err(err).Int("failures", m.healthFails).Msg("Mount health check failed")
			return
		}
		m.logger.Warn().Err(err).Int("failures", m.healthFails).Msg("Mount health check failed, attempting recovery")
		if err := m.recoverLocked(m.ctx); err != nil {
			m.logger.Error().Err(err).Msg("Failed to recover mount")
			return
		}
		m.healthFails = 0
		return
	}
	m.healthFails = 0
	m.relaunches = 0
}

// checkMountHealth asks rcd which mounts it holds and stats the mount
// point. err is evidence the mount is gone or broken: a list that lacks the
// mount point, or a stat that fails or hangs. rcErr is a listmounts request
// that failed; it, and an answer that cannot be read, prove nothing.
func (m *Manager) checkMountHealth(ctx context.Context) (err, rcErr error) {
	mountPath := config.Get().Mount.MountPath
	if info := m.getMountInfo(); info != nil && info.LocalPath != "" {
		mountPath = info.LocalPath
	}

	var res struct {
		MountPoints *[]struct {
			MountPoint string `json:"MountPoint"`
		} `json:"mountPoints"`
	}
	listCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	if err := m.client.Do(listCtx, rclone.Request{Command: "mount/listmounts"}, &res); err != nil {
		rcErr = fmt.Errorf("mount/listmounts: %w", err)
	} else if res.MountPoints != nil {
		found, named := false, false
		for _, mp := range *res.MountPoints {
			if mp.MountPoint == "" {
				continue
			}
			named = true
			if filepath.Clean(mp.MountPoint) == filepath.Clean(mountPath) {
				found = true
			}
		}
		if !found && (named || len(*res.MountPoints) == 0) {
			cancel()
			return fmt.Errorf("rclone does not list %s as mounted", mountPath), nil
		}
	}
	cancel()

	statErr := make(chan error, 1)
	go func() {
		_, err := os.Stat(mountPath)
		statErr <- err
	}()
	select {
	case err := <-statErr:
		if err != nil {
			return fmt.Errorf("stat mount point: %w", err), rcErr
		}
	case <-time.After(healthStatTimeout):
		return fmt.Errorf("stat mount point %s timed out", mountPath), rcErr
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return nil, rcErr
}
