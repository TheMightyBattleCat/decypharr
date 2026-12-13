package server

import (
	"fmt"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
)

// maxRepairWorkers caps repair.workers: each worker probes one entry at a
// time over its own NNTP connections, so a typo such as 100000 would start a
// sweep that opens far more connections than any provider allows.
const maxRepairWorkers = 100

// validateSettings refuses a Settings save whose values their readers cannot
// use, naming the field. Empty strings and zero numbers mean "use the
// default" (the save fills them in afterwards), so they pass. Only the
// fields decypharr parses itself are checked: the rclone block is passed to
// rclone, which has its own size and duration syntax.
func validateSettings(c *config.Config) error {
	if err := validateInterval("refresh_interval", c.RefreshInterval); err != nil {
		return err
	}
	for _, f := range []struct{ name, value string }{
		{"repair.schedule", c.Repair.Schedule},
		{"repair.stop_schedule", c.Repair.StopSchedule},
	} {
		if strings.TrimSpace(f.value) == "" {
			continue
		}
		if _, err := utils.ConvertToClockOrCronJobDef(f.value); err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
	}

	for _, f := range []struct{ name, value string }{
		{"repair.recheck_interval", c.Repair.RecheckInterval},
		{"repair.ffprobe_timeout", c.Repair.FFProbeTimeout},
		{"usenet.processing_timeout", c.Usenet.ProcessingTimeout},
		{"mount.dfs.cache_expiry", c.Mount.DFS.CacheExpiry},
		{"mount.dfs.cache_cleanup_interval", c.Mount.DFS.CacheCleanupInterval},
		{"mount.dfs.daemon_timeout", c.Mount.DFS.DaemonTimeout},
	} {
		if err := validateDuration(f.name, f.value); err != nil {
			return err
		}
	}

	// The share cache reads max_age with time.ParseDuration, which has no day
	// unit, so utils.ParseDuration would pass values it cannot use.
	if v := c.ShareCache.MaxAge; strings.TrimSpace(v) != "" {
		if d, err := time.ParseDuration(v); err != nil || d <= 0 {
			return fmt.Errorf("share_cache.max_age: %q is not a duration above zero, such as 6h or 90m", v)
		}
	}

	// Sizes: zero is allowed where it means "off" or "no limit".
	for _, f := range []struct {
		name, value string
		positive    bool
	}{
		{"min_file_size", c.MinFileSize, false},
		{"max_file_size", c.MaxFileSize, false},
		{"usenet.read_ahead", c.Usenet.ReadAhead, false},
		{"usenet.buffer_memory", c.Usenet.BufferMemory, false},
		{"mount.dfs.disk_cache_size", c.Mount.DFS.DiskCacheSize, false},
		{"mount.dfs.buffer_memory", c.Mount.DFS.BufferMemory, false},
		{"mount.dfs.chunk_size", c.Mount.DFS.ChunkSize, true},
		{"mount.dfs.read_ahead_size", c.Mount.DFS.ReadAheadSize, false},
		{"repair.decode_head_bytes", c.Repair.DecodeHeadBytes, true},
		{"repair.decode_detect_bytes", c.Repair.DecodeDetectBytes, true},
		{"strm.sidecar_max_size", c.Strm.SidecarMaxSize, false},
		{"share_cache.max_size", c.ShareCache.MaxSize, false},
		{"share_cache.chunk_size", c.ShareCache.ChunkSize, false},
		{"share_cache.read_ahead", c.ShareCache.ReadAhead, false},
	} {
		if err := validateSize(f.name, f.value, f.positive); err != nil {
			return err
		}
	}
	if minSize, maxSize := c.GetMinFileSize(), c.GetMaxFileSize(); maxSize > 0 && minSize > maxSize {
		return fmt.Errorf("min_file_size: %q is larger than max_file_size %q", c.MinFileSize, c.MaxFileSize)
	}

	for _, f := range []struct {
		name, value string
		allowed     []string
	}{
		{"default_download_action", string(c.DefaultDownloadAction), []string{
			string(config.DownloadActionSymlink), string(config.DownloadActionDownload), string(config.DownloadActionNone)}},
		{"log_level", strings.ToLower(strings.TrimSpace(c.LogLevel)), logLevels},
		{"log_file_level", strings.ToLower(strings.TrimSpace(c.LogFileLevel)), logLevels},
		{"strm.delivery_mode", c.Strm.DeliveryMode, []string{config.StrmDeliveryProxy, config.StrmDeliveryRedirect}},
		{"repair.source", string(c.Repair.Source), []string{string(config.RepairSourceArr), string(config.RepairSourceManaged)}},
		{"repair.strategy", c.Repair.Strategy, []string{"per_entry", "per_file"}},
		{"mount.type", string(c.Mount.Type), []string{
			string(config.MountTypeRclone), string(config.MountTypeDFS), string(config.MountTypeExternalRclone), string(config.MountTypeNone)}},
	} {
		if err := validateEnum(f.name, f.value, f.allowed); err != nil {
			return err
		}
	}

	// Whole numbers: zero means the default. The repair bounds match the
	// Repair page's own save (handleUpdateRepairConfig).
	for _, f := range []struct {
		name     string
		value    int
		min, max int
	}{
		{"repair.workers", c.Repair.Workers, 0, maxRepairWorkers},
		{"repair.nntp_connection_percent", c.Repair.NNTPConnectionPercent, 0, 100},
		{"repair.verification_connections", c.Repair.VerificationConnections, 0, 500},
		{"usenet.max_connections", c.Usenet.MaxConnections, 0, -1},
		{"usenet.processing_max_connections", c.Usenet.ProcessingMaxConnections, 0, -1},
		{"usenet.availability_sample_percent", c.Usenet.AvailabilitySamplePercent, 0, 100},
		{"usenet.import_availability_sample_percent", c.Usenet.ImportAvailabilitySamplePercent, 0, 100},
	} {
		if f.value < f.min || (f.max >= 0 && f.value > f.max) {
			if f.max < 0 {
				return fmt.Errorf("%s: %d is below %d", f.name, f.value, f.min)
			}
			return fmt.Errorf("%s: %d is outside %d-%d", f.name, f.value, f.min, f.max)
		}
	}
	return nil
}

// logLevels are the names internal/logger's parseLevel knows; any other name
// silently becomes the default level.
var logLevels = []string{"trace", "debug", "info", "warn", "warning", "error"}

// validateInterval checks a value read by utils.ConvertToJobDef: a clock time,
// a cron expression or a duration above zero. ConvertToJobDef accepts "0s"
// and "-1m", but the scheduler then refuses the job.
func validateInterval(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	if d, err := utils.ParseDuration(value); err == nil {
		if d <= 0 {
			return fmt.Errorf("%s: %q is not a duration above zero, such as 30s or 5m", name, value)
		}
		return nil
	}
	if _, err := utils.ConvertToJobDef(value); err != nil {
		return fmt.Errorf("%s: %q is not a duration (30s), a time (12:00) or a cron expression", name, value)
	}
	return nil
}

func validateDuration(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	if d, err := utils.ParseDuration(value); err != nil || d <= 0 {
		return fmt.Errorf("%s: %q is not a duration above zero, such as 10m or 2h", name, value)
	}
	return nil
}

func validateSize(name, value string, positive bool) error {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	n, err := config.ParseSize(value)
	switch {
	case err != nil:
		return fmt.Errorf("%s: %q is not a size, such as 16MB or 2GB", name, value)
	case n < 0:
		return fmt.Errorf("%s: %q is below zero", name, value)
	case positive && n == 0:
		return fmt.Errorf("%s: %q must be above zero", name, value)
	}
	return nil
}

func validateEnum(name, value string, allowed []string) error {
	if value == "" {
		return nil
	}
	for _, a := range allowed {
		if value == a {
			return nil
		}
	}
	return fmt.Errorf("%s: %q is not one of %s", name, value, strings.Join(allowed, ", "))
}
