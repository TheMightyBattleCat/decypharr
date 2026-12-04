package config

import (
	"slices"

	json "github.com/bytedance/sonic"
)

// NotificationEvent defines the type of notification event
type NotificationEvent string

const (
	EventDownloadComplete NotificationEvent = "download_complete"
	EventDownloadFailed   NotificationEvent = "download_failed"
	EventRepairPending    NotificationEvent = "repair_pending"
	EventRepairComplete   NotificationEvent = "repair_complete"
	EventRepairFailed     NotificationEvent = "repair_failed"
	EventRepairCancelled  NotificationEvent = "repair_cancelled"

	// EventPar2RepairComplete and EventPar2RepairFailed cover one PAR2
	// repair pass (pkg/manager.Par2Repair.runJob) - distinct from
	// EventRepairComplete/EventRepairFailed, which are the repair SWEEP's
	// (many-entries) pass/fail events.
	EventPar2RepairComplete NotificationEvent = "par2_repair_complete"
	EventPar2RepairFailed   NotificationEvent = "par2_repair_failed"

	// EventOverlayFileFailed fires when a file's overlay verdict freshly
	// transitions to failed (see pkg/usenet/overlay.Decide) - i.e. its
	// damage exceeded the padding caps, or it isn't a paddable container,
	// and it now needs a re-grab.
	EventOverlayFileFailed NotificationEvent = "overlay_file_failed"

	// EventPrecacheReady fires once a Sonarr next-episode pre-cache pass
	// finishes (see pkg/manager.Precache) - "next episode cached, clean" or
	// "next episode cached, N segments repaired ahead of time".
	EventPrecacheReady NotificationEvent = "precache_ready"

	// Backup events (see pkg/backup): a run failed; a job has had no
	// success for its threshold; the Arr cross-check found library files
	// with no symlink; the live link count fell sharply since the last check.
	EventBackupFailed       NotificationEvent = "backup_failed"
	EventBackupStale        NotificationEvent = "backup_stale"
	EventBackupLinksMissing NotificationEvent = "backup_links_missing"
	EventLinksDropped       NotificationEvent = "links_dropped"
)

// NotificationEventInfo describes one event for the settings page.
type NotificationEventInfo struct {
	Event NotificationEvent `json:"event"`
	Label string            `json:"label"`
	Group string            `json:"group"`
}

// NotificationEventList is every event that is sent, in page order; the
// settings page draws one checkbox from each. A new event constant belongs
// here. EventRepairPending is left out: nothing sends it.
var NotificationEventList = []NotificationEventInfo{
	{EventDownloadComplete, "Download Complete", "Downloads"},
	{EventDownloadFailed, "Download Failed", "Downloads"},
	{EventRepairComplete, "Repair Complete", "Repair sweep"},
	{EventRepairFailed, "Repair Failed", "Repair sweep"},
	{EventRepairCancelled, "Repair Cancelled", "Repair sweep"},
	{EventPar2RepairComplete, "PAR2 Repair Complete", "PAR2 and overlay"},
	{EventPar2RepairFailed, "PAR2 Repair Failed", "PAR2 and overlay"},
	{EventOverlayFileFailed, "File Needs Re-grab", "PAR2 and overlay"},
	{EventPrecacheReady, "Next Episode Pre-cached", "Pre-cache"},
	{EventBackupFailed, "Backup Failed", "Backups and links"},
	{EventBackupStale, "Backup Stale", "Backups and links"},
	{EventBackupLinksMissing, "Library Links Missing", "Backups and links"},
	{EventLinksDropped, "Link Count Dropped", "Backups and links"},
}

// Notifications holds all notification configuration
type Notifications struct {
	// Enabled controls whether notifications are globally enabled
	Enabled bool `json:"enabled,omitempty"`

	// WebhookURL is the Discord webhook URL for sending notifications
	WebhookURL string `json:"webhook_url,omitempty"`

	// CallbackURL is an HTTP endpoint for status callbacks
	CallbackURL string `json:"callback_url,omitempty"`

	// Events is a list of enabled notification events
	// If empty, all events are enabled
	Events []NotificationEvent `json:"events,omitempty"`
}

func (n Notifications) hasURL() bool {
	return n.WebhookURL != "" || n.CallbackURL != ""
}

// MarshalJSON writes "enabled": false when a URL is set, as a missing key
// there loads as enabled. With no URL, false is left out, so a URL added to
// the file by hand later still turns notifications on.
func (n Notifications) MarshalJSON() ([]byte, error) {
	type plain Notifications
	out := struct {
		Enabled *bool `json:"enabled,omitempty"`
		plain
	}{plain: plain(n)}
	if n.Enabled || n.hasURL() {
		out.Enabled = &n.Enabled
	}
	return json.Marshal(out)
}

// IsEventEnabled checks if a specific event is enabled for notifications
func (n *Notifications) IsEventEnabled(event NotificationEvent) bool {
	if !n.Enabled {
		return false
	}
	// If no events specified, all events are enabled
	if len(n.Events) == 0 {
		return true
	}
	return slices.Contains(n.Events, event)
}
