package config

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"encoding/hex"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	json "github.com/bytedance/sonic"
)

type (
	WebDavFolderNaming string
	MountType          string
	DownloadAction     string
	Protocol           string
)

const (
	ProtocolTorrent Protocol = "torrent"
	ProtocolNZB     Protocol = "nzb"
	ProtocolAll     Protocol = ""
)

const (
	MountTypeRclone         MountType = "rclone"
	MountTypeDFS            MountType = "dfs"
	MountTypeExternalRclone MountType = "external_rclone"
	MountTypeNone           MountType = "none"
)

const (
	DownloadActionSymlink  DownloadAction = "symlink"
	DownloadActionDownload DownloadAction = "download"
	DownloadActionNone     DownloadAction = "none"
)

const (
	WebDavUseFileName          WebDavFolderNaming = "filename"
	WebDavUseOriginalName      WebDavFolderNaming = "original"
	WebDavUseFileNameNoExt     WebDavFolderNaming = "filename_no_ext"
	WebDavUseOriginalNameNoExt WebDavFolderNaming = "original_no_ext"
	WebdavUseHash              WebDavFolderNaming = "infohash"
)

// QBitTorrent is deprecated. Use Manager instead.
// Kept for backward compatibility with existing configs.
type QBitTorrent struct {
	DownloadFolder      string   `json:"download_folder,omitempty"`
	Categories          []string `json:"categories,omitempty"`
	RefreshInterval     int      `json:"refresh_interval,omitempty"`
	SkipPreCache        bool     `json:"skip_pre_cache,omitempty"`
	AlwaysRmTrackerUrls bool     `json:"always_rm_tracker_urls,omitempty"`
}

func (q QBitTorrent) IsZero() bool {
	return q.DownloadFolder == "" && len(q.Categories) == 0 && q.RefreshInterval == 0 && !q.SkipPreCache && !q.AlwaysRmTrackerUrls
}

type Arr struct {
	Name             string `json:"name,omitempty"`
	Host             string `json:"host,omitempty"`
	Token            string `json:"token,omitempty"`
	SkipRepair       bool   `json:"skip_repair,omitempty"`
	DownloadUncached *bool  `json:"download_uncached,omitempty"`
	SelectedDebrid   string `json:"selected_debrid,omitempty"`
	Source           string `json:"source,omitempty"` // The source of the arr, e.g. "auto", "config", "". Auto means it was automatically detected from the arr
	// TLSSkipVerify accepts any certificate from this Arr. Off by default;
	// only for an Arr behind a self-signed certificate.
	TLSSkipVerify bool `json:"tls_skip_verify,omitempty"`
	// WantedSearch schedules the Arr's own "search all missing" - see
	// ArrWantedSearch. Read from the live config when the job fires, not
	// from pkg/arr, so a download-client handshake can't drop it.
	WantedSearch ArrWantedSearch `json:"wanted_search,omitzero"`
}

func (a Arr) IsZero() bool {
	return a.Name == "" && a.Host == "" && a.Token == "" && !a.SkipRepair && a.DownloadUncached == nil && a.SelectedDebrid == "" && a.Source == "" && !a.TLSSkipVerify && a.WantedSearch == (ArrWantedSearch{})
}

// ArrWantedSearch asks a Sonarr/Radarr to search for every monitored item it
// is missing (its Wanted -> Missing -> Search All) on Schedule. Arrs listed
// more than once with the same API key get one search per firing - see
// pkg/manager.WantedSearch.
type ArrWantedSearch struct {
	Enabled bool `json:"enabled,omitempty"`
	// Schedule is a clock time ("12:00") or a cron expression ("0 3 * * *"),
	// in the server's time zone. Intervals are refused: see
	// utils.ConvertToClockOrCronJobDef.
	Schedule string `json:"schedule,omitempty"`
}

// QueueCleanup is the global policy that drives CleanupQueue. It maps
// Sonarr/Radarr queue warnings/errors to an action.
type QueueCleanup struct {
	Rules []QueueCleanupRule `json:"rules,omitempty"`
}

// QueueCleanupRule maps a queue issue to a cleanup action.
//
// Catalog rules carry a non-empty ID whose match semantics are hardcoded in the
// arr package (keyed by ID) — for these the user only customizes Action, and
// Match is informational/display only. Custom rules have an empty ID and match
// Match as a case-insensitive substring of the queue item's statusMessages text.
type QueueCleanupRule struct {
	ID     string `json:"id,omitempty"`     // catalog key; "" = user custom rule
	Match  string `json:"match,omitempty"`  // custom: substring; catalog: display text
	Action string `json:"action,omitempty"` // "" (ignore) | "import" | "blacklist" | "blacklist_research"
}

// DefaultQueueCleanupRules returns the built-in catalog of known Servarr queue
// issues with sensible default actions. The order is significant: resolution is
// first-match-wins, so more specific entries should precede broader ones.
func DefaultQueueCleanupRules() []QueueCleanupRule {
	return []QueueCleanupRule{
		{ID: "failed_download", Match: "Failed download", Action: "blacklist_research"},
		{ID: "title_mismatch", Match: "Title mismatch; automatic import is not possible", Action: "import"},
		{ID: "matched_by_id", Match: "Matched to series/movie by ID", Action: "import"},
		{ID: "unable_to_parse", Match: "Unable to parse download", Action: "blacklist_research"},
		{ID: "no_eligible_files", Match: "No files found are eligible for import", Action: "blacklist_research"},
		{ID: "episodes_missing", Match: "Episodes not imported or missing from the release", Action: "blacklist_research"},
		{ID: "file_empty", Match: "Downloaded file is empty", Action: "blacklist_research"},
		{ID: "invalid_local_path", Match: "Not a valid local path (remote path mapping)", Action: ""},
		{ID: "not_grabbed", Match: "Not grabbed by the arr / no category", Action: ""},
	}
}

// mergeQueueCleanupRules reconciles a stored rule set with the current catalog.
// An empty set is seeded with the defaults. Otherwise the user's action choices
// for existing catalog IDs and all custom rules are preserved, while any catalog
// entries the user has never seen (e.g. added in a newer release) are appended
// with their default action. Catalog display text is refreshed from the catalog.
func mergeQueueCleanupRules(rules []QueueCleanupRule) []QueueCleanupRule {
	defaults := DefaultQueueCleanupRules()
	if len(rules) == 0 {
		return defaults
	}

	stored := make(map[string]QueueCleanupRule, len(rules))
	out := make([]QueueCleanupRule, 0, len(rules)+len(defaults))
	for _, r := range rules {
		if r.ID == "" {
			// Custom rule: keep as-is (drop empties defensively).
			if strings.TrimSpace(r.Match) != "" {
				out = append(out, r)
			}
			continue
		}
		stored[r.ID] = r
	}

	// Emit the catalog in canonical order, preserving stored actions.
	for _, d := range defaults {
		if s, ok := stored[d.ID]; ok {
			d.Action = s.Action
		}
		out = append(out, d)
	}

	// out currently holds [customs..., catalog...]; reorder so catalog rules
	// come first. First-match-wins then favors the specific known issues over
	// broad user substrings.
	catalogFirst := make([]QueueCleanupRule, 0, len(out))
	for _, r := range out {
		if r.ID != "" {
			catalogFirst = append(catalogFirst, r)
		}
	}
	for _, r := range out {
		if r.ID == "" {
			catalogFirst = append(catalogFirst, r)
		}
	}
	return catalogFirst
}

type CustomFolders struct {
	Filters map[string]string `json:"filters,omitempty"`
}

// VirtualFolder is the canonical, ordered representation of a filtered library
// view. CustomFolders above is kept only so older config.json files can be
// migrated without user intervention.
type VirtualFolder struct {
	Name       string                   `json:"name"`
	Match      VirtualFolderMatch       `json:"match,omitempty"`
	IncludeBad bool                     `json:"include_bad,omitempty"`
	Conditions []VirtualFolderCondition `json:"conditions,omitempty"`
}

type VirtualFolderMatch string

const (
	VirtualFolderMatchAll VirtualFolderMatch = "all"
	VirtualFolderMatchAny VirtualFolderMatch = "any"
)

type VirtualFolderCondition struct {
	Field         string `json:"field"`
	Operator      string `json:"operator"`
	Value         string `json:"value"`
	CaseSensitive bool   `json:"case_sensitive,omitempty"`
}

type Auth struct {
	// SessionVersion changes on every save of the credentials. A browser
	// session remembers the version it logged in under, and stops working once
	// the credentials change.
	SessionVersion string `json:"session_version,omitempty"`
	Username       string `json:"username,omitempty"`
	Password       string `json:"password,omitempty"`
	APIToken       string `json:"api_token,omitempty"`
}

// RepairSource selects where the health checker enumerates entries from.
type RepairSource string

const (
	RepairSourceArr     RepairSource = "arr"
	RepairSourceManaged RepairSource = "managed"
)

// Par2RepairMode selects when the PAR2 repair worker is auto-enqueued (the
// reader padding a segment, or the repair sweep finding one) versus only
// ever run by an explicit GUI action. See RepairConfig.Par2RepairMode.
type Par2RepairMode string

const (
	// Par2RepairModeAutoAll queues a PAR2 pass for every degraded file, same
	// as this feature's original (non-configurable) behavior. Default.
	Par2RepairModeAutoAll Par2RepairMode = "auto_all"
	// Par2RepairModeAutoThreshold only auto-queues once a file's dead
	// (non-patched) segment count reaches Par2RepairMinSegments - damage
	// below that is left padded rather than spending provider bandwidth on
	// a PAR2 pass.
	Par2RepairModeAutoThreshold Par2RepairMode = "auto_threshold"
	// Par2RepairModeManual never auto-queues; a PAR2 pass only ever runs
	// from an explicit GUI "repair now" action.
	Par2RepairModeManual Par2RepairMode = "manual"
)

// Padding-cap defaults and clamp ranges. The 0.10 byte-ratio ceiling is
// deliberate: above it, padding starts masking genuinely-broken files
// instead of smoothing over a few missing articles - see
// RepairConfig.PadMaxByteRatio.
const (
	defaultPadMaxRunSegments   = 4
	minPadMaxRunSegments       = 1
	maxPadMaxRunSegments       = 16
	defaultPadMaxTotalSegments = 64
	minPadMaxTotalSegments     = 1
	maxPadMaxTotalSegments     = 512
	defaultPadMaxByteRatio     = 0.02
	minPadMaxByteRatio         = 0.001
	maxPadMaxByteRatio         = 0.10
	defaultPar2RepairMinSegs   = 1
)

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clampFloat(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// RepairConfig is the single, global configuration for the health checker.
// When Enabled is true, a recurring sweep runs on Schedule and visits only
// entries that are unhealthy, dirty, or older than RecheckInterval.
type RepairConfig struct {
	Enabled  bool         `json:"enabled,omitempty"`
	Source   RepairSource `json:"source,omitempty"`
	Schedule string       `json:"schedule,omitempty"`
	Workers  int          `json:"workers,omitempty"`
	// CleanupSuperseded, when true, also DELETES a broken entry from decypharr (not just from the
	// broken list) once no Sonarr/Radarr references any of its files anymore - i.e. the library
	// has already replaced it with a working copy. Off by default: clearing the broken list is
	// always done, but removing the underlying entry is opt-in.
	CleanupSuperseded     bool `json:"cleanup_superseded,omitempty"`
	NNTPConnectionPercent int  `json:"nntp_connection_percent,omitempty"`
	// DecodeDetectBytes and DecodeHeadBytes bound the decode check on files
	// with no usable container index (Matroska without Cues - most
	// VC-1/MPEG-2 REMUXes and a few AVC ones). ffmpeg cannot map a timestamp
	// to a byte offset in those, so every sampling window reads forward from
	// the previous one and the probe degenerates into a full-file read.
	//
	// DecodeDetectBytes places the seek-detect probe's second window where an
	// unseekable file would have to read this many bytes to reach it, and the
	// probe is cut at half that: reaching the window before the cut means the
	// file seeks. DecodeHeadBytes is how much of an unseekable file is decoded
	// instead, from offset 0, stamped as partial coverage. Both are byte
	// budgets the read path enforces, not timeouts.
	//
	// Defaults 2GB / 3GB. Files at or under DecodeHeadBytes skip detection.
	DecodeDetectBytes string `json:"decode_detect_bytes,omitempty"`
	DecodeHeadBytes   string `json:"decode_head_bytes,omitempty"`

	// VerificationConnections is the max concurrent NNTP fetches an ffprobe
	// verification read (import gate / sweep decode check) may drive through
	// its background prefetch. Verification reads disable padding, so they
	// cannot use the shared background prefetch workers (which would pad a
	// dead read-ahead article); this is their own connection budget instead.
	// Default 32. The per-stream reader semaphore is widened to this value,
	// so a normal playback read of the same file may also use the headroom.
	VerificationConnections int      `json:"verification_connections,omitempty"`
	Strategy                string   `json:"strategy,omitempty"`
	RecheckInterval         string   `json:"recheck_interval,omitempty"`
	Arrs                    []string `json:"arrs,omitempty"`
	AutoRepair              bool     `json:"auto_repair,omitempty"`

	// RepairOnPlaybackFailure, when true, escalates a streaming read that fails with a
	// permanent NNTP article-not-found (430) into an immediate delete + re-search for the
	// played file. Requires Enabled and AutoRepair to also be set. Fires for playback
	// reads through the DFS mount and WebDAV. A release with PAR2 gets a PAR2 pass
	// first, and gets it with this off too (par2_repair_mode decides). When false,
	// nothing found during playback deletes or re-grabs a file: a PAR2 pass a
	// viewer's read started that ends terminal leaves the file padded for the
	// sweep, PAR2 release or not.
	RepairOnPlaybackFailure bool `json:"repair_on_playback_failure,omitempty"`
	SkipNZBRepair           bool `json:"skip_nzb_repair,omitempty"`

	// StopSchedule, when set, stops an in-progress repair sweep at this time/interval
	// (same formats as Schedule: clock time, cron expression, or duration).
	// A repair sweep still running when StopSchedule fires is cancelled before it
	// finishes enumerating/probing every candidate. Empty disables the stop
	// schedule entirely - the repair sweep always runs to completion. When a stop
	// fires mid-repair-sweep, AutoRepair decides what happens to whatever was
	// already found broken: repaired if true, left alone if false.
	StopSchedule string `json:"stop_schedule,omitempty"`

	// FFProbeCheck, when true, additionally validates each file the repair sweep's STAT probe called
	// healthy by running ffprobe against the local WebDAV endpoint. Catches files whose article
	// headers still exist but whose assembled stream is unplayable: purged bodies, mis-assembled
	// containers with bogus durations, and files with no decodable video/audio streams. Requires
	// the ffprobe binary on PATH (or FFProbePath) and WebDAV enabled. Default off - it reads real
	// bytes per file, so repair sweeps take longer and use provider bandwidth. Usenet files only:
	// a torrent gets the debrid link check alone.
	FFProbeCheck bool `json:"ffprobe_check,omitempty"`
	// FFProbeTimeout bounds a single ffprobe invocation (e.g. "90s"). Default 90s.
	FFProbeTimeout string `json:"ffprobe_timeout,omitempty"`
	// FFProbePath overrides the ffprobe binary location. Default: find "ffprobe" on PATH.
	FFProbePath string `json:"ffprobe_path,omitempty"`
	// FFProbeOnImport, when true, validates each newly imported Usenet download with ffprobe (same
	// checks as FFProbeCheck, minus the runtime comparison; torrents are not probed, as the debrid
	// service has already hash-checked them) BEFORE it is reported complete to
	// Sonarr/Radarr. A file that fails twice is rejected, so the Arr blocklists the release and
	// grabs another - corrupt downloads never enter the library. Adds seconds and real reads per
	// import; requires the ffprobe binary and WebDAV. Default off.
	FFProbeOnImport bool `json:"ffprobe_on_import,omitempty"`

	// FFProbeDecodeCheck, when true, includes the expensive frame-level decode
	// verification (decodeWindows) during repair sweeps. When false, sweeps
	// still run metadata/duration checks but skip the bandwidth-heavy decode
	// probe (~15 seek windows over WebDAV per file). Import-time checks are
	// unaffected by this setting. Defaults to true when not explicitly set.
	FFProbeDecodeCheck *bool `json:"ffprobe_decode_check,omitempty"`

	// DecodeVerifyTTL bounds how long a passed decode verification
	// (EntryHealth.DecodeVerifiedAt) is trusted before probeEntry re-runs the
	// decode windows even though the entry's content fingerprint hasn't
	// changed. Without this, an entry that verified clean once never gets a
	// deep decode re-check again as long as its file set is unchanged - so
	// mid-file rot from expired articles or dropped retention, which leaves
	// the container header and STAT sample intact, goes undetected forever
	// after the first pass. Duration string (e.g. "720h"); empty defaults to
	// 30 days.
	DecodeVerifyTTL string `json:"decode_verify_ttl,omitempty"`

	// ImportAvailabilityCheck, when true, samples a newly-downloaded NZB file's segments
	// (via the same BatchStat primitive the repair sweep uses) BEFORE it is reported
	// complete to Sonarr/Radarr, and now reads back UNPADDED (see
	// usenet.ContextForVerificationRead) so a confirmed-dead segment can't be papered
	// over by the very padding that makes the file playable. Any confirmed-missing
	// segment queues a PAR2 repair (when enabled) or blocklists + re-searches the grab -
	// never imports the file broken. Defaults true when unset (same convention as
	// PlaybackPadding/Par2Repair): a broken import is never desirable, so this check is
	// on by default rather than opt-in like FFProbeOnImport.
	ImportAvailabilityCheck *bool `json:"import_availability_check,omitempty"`

	// PlaybackPadding, when enabled, serves zero-filled data for a Usenet segment
	// confirmed missing (430 across every provider) instead of stalling/killing
	// playback, bounded by a strict per-file cap - see pkg/usenet/overlay. Also
	// gates patch-serving (PAR2-repaired bytes), since both share the same
	// reader hook. Off entirely (both this and Par2Repair false) is
	// byte-identical to pre-overlay behavior. *bool so an existing config.json
	// predating this field (nil, "unset") defaults to true on load - same
	// pattern as Mount.Rclone.AsyncRead - while an explicit false is never
	// silently flipped back.
	PlaybackPadding *bool `json:"playback_padding,omitempty"`

	// Par2Repair, when enabled, lets the background repair worker reconstruct
	// confirmed-dead segments' true bytes from PAR2 recovery data instead of
	// falling straight to the legacy re-grab. Defaults true when unset, same
	// convention as PlaybackPadding.
	Par2Repair *bool `json:"par2_repair,omitempty"`

	// Par2RepairOnSweep, when enabled, lets the repair sweep try a PAR2 pass
	// on a file it found with dead segments before re-grabbing it, even when
	// the intact data is not already cached (the cache-only warm pass always
	// runs regardless). It follows Par2RepairMode and Par2RepairMinSegments
	// like any automatic pass, and a pass that does not complete falls
	// through to the re-grab in the same sweep. Off by default: a cold pass
	// downloads about as much as the re-grab would. See
	// pkg/manager.Repair.coldSweepRepair.
	Par2RepairOnSweep bool `json:"par2_repair_on_sweep,omitempty"`

	// PadMaxRunSegments, PadMaxTotalSegments, and PadMaxByteRatio are the
	// playback-padding caps (see pkg/usenet/overlay.Policy) - the longest
	// contiguous run of dead segments, the most dead segments total, and the
	// largest fraction of a file's bytes that may be padded before it's
	// failed outright rather than served with zero-filled gaps. Clamped on
	// every config load/save (1-16, 1-512, 0.001-0.10 respectively); zero
	// means unset and falls back to the default. These are read once per
	// Store (and refreshed live on config change), never re-clamped on the
	// reader's per-segment hot path.
	PadMaxRunSegments   int     `json:"pad_max_run_segments,omitempty"`
	PadMaxTotalSegments int     `json:"pad_max_total_segments,omitempty"`
	PadMaxByteRatio     float64 `json:"pad_max_byte_ratio,omitempty"`

	// Par2RepairMode controls when the PAR2 repair worker is auto-enqueued;
	// see Par2RepairMode's doc comment for the three values. Empty means
	// unset and falls back to Par2RepairModeAutoAll.
	Par2RepairMode Par2RepairMode `json:"par2_repair_mode,omitempty"`

	// Par2RepairMinSegments is the minimum dead (non-patched) segment count
	// a file must reach before Par2RepairModeAutoThreshold auto-queues a
	// PAR2 pass for it; ignored in every other mode. Zero means unset and
	// falls back to 1.
	Par2RepairMinSegments int `json:"par2_repair_min_segments,omitempty"`

	// Par2UrgentConcurrency bounds how many URGENT-lane PAR2 repair jobs
	// (playback-proximity-driven, see pkg/manager.Par2Repair.EnqueueUrgent)
	// may run at once. Unlike the BATCH lane - serialized by design, since a
	// pass reads a meaningful fraction of a release and several running
	// concurrently would just contend with itself off-peak - the urgent lane
	// exists specifically to race a specific damaged region against an
	// approaching playhead, so a small amount of real concurrency is the
	// point. Default 2 when unset/non-positive.
	Par2UrgentConcurrency int `json:"par2_urgent_concurrency,omitempty"`

	// PrecacheReadAhead, when true, aggressively pre-fetches the rest of a
	// file once playback passes the read-ahead threshold (see pkg/manager's
	// read-ahead burst), so PAR2/padding repair has a chance to fix damage
	// before the playhead reaches it. Covers both movies and episodes. Off
	// by default - unlike PlaybackPadding/Par2Repair, this trades extra
	// bandwidth and cache pressure for a head start, so it is opt-in rather
	// than defaulting on. *bool so unset is distinguishable from an explicit
	// false, same convention as PlaybackPadding.
	PrecacheReadAhead *bool `json:"precache_read_ahead_enabled,omitempty"`
}

func (r RepairConfig) IsZero() bool {
	return !r.Enabled && r.Source == "" && r.Schedule == "" && r.Workers == 0 &&
		r.NNTPConnectionPercent == 0 && r.VerificationConnections == 0 &&
		r.DecodeDetectBytes == "" && r.DecodeHeadBytes == "" &&
		r.Strategy == "" && r.RecheckInterval == "" && len(r.Arrs) == 0 &&
		!r.AutoRepair && !r.SkipNZBRepair && r.StopSchedule == "" &&
		!r.RepairOnPlaybackFailure &&
		!r.FFProbeCheck && r.FFProbeTimeout == "" && r.FFProbePath == "" && !r.FFProbeOnImport && r.FFProbeDecodeCheck == nil &&
		!r.CleanupSuperseded &&
		r.PlaybackPadding == nil && r.Par2Repair == nil && !r.Par2RepairOnSweep && r.ImportAvailabilityCheck == nil &&
		r.PadMaxRunSegments == 0 && r.PadMaxTotalSegments == 0 && r.PadMaxByteRatio == 0 &&
		r.Par2RepairMode == "" && r.Par2RepairMinSegments == 0 &&
		r.Par2UrgentConcurrency == 0 && r.PrecacheReadAhead == nil
}

// PlaybackPaddingEnabled reports whether playback padding is active,
// defaulting to true when unset (see PlaybackPadding's doc comment).
func (r RepairConfig) PlaybackPaddingEnabled() bool {
	return r.PlaybackPadding == nil || *r.PlaybackPadding
}

// Par2RepairEnabled reports whether PAR2 repair is active, defaulting to true
// when unset (see Par2Repair's doc comment).
func (r RepairConfig) Par2RepairEnabled() bool {
	return r.Par2Repair == nil || *r.Par2Repair
}

// ImportAvailabilityCheckEnabled reports whether the import-time segment
// availability gate is active, defaulting to true when unset (see
// ImportAvailabilityCheck's doc comment).
func (r RepairConfig) ImportAvailabilityCheckEnabled() bool {
	return r.ImportAvailabilityCheck == nil || *r.ImportAvailabilityCheck
}

// PrecacheReadAheadEnabled reports whether the read-ahead pre-cache burst is
// active, defaulting to false when unset (see PrecacheReadAhead's doc
// comment) - the opposite default from PlaybackPaddingEnabled/Par2RepairEnabled.
func (r RepairConfig) PrecacheReadAheadEnabled() bool {
	return r.PrecacheReadAhead != nil && *r.PrecacheReadAhead
}

// FFProbeDecodeCheckEnabled reports whether frame-decode verification runs
// during repair sweeps, defaulting to true when unset (see
// FFProbeDecodeCheck's doc comment).
func (r RepairConfig) FFProbeDecodeCheckEnabled() bool {
	return r.FFProbeDecodeCheck == nil || *r.FFProbeDecodeCheck
}

type Config struct {
	// SessionSecret signs the web session cookie and the qBittorrent login
	// cookie. It is generated once per install and saved with the config.
	SessionSecret string `json:"session_secret,omitempty"`

	// server
	BindAddress string `json:"bind_address,omitempty"`
	URLBase     string `json:"url_base,omitempty"`
	AppURL      string `json:"app_url,omitempty"`
	Port        string `json:"port,omitempty"`

	LogLevel string `json:"log_level,omitempty"`
	// LogFileLevel is the level logs/decypharr.log records; empty means
	// LogLevel. It lets the journal stay at info while the file keeps debug.
	LogFileLevel string `json:"log_file_level,omitempty"`
	// LogColor is "auto" (empty), "always" or "never": ANSI colour on console
	// lines. auto honours NO_COLOR and colours a terminal or journald.
	LogColor string   `json:"log_color,omitempty"`
	// MemoryLimit is the Go heap's soft limit in bytes (debug.SetMemoryLimit).
	// 0 = automatic (see GoMemoryLimit). Ignored when GOMEMLIMIT is set.
	MemoryLimit int64 `json:"memory_limit,omitempty"`
	Debrids  []Debrid `json:"debrids,omitzero"`

	Arrs        []Arr       `json:"arrs,omitzero"`
	Usenet      Usenet      `json:"usenet,omitzero"`      // Usenet configuration
	QBitTorrent QBitTorrent `json:"qbittorrent,omitzero"` // Deprecated: use Manager instead
	Rclone      Rclone      `json:"rclone,omitzero"`      // Deprecated: use Mounts instead
	Mount       Mount       `json:"mount,omitzero"`
	NFS         NFS         `json:"nfs,omitzero"`
	SMB         SMB         `json:"smb,omitzero"`
	ShareCache  ShareCache  `json:"share_cache,omitzero"` // Read cache shared by the NFS and SMB exports

	AllowedExt         []string `json:"allowed_file_types,omitempty"`
	AllowSamples       bool     `json:"allow_samples,omitempty"`
	MinFileSize        string   `json:"min_file_size,omitempty"`
	MaxFileSize        string   `json:"max_file_size,omitempty"`
	RemoveStalledAfter string   `json:"remove_stalled_after,omitzero"`
	EnableWebdavAuth   bool     `json:"enable_webdav_auth,omitempty"`
	UseAuth            bool     `json:"use_auth,omitempty"`
	NZBUserAgent       string   `json:"nzb_user_agent,omitempty"` // User agent for downloading NZBs
	Auth               *Auth    `json:"-"`

	// WebhookToken, when set, is required as a ?token= query parameter on the
	// Arr webhook endpoint (/webhooks/arr) - a request with a missing or
	// mismatched token is rejected. Left empty, the endpoint accepts any
	// request; a one-time startup warning is logged in that case so an
	// unauthenticated cleanup endpoint on a public bind address isn't silent.
	WebhookToken string `json:"webhook_token,omitempty"`

	// ArrWebhookTeardown, when true, makes an Arr file-delete webhook tear
	// down the matching usenet download straight away (see
	// pkg/manager.HandleArrWebhookCleanup). Off by default: decypharr's own
	// repair deletes the Arr file before re-searching, which fires the same
	// webhook, and the stale-NZB sweep already reaps superseded downloads.
	ArrWebhookTeardown bool `json:"arr_webhook_teardown,omitempty"`

	DisableWebDav bool `json:"disable_webdav,omitempty"`

	// Notifications configuration
	Notifications Notifications `json:"notifications"`

	// Deprecated: Use Notifications.WebhookURL instead
	DiscordWebhook string `json:"discord_webhook_url,omitempty"`
	// Deprecated: Use Notifications.CallbackURL instead
	CallbackURL string `json:"callback_url,omitempty"`

	// Manager settings
	DownloadFolder        string                   `json:"download_folder,omitempty"`
	RefreshInterval       string                   `json:"refresh_interval,omitempty"`
	MaxActiveDownloads    int                      `json:"max_active_downloads,omitempty"`
	SkipPreCache          bool                     `json:"skip_pre_cache,omitempty"`
	SkipMultiSeason       bool                     `json:"skip_multi_season,omitempty"`
	AlwaysRmTrackerUrls   bool                     `json:"always_rm_tracker_urls,omitempty"`
	Categories            []string                 `json:"categories,omitempty"`
	FolderNaming          WebDavFolderNaming       `json:"folder_naming,omitempty"`
	CustomFolders         map[string]CustomFolders `json:"custom_folders,omitempty"` // Deprecated: migrated to VirtualFolders.
	VirtualFolders        []VirtualFolder          `json:"virtual_folders,omitempty"`
	DefaultDownloadAction DownloadAction           `json:"default_download_action,omitempty"`

	RefreshDirs string `json:"refresh_dirs,omitempty"`
	Retries     int    `json:"retries,omitempty"`

	Repair RepairConfig `json:"repair,omitzero"`

	// Precache is proactive pre-caching/repair ahead of playback - see
	// PrecacheConfig.
	Precache PrecacheConfig `json:"precache,omitzero"`

	// Plex gates Precache's read-ahead/next-episode bursts behind an active
	// Plex playing session - see PlexConfig.
	Plex PlexConfig `json:"plex,omitzero"`

	Hearsay Hearsay `json:"hearsay,omitzero"`

	Strm Strm `json:"strm,omitzero"`

	// QueueCleanup is the global arr queue-cleanup policy (see CleanupQueue).
	QueueCleanup QueueCleanup `json:"queue_cleanup"`

	// Backup is the backup feature - see Backup.
	Backup Backup `json:"backup,omitzero"`

	// env records the values the DECYPHARR_* environment set over
	// config.json, so Save writes the file's own values in their place.
	env envOverrides
}

func (c *Config) JsonFile() string {
	return filepath.Join(GetMainPath(), "config.json")
}
func (c *Config) AuthFile() string {
	return filepath.Join(GetMainPath(), "auth.json")
}

func (c *Config) TorrentsFile() string {
	return filepath.Join(GetMainPath(), "torrents.json")
}

// fileModeLog reports what loading did to the files (tightenFileMode,
// removeTempCopies). The logger package imports this one, so it prints like
// the other messages from loading.
var fileModeLog = func(level, msg string) {
	fmt.Printf("%s: %s\n", level, msg)
}

// tightenFileMode makes path owner-only if its group or others have any
// access: a file written by an older version stays 644 until rewritten. A
// failure is reported and does not stop the start.
func tightenFileMode(path string) {
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 == 0 {
		return
	}
	if err := os.Chmod(path, 0600); err != nil {
		fileModeLog("WARN", fmt.Sprintf("%s is readable by other users (mode %o) and could not be made owner-only: %v", path, info.Mode().Perm(), err))
		return
	}
	fileModeLog("INFO", fmt.Sprintf("made %s owner-only (mode was %o, now 600)", path, info.Mode().Perm()))
}

// processStart is when this process started, near enough.
var processStart = time.Now()

// tempCopyMargin is how much older than processStart a temp copy must be to
// be removed. The healthcheck loads the same folder while the server runs:
// a save's temp file from just before it started may still be in use.
const tempCopyMargin = time.Minute

// removeTempCopies removes the temp files that a save killed mid-write left
// in the config folder. Each can be a full copy of the settings or the login.
func (c *Config) removeTempCopies() {
	entries, err := os.ReadDir(GetMainPath())
	if err != nil {
		return
	}
	prefixes := []string{filepath.Base(c.JsonFile()) + ".tmp-", filepath.Base(c.AuthFile()) + ".tmp-"}
	cutoff := processStart.Add(-tempCopyMargin)
	removed := 0
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(name, p) }) {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.ModTime().Before(cutoff) {
			continue
		}
		if os.Remove(filepath.Join(GetMainPath(), name)) == nil {
			removed++
		}
	}
	if removed > 0 {
		fileModeLog("INFO", fmt.Sprintf("removed %d temp file(s) left by interrupted saves in %s", removed, GetMainPath()))
	}
}

func (c *Config) loadConfig() error {
	// Both hold secrets.
	tightenFileMode(c.JsonFile())
	tightenFileMode(c.AuthFile())
	c.removeTempCopies()

	// Load the config file
	// Read the JSON config file directly
	configFile := c.JsonFile()
	fmt.Printf("Loading config from %s\n", configFile)
	data, err := os.ReadFile(configFile)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Printf("Config file not found, creating a new one at %s\n", configFile)
			// Create a default config file if it doesn't exist
			if err := c.createConfig(); err != nil {
				return fmt.Errorf("failed to create config file: %w", err)
			}
			if err := c.Save(); err != nil {
				return err
			}
			// After the save, so none of them is written to config.json.
			c.applyEnvOverrides()
			return nil
		}
		return fmt.Errorf("error reading config file: %w", err)
	}

	// Parse JSON. Anything but an object is refused here: "null" decodes
	// without an error, and the defaults would then be saved over the file.
	object := bytes.HasPrefix(bytes.TrimLeft(data, " \t\r\n"), []byte("{"))
	if !object || json.Unmarshal(data, c) != nil {
		// The parser's error quotes the file text (secrets); leave it out.
		if wrong := wrongType(data, new(Config)); object && wrong != "" {
			return fmt.Errorf("config.json: %s (%s): fix it or restore it from a backup", wrong, configFile)
		}
		return fmt.Errorf("config.json is not valid JSON (%s): fix it or restore it from a backup", configFile)
	}
	// An auth.json that exists but cannot be read is not "no login yet":
	// stop here so setDefaults never writes a new token over it.
	if _, _, err := loadAuthFile(c.AuthFile()); err != nil {
		return err
	}
	c.enableUnmarkedNotifications(data)
	hadSessionSecret := c.SessionSecret != ""
	hadStrmSecret := c.Strm.Secret != ""

	// Set defaults for any missing values
	c.setDefaults()

	// Save a newly generated session secret so sessions and qBittorrent
	// login cookies stay valid after a restart, and a newly generated STRM
	// secret so the signatures in written .strm files do too. This runs
	// before the environment overrides so none of them is written to
	// config.json.
	if !hadSessionSecret || !hadStrmSecret {
		if err := c.Save(); err != nil {
			return err
		}
	}

	// Apply environment variable overrides
	c.applyEnvOverrides()

	return nil
}

func (c *Config) Validate() error {
	if err := validateDebrids(c.Debrids); err != nil {
		return err
	}

	if err := validateUsenet(c.Usenet.Providers); err != nil {
		return err
	}

	if c.DownloadFolder == "" {
		return errors.New("download folder is required")
	}

	// If either debrid or usenet is enabled, at least one must be configured
	if len(c.Debrids) == 0 && len(c.Usenet.Providers) == 0 {
		return errors.New("at least one debrid provider or usenet provider must be configured")
	}

	if err := c.ValidateVirtualFolders(); err != nil {
		return err
	}

	return nil
}

// ValidateRemoveStalledAfter refuses a remove_stalled_after that is set but
// does not parse as a duration above zero (blank leaves the job off). parse
// is the parser the queue reads it with. Not part of Validate: a saved bad
// value must not send an install to the setup wizard.
func (c *Config) ValidateRemoveStalledAfter(parse func(string) (time.Duration, error)) error {
	if c.RemoveStalledAfter == "" {
		return nil
	}
	if d, err := parse(c.RemoveStalledAfter); err != nil || d <= 0 {
		return fmt.Errorf("remove_stalled_after: %q is not a duration above zero, such as 10m or 2h", c.RemoveStalledAfter)
	}
	return nil
}

// generateAPIToken creates a new random API token
func generateAPIToken() (string, error) {
	bytes := make([]byte, 32) // 256-bit token
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

func (c *Config) GetMinFileSize() int64 {
	// 0 means no limit
	if c.MinFileSize == "" {
		return 0
	}
	s, err := ParseSize(c.MinFileSize)
	if err != nil {
		return 0
	}
	return s
}

func (c *Config) GetMaxFileSize() int64 {
	// 0 means no limit
	if c.MaxFileSize == "" {
		return 0
	}
	s, err := ParseSize(c.MaxFileSize)
	if err != nil {
		return 0
	}
	return s
}

func (c *Config) SecretKey() string {
	return cmp.Or(getEnv("SECRET_KEY"), c.SessionSecret)
}

// GetAuth returns a copy of the authentication settings.
func (c *Config) GetAuth() *Auth {
	if !c.UseAuth {
		return nil
	}
	if c.Auth != nil {
		return new(*c.Auth)
	}
	auth, _, _ := loadAuthFile(c.AuthFile())
	return auth
}

// loadAuthFile reads auth.json. A missing file is the first start (empty
// Auth, exists false, no error); a file that exists but cannot be read or
// decoded returns an error, so it is never taken for "no login yet".
func loadAuthFile(path string) (*Auth, bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return &Auth{}, false, nil
	}
	if err != nil {
		return &Auth{}, true, fmt.Errorf("auth.json is unreadable (%s: %w): fix it or remove it to set a new login", path, err)
	}
	auth := &Auth{}
	// Anything but an object is refused here: "null" decodes without an
	// error, and a new login would then be written over the file.
	object := bytes.HasPrefix(bytes.TrimLeft(data, " \t\r\n"), []byte("{"))
	if !object || json.Unmarshal(data, auth) != nil {
		// The parser's error quotes the file text (secrets); leave it out.
		if wrong := wrongType(data, new(Auth)); object && wrong != "" {
			return &Auth{}, true, fmt.Errorf("auth.json: %s (%s): fix it or remove it to set a new login", wrong, path)
		}
		return &Auth{}, true, fmt.Errorf("auth.json is unreadable (%s is not valid JSON): fix it or remove it to set a new login", path)
	}
	return auth, true, nil
}

// wrongType says which key of a valid JSON document holds a value that does
// not fit v, or "" when that is not what is wrong with data. It names the key
// and the types only, never the value. The standard library is used because
// its type error carries them as fields.
func wrongType(data []byte, v any) string {
	var mismatch *stdjson.UnmarshalTypeError
	if !errors.As(stdjson.Unmarshal(data, v), &mismatch) || mismatch.Field == "" {
		return ""
	}
	var want string
	switch mismatch.Type.Kind() {
	case reflect.Bool:
		want = "true or false"
	case reflect.String:
		want = "a string"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		want = "a whole number"
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		want = "a whole number, zero or more"
	case reflect.Float32, reflect.Float64:
		want = "a number"
	case reflect.Slice, reflect.Array:
		want = "a list"
	case reflect.Struct, reflect.Map:
		want = "an object"
	default:
		want = mismatch.Type.String()
	}
	// Value is the JSON type, followed by the literal for some numbers.
	kind, _, _ := strings.Cut(mismatch.Value, " ")
	found := map[string]string{
		"string": "a string",
		"number": "a number",
		"bool":   "true or false",
		"array":  "a list",
		"object": "an object",
	}[kind]
	if found == "" {
		return ""
	}
	return fmt.Sprintf("%s must be %s, found %s", mismatch.Field, want, found)
}

// heldAuth has an entry for each copy Update is editing: the auth.json bytes
// SaveAuth holds back for Save to write with config.json (nil until then).
// It is kept outside Config so that Clone and comparisons never see it.
var heldAuth sync.Map // *Config -> []byte

// SaveAuth stores auth in auth.json (owner-only) with a new session version,
// so browser sessions from before the change must log in again. Inside
// Update the file is not written here but by Save, once the new config.json
// is safely on disk.
func (c *Config) SaveAuth(auth *Auth) error {
	if auth == nil {
		return errors.New("authentication settings are required")
	}
	updated := *auth
	updated.SessionVersion = rand.Text()
	data, err := json.Marshal(&updated)
	if err != nil {
		return err
	}
	if err := os.Chmod(c.AuthFile(), 0600); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if _, held := heldAuth.Load(c); held {
		heldAuth.Store(c, data)
	} else if err := writeFileAtomic(c.AuthFile(), data, 0600); err != nil {
		return err
	}
	c.Auth = &updated
	return nil
}

func (c *Config) NeedsAuth() bool {
	return c.UseAuth && (c.Auth == nil || c.Auth.Username == "" || c.Auth.Password == "")
}

// migrateQBitTorrentToManager migrates deprecated QBitTorrent config to Manager
// This ensures backward compatibility with existing configs. The old block is
// then dropped, so a value changed or emptied later is not copied back over by
// the next save, and the save writes only the top-level fields.
func (c *Config) migrateQBitTorrentToManager() {
	// If Manager fields are not set but QBitTorrent fields are, migrate them
	if c.DownloadFolder == "" && c.QBitTorrent.DownloadFolder != "" {
		c.DownloadFolder = c.QBitTorrent.DownloadFolder
	}

	if len(c.Categories) == 0 && len(c.QBitTorrent.Categories) > 0 {
		c.Categories = c.QBitTorrent.Categories
	}

	if c.RefreshInterval == "" && c.QBitTorrent.RefreshInterval > 0 {
		c.RefreshInterval = fmt.Sprintf("%ds", c.QBitTorrent.RefreshInterval)
	}

	if !c.SkipPreCache && c.QBitTorrent.SkipPreCache {
		c.SkipPreCache = c.QBitTorrent.SkipPreCache
	}

	if !c.AlwaysRmTrackerUrls && c.QBitTorrent.AlwaysRmTrackerUrls {
		c.AlwaysRmTrackerUrls = c.QBitTorrent.AlwaysRmTrackerUrls
	}

	c.QBitTorrent = QBitTorrent{}

	// Set default download folder if not set
	if c.DownloadFolder == "" {
		c.DownloadFolder = filepath.Join(GetMainPath(), "downloads")
	}

	// Set default categories if not set
	if len(c.Categories) == 0 {
		c.Categories = []string{"sonarr", "radarr"}
	}

	// Set default refresh interval if not set
	if c.RefreshInterval == "" {
		c.RefreshInterval = "30s"
	}
}

// migrateNotifications migrates deprecated DiscordWebhook and CallbackURL to Notifications
// This ensures backward compatibility with existing configs. The old keys are
// then dropped, so a URL cleared later is not copied back from them.
func (c *Config) migrateNotifications() {
	// Migrate deprecated webhook URL to Notifications
	if c.Notifications.WebhookURL == "" && c.DiscordWebhook != "" {
		c.Notifications.WebhookURL = c.DiscordWebhook
		c.Notifications.Enabled = true
	}

	// Migrate deprecated callback URL to Notifications
	if c.Notifications.CallbackURL == "" && c.CallbackURL != "" {
		c.Notifications.CallbackURL = c.CallbackURL
		c.Notifications.Enabled = true
	}

	c.DiscordWebhook, c.CallbackURL = "", ""
}

// enableUnmarkedNotifications turns notifications on for a config.json that
// has a notification URL and no "enabled" key. A file with the key keeps what
// it says, so notifications can be switched off with the URLs left in place.
func (c *Config) enableUnmarkedNotifications(data []byte) {
	var file struct {
		Notifications struct {
			Enabled *bool `json:"enabled"`
		} `json:"notifications"`
	}
	if json.Unmarshal(data, &file) != nil || file.Notifications.Enabled != nil {
		return
	}
	if c.Notifications.hasURL() {
		c.Notifications.Enabled = true
	}
}

// setAuthDefaults loads auth.json and, when auth is on and no API token
// exists, generates one. It never writes over an auth.json it could not
// read: loadConfig and Save refuse to go on with such a file.
func (c *Config) setAuthDefaults() {
	if !c.UseAuth {
		c.Auth = nil
		return
	}
	if c.Auth == nil {
		auth, _, err := loadAuthFile(c.AuthFile())
		if err != nil {
			return
		}
		c.Auth = auth
	}
	if c.Auth.APIToken == "" {
		if token, err := generateAPIToken(); err == nil {
			c.Auth.APIToken = token
			_ = c.SaveAuth(c.Auth)
		}
	}
}

func (c *Config) setDefaults() {
	if c.SessionSecret == "" {
		var key [32]byte
		_, _ = rand.Read(key[:])
		c.SessionSecret = hex.EncodeToString(key[:])
	}
	// Migrate deprecated fields to Manager (backward compatibility)
	c.migrateQBitTorrentToManager()
	c.migrateNotifications()
	c.MigrateVirtualFolders()

	if c.DefaultDownloadAction == "" {
		c.DefaultDownloadAction = DownloadActionSymlink
	}
	if c.MaxActiveDownloads <= 0 {
		c.MaxActiveDownloads = 5
	}

	for i, debrid := range c.Debrids {
		c.Debrids[i] = c.updateDebrid(debrid)
	}

	// Set usenet defaults
	c.updateUsenetConfig()

	firstDebrid := Debrid{}
	if len(c.Debrids) > 0 {
		firstDebrid = c.Debrids[0]
	}

	if c.Mount.Type == "" {
		if c.Rclone.Enabled {
			c.Mount.Type = MountTypeRclone
			c.Mount.Rclone = c.Rclone
		}
	}

	if c.Mount.MountPath == "" {
		// Set MountPath from debridConfig.Folder by splliting it
		// debrid.Folder is usually {mount_path}/{debrid_name}/__all__ or {mount_path}/{debrid_name}/torrents
		if len(c.Debrids) > 0 {
			folder := filepath.Clean(firstDebrid.Folder)
			c.Mount.MountPath = filepath.Dir(folder)
		}
	}

	// Move WebDav global settings to Manager if not set
	if c.Mount.ExternalRclone.RCUrl == "" {
		c.Mount.ExternalRclone.RCUrl = firstDebrid.RcUrl
	}
	if c.Mount.ExternalRclone.RCUsername == "" {
		c.Mount.ExternalRclone.RCUsername = firstDebrid.RcUser
	}
	if c.Mount.ExternalRclone.RCPassword == "" {
		c.Mount.ExternalRclone.RCPassword = firstDebrid.RcPass
	}

	if c.FolderNaming == "" {
		c.FolderNaming = WebDavFolderNaming(firstDebrid.FolderNaming)
	}

	// Set default allowed extensions if not set in Manager
	if len(c.AllowedExt) == 0 {
		c.AllowedExt = getDefaultExtensions()
	}

	// Set default error threshold for multi-debrid switching
	if c.Retries == 0 {
		c.Retries = 3 // Default to 3 consecutive errors before switching
	}

	c.QueueCleanup.Rules = mergeQueueCleanupRules(c.QueueCleanup.Rules)
	c.setBackupDefaults()

	// Basic defaults
	if c.URLBase == "" {
		c.URLBase = "/"
	}
	// validate url base starts with /
	if !strings.HasPrefix(c.URLBase, "/") {
		c.URLBase = "/" + c.URLBase
	}
	if !strings.HasSuffix(c.URLBase, "/") {
		c.URLBase += "/"
	}

	if c.Port == "" {
		c.Port = DefaultPort
	}

	if c.LogLevel == "" {
		c.LogLevel = DefaultLogLevel
	}

	// Rclone defaults. The values saved under mount.rclone come first; the
	// deprecated top-level rclone block only fills what they leave unset.
	if c.Mount.Type == MountTypeRclone {
		c.Mount.Rclone.Port = cmp.Or(c.Mount.Rclone.Port, c.Rclone.Port, DefaultRclonePort)
		if c.Mount.Rclone.AsyncRead == nil {
			_asyncTrue := true
			c.Mount.Rclone.AsyncRead = &_asyncTrue
		}
		c.Mount.Rclone.VfsCacheMode = cmp.Or(c.Mount.Rclone.VfsCacheMode, "off")
		if c.Mount.Rclone.UID == 0 {
			c.Mount.Rclone.UID = uint32(os.Getuid())
		}
		if c.Mount.Rclone.GID == 0 {
			if runtime.GOOS == "windows" {
				// On Windows, we use the current user's SID as GID
				c.Mount.Rclone.GID = uint32(os.Getuid()) // Windows does not have GID, using UID instead
			} else {
				c.Mount.Rclone.GID = uint32(os.Getgid())
			}
		}
		if c.Mount.Rclone.Transfers == 0 {
			c.Mount.Rclone.Transfers = 4 // Default number of transfers
		}
		if c.Mount.Rclone.VfsCacheMode != "off" {
			c.Mount.Rclone.VfsCachePollInterval = cmp.Or(c.Mount.Rclone.VfsCachePollInterval, c.Rclone.VfsCachePollInterval, "1m") // Clean cache every minute
		}
		c.Mount.Rclone.DirCacheTime = cmp.Or(c.Mount.Rclone.DirCacheTime, c.Rclone.DirCacheTime, "5m")
		c.Mount.Rclone.LogLevel = cmp.Or(c.Mount.Rclone.LogLevel, c.Rclone.LogLevel, strings.ToUpper(DefaultLogLevel))
	}

	// DFS defaults
	if c.Mount.Type == MountTypeDFS {
		if c.Mount.DFS.ChunkSize == "" {
			c.Mount.DFS.ChunkSize = DefaultDFSChunkSize
		}
		if c.Mount.DFS.ReadAheadSize == "" {
			c.Mount.DFS.ReadAheadSize = DefaultDFSReadAheadSize
		}
		if c.Mount.DFS.CacheExpiry == "" {
			c.Mount.DFS.CacheExpiry = DefaultDFSCacheExpiry
		}
		if c.Mount.DFS.DiskCacheSize == "" {
			c.Mount.DFS.DiskCacheSize = DefaultDFSDiskCacheSize
		}

		if c.Mount.DFS.UID == 0 {
			c.Mount.DFS.UID = uint32(os.Getuid())
		}
		if c.Mount.DFS.GID == 0 {
			if runtime.GOOS == "windows" {
				// On Windows, we use the current user's SID as GID
				c.Mount.DFS.GID = uint32(os.Getuid()) // Windows does not have GID, using UID instead
			} else {
				c.Mount.DFS.GID = uint32(os.Getgid())
			}
		}
	}
	c.setAuthDefaults()

	// Set folder naming from first debrid if available
	if len(c.Debrids) > 0 && c.FolderNaming == "" {
		c.FolderNaming = WebDavFolderNaming(c.Debrids[0].FolderNaming)
	}

	c.setNFSDefaults()
	c.setSMBDefaults()
	c.setShareCacheDefaults()

	c.applyRepairDefaults()
	c.applyPrecacheDefaults()
	c.applyPlexDefaults()
	c.setStrmDefaults()
}

func (c *Config) applyPlexDefaults() {
	if c.Plex.SessionCacheTTL <= 0 {
		c.Plex.SessionCacheTTL = 10 * time.Second
	}
}

func (c *Config) applyPrecacheDefaults() {
	if c.Precache.PrecacheThresholdPercent <= 0 {
		c.Precache.PrecacheThresholdPercent = 10
	}
	if c.Precache.PrecacheNextEpisodes == nil {
		v := 1
		c.Precache.PrecacheNextEpisodes = &v
	}
	// PrecacheReadAheadConcurrency and PrecacheMaxBytes are left as saved:
	// neither is read as-is any more (see ReadAheadConcurrency and MaxBytes).
}

func (c *Config) applyRepairDefaults() {
	if c.Repair.Source == "" {
		c.Repair.Source = RepairSourceArr
	}
	if c.Repair.Workers <= 0 {
		c.Repair.Workers = 5
	}
	if c.Repair.Strategy == "" {
		c.Repair.Strategy = "per_entry"
	}
	if c.Repair.RecheckInterval == "" {
		c.Repair.RecheckInterval = "168h"
	}
	if c.Repair.DecodeVerifyTTL == "" {
		c.Repair.DecodeVerifyTTL = "720h"
	}

	if c.Repair.NNTPConnectionPercent == 0 {
		c.Repair.NNTPConnectionPercent = 20
	}

	if c.Repair.VerificationConnections <= 0 {
		c.Repair.VerificationConnections = 32
	}

	if strings.TrimSpace(c.Repair.DecodeDetectBytes) == "" {
		c.Repair.DecodeDetectBytes = "2GB"
	}
	if strings.TrimSpace(c.Repair.DecodeHeadBytes) == "" {
		c.Repair.DecodeHeadBytes = "3GB"
	}

	// Materialize the "default true when unset" pointers so config.json
	// explicitly records the effective value from the first save onward -
	// same convention as Mount.Rclone.AsyncRead.
	if c.Repair.PlaybackPadding == nil {
		v := true
		c.Repair.PlaybackPadding = &v
	}
	if c.Repair.Par2Repair == nil {
		v := true
		c.Repair.Par2Repair = &v
	}
	// PrecacheReadAhead defaults OFF (nil left as nil), unlike
	// PlaybackPadding/Par2Repair above - read-ahead is bandwidth- and
	// cache-aggressive, so it must be explicitly opted into rather than
	// materialized to true on first save.

	if c.Repair.PadMaxRunSegments == 0 {
		c.Repair.PadMaxRunSegments = defaultPadMaxRunSegments
	}
	c.Repair.PadMaxRunSegments = clampInt(c.Repair.PadMaxRunSegments, minPadMaxRunSegments, maxPadMaxRunSegments)

	if c.Repair.PadMaxTotalSegments == 0 {
		c.Repair.PadMaxTotalSegments = defaultPadMaxTotalSegments
	}
	c.Repair.PadMaxTotalSegments = clampInt(c.Repair.PadMaxTotalSegments, minPadMaxTotalSegments, maxPadMaxTotalSegments)

	if c.Repair.PadMaxByteRatio == 0 {
		c.Repair.PadMaxByteRatio = defaultPadMaxByteRatio
	}
	c.Repair.PadMaxByteRatio = clampFloat(c.Repair.PadMaxByteRatio, minPadMaxByteRatio, maxPadMaxByteRatio)

	switch c.Repair.Par2RepairMode {
	case Par2RepairModeAutoAll, Par2RepairModeAutoThreshold, Par2RepairModeManual:
		// already valid
	default:
		c.Repair.Par2RepairMode = Par2RepairModeAutoAll
	}

	if c.Repair.Par2RepairMinSegments <= 0 {
		c.Repair.Par2RepairMinSegments = defaultPar2RepairMinSegs
	}

	if c.Repair.Par2UrgentConcurrency <= 0 {
		c.Repair.Par2UrgentConcurrency = 2
	}
}

// RepairPolicyDefaults returns the resolved padding/PAR2 policy defaults
// applyRepairDefaults falls back to when a field is left unset, for display
// (e.g. as GUI placeholder text) so it can never drift from the real
// fallback logic above.
func RepairPolicyDefaults() RepairConfig {
	return RepairConfig{
		PadMaxRunSegments:     defaultPadMaxRunSegments,
		PadMaxTotalSegments:   defaultPadMaxTotalSegments,
		PadMaxByteRatio:       defaultPadMaxByteRatio,
		Par2RepairMode:        Par2RepairModeAutoAll,
		Par2RepairMinSegments: defaultPar2RepairMinSegs,
	}
}

func (c *Config) Save() error {
	if c.UseAuth && c.Auth == nil {
		if _, _, err := loadAuthFile(c.AuthFile()); err != nil {
			return err
		}
	}
	// Environment overrides stay out of config.json: what is written is a
	// copy with the file's values put back. c keeps the environment's.
	var file *Config
	if !c.env.empty() {
		f, err := c.withoutEnv()
		if err != nil {
			return fmt.Errorf("leave environment overrides out of config.json: %w", err)
		}
		file = f
	}
	c.setDefaults()
	out := c
	if file != nil {
		file.Auth = c.Auth
		file.setDefaults()
		out = file
	}
	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	if err := c.writeFiles(data); err != nil {
		fmt.Printf("Failed to write config file: %v\n", err)
		return err
	}
	if file != nil {
		c.recordEnv(file)
	}
	if hook := OnSaved; hook != nil {
		hook(data)
	}
	return nil
}

// writeFiles replaces config.json and, when a credential change is held,
// auth.json. Both are written out in full before either is renamed into
// place, so a failed write (a full disk) leaves both as they were.
func (c *Config) writeFiles(data []byte) error {
	config, err := stageFile(c.JsonFile(), data, 0600)
	if err != nil {
		return err
	}
	defer config.discard()
	var auth *stagedFile
	held, _ := heldAuth.Load(c)
	if pending, _ := held.([]byte); pending != nil {
		if auth, err = stageFile(c.AuthFile(), pending, 0600); err != nil {
			return err
		}
		defer auth.discard()
	}
	if err := config.commit(); err != nil {
		return err
	}
	if auth != nil {
		if err := auth.commit(); err != nil {
			return err
		}
		heldAuth.Store(c, []byte(nil))
	}
	return nil
}

// clearHotFields zeroes every field that can be applied at runtime without a
// full service restart. It is used by RequiresRestart so that only the
// remaining ("cold") fields participate in the change comparison.
//
// IMPORTANT: any new Config field defaults to "cold" (restart-required) unless
// it is added here. That is deliberate — it is always safe to fall back to a
// restart, but never safe to skip one for a field that needs it.
func clearHotFields(c *Config) {
	// Auth lives in auth.json and is preserved separately by the caller.
	c.Auth = nil

	// Bookkeeping for Save, not a setting.
	c.env = envOverrides{}

	// AppURL is only read live (e.g. STRM URL generation in the downloader);
	// it is never cached in a service struct, so it applies without a restart.
	c.AppURL = ""

	// Auth toggles are evaluated live per-request by every auth middleware
	// (main app, qbit, sabnzbd, and webdav), so they apply without a restart.
	c.UseAuth = false
	c.EnableWebdavAuth = false

	// These settings are read from the current snapshot or applied explicitly.
	// Worker limits, schedules, retry limits, and notification clients need a restart.
	c.Arrs = nil
	c.AllowedExt = nil
	c.AllowSamples = false
	c.MinFileSize = ""
	c.MaxFileSize = ""
	c.NZBUserAgent = ""
	// DownloadFolder, Categories and AlwaysRmTrackerUrls are deliberately
	// cold: the SABnzbd and qBittorrent handlers copy them when they are
	// built, so a live change would not reach either API.
	c.SkipPreCache = false
	c.SkipMultiSeason = false
	// FolderNaming is deliberately cold: entries keep the folder (and item
	// key) they were saved under until each is re-saved, so a live change
	// would leave the listing mixed across entries. A restart makes the
	// change explicit; existing folders still keep their old names.
	c.CustomFolders = nil
	c.VirtualFolders = nil
	c.DefaultDownloadAction = ""
	c.RefreshDirs = ""
	// Repair is read live, except three fields fixed when the services are
	// built: the repair pool's share of NNTP connections, the prefetch width
	// taken from VerificationConnections, and the urgent PAR2 lane's size.
	// A change to any of them needs a restart.
	c.Repair = RepairConfig{
		NNTPConnectionPercent:   c.Repair.NNTPConnectionPercent,
		VerificationConnections: c.Repair.VerificationConnections,
		Par2UrgentConcurrency:   c.Repair.Par2UrgentConcurrency,
	}
	c.Precache = PrecacheConfig{}
	// Read live by the NNTP client when it takes its body-routing verdicts.
	c.Usenet.PreferFasterServers = nil

	// Backup settings are read live through config.Get() on every run, walk
	// and status call (the repository handle is reopened when Dir changes,
	// the history trim reads ConfigHistoryMax each time), and the schedule is
	// re-registered by ApplySavedConfig and the backup service's watcher.
	c.Backup = Backup{}

	// STRM settings are read live on every URL build, stream request, and
	// reconciler pass; a config change triggers a resweep, not a restart.
	c.Strm = Strm{}

	// Queue cleanup rules are read live via config.Get() inside CleanupQueue,
	// so changes apply on the next cleanup cycle without a restart.
	c.QueueCleanup = QueueCleanup{}

	// Deprecated, migrated into Manager fields above.
	c.QBitTorrent = QBitTorrent{}

	// Usenet is mostly cold (providers, connection pool sizing, socket buffers,
	// and the streaming buffer pool are all established at startup). But the
	// availability sampling percentages are read live on each repair/import
	// check (see Usenet.CheckFile / checkNZBAvailability), so they apply without
	// a restart. Everything else in Usenet stays restart-required.
	c.Usenet.AvailabilitySamplePercent = 0
	c.Usenet.ImportAvailabilitySamplePercent = 0
}

// RequiresRestart reports whether applying n on top of c needs a full service
// restart (re-binding the HTTP listener, recreating debrid/usenet clients, or
// re-mounting the filesystem). It returns false when only runtime-applicable
// ("hot") fields changed. Update publishes these fields without a restart.
//
// Both configs are compared after their defaults have been applied (see
// setDefaults / Save), so callers should persist n before calling this.
func (c *Config) RequiresRestart(n *Config) bool {
	a, b := *c, *n
	clearHotFields(&a)
	clearHotFields(&b)
	// An unset bind address listens on every interface, as 0.0.0.0 does; a
	// settings save writes the second over the first.
	a.BindAddress = cmp.Or(a.BindAddress, "0.0.0.0")
	b.BindAddress = cmp.Or(b.BindAddress, "0.0.0.0")
	return !reflect.DeepEqual(a, b)
}

func (c *Config) createConfig() error {
	// Create the directory if it doesn't exist
	if err := os.MkdirAll(GetMainPath(), 0755); err != nil {
		return fmt.Errorf("failed to create config directory: %w", err)
	}
	c.URLBase = "/"
	c.Port = DefaultPort
	c.LogLevel = DefaultLogLevel
	c.UseAuth = true
	return nil
}

func (c *Config) SetupComplete() error {
	return c.Validate()
}

func (c *Config) SetupError() string {
	if err := c.Validate(); err != nil {
		return err.Error()
	}
	return ""
}

// writeFileAtomic replaces path with data so a failed or interrupted write
// leaves the old file in place.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	f, err := stageFile(path, data, perm)
	if err != nil {
		return err
	}
	defer f.discard()
	return f.commit()
}

// renameFile is os.Rename; tests replace it to act out a bind mount.
var renameFile = os.Rename

// reserveSpace is reserveFileSpace; tests replace it to act out a full disk.
var reserveSpace = reserveFileSpace

// overwriteInPlace writes data over path without replacing the file, for a
// target that cannot be renamed over. The new length is reserved before any
// byte changes, so a full disk returns its error with the old content whole;
// only then is the file written from the start and cut to the new length.
func overwriteInPlace(path string, data []byte, perm os.FileMode) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, perm)
	if err != nil {
		return err
	}
	err = reserveSpace(file, int64(len(data)))
	if err == nil {
		_, err = file.WriteAt(data, 0)
	}
	if err == nil {
		err = file.Truncate(int64(len(data)))
	}
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	return err
}

// stagedFile is new content for path, written to a temp file in the same
// folder and not yet renamed over it.
type stagedFile struct {
	path, tmp string
	data      []byte
	perm      os.FileMode
}

// stageFile writes data to a temp file beside path and syncs it. path is
// not touched until commit.
func stageFile(path string, data []byte, perm os.FileMode) (*stagedFile, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return nil, err
	}
	f := &stagedFile{path: path, tmp: tmp.Name(), data: data, perm: perm}
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Chmod(f.tmp, perm)
	}
	if err != nil {
		f.discard()
		return nil, err
	}
	return f, nil
}

// discard removes the temp file; after a commit there is none left.
func (f *stagedFile) discard() { _ = os.Remove(f.tmp) }

// commit renames the temp file over the target and syncs the folder.
func (f *stagedFile) commit() error {
	if err := renameFile(f.tmp, f.path); err != nil {
		// A single-file bind mount cannot be replaced by rename.
		if errors.Is(err, syscall.EBUSY) {
			f.discard() // free its space first
			return overwriteInPlace(f.path, f.data, f.perm)
		}
		return err
	}
	if d, err := os.Open(filepath.Dir(f.path)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
