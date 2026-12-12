package server

import (
	stdjson "encoding/json"
	"errors"
	"fmt"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"io"
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	json "github.com/bytedance/sonic"

	"github.com/go-chi/chi/v5"
	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/version"
	"github.com/sirrobot01/hearsay/transport"
	"golang.org/x/crypto/bcrypt"
)

type mountCacheCleaner interface {
	CleanupCache() (map[string]any, error)
}

type mountCachePurger interface {
	PurgeCache() (map[string]any, error)
}

func (s *Server) handleGetArrs(w http.ResponseWriter, r *http.Request) {
	arrs := s.manager.Arr().GetAll()
	if authedBySession(r) {
		utils.JSONResponse(w, arrs, http.StatusOK)
		return
	}
	// The API token alone does not read the Arrs' API keys. Copies: GetAll
	// returns the live Arrs.
	shown := make([]arr.Arr, len(arrs))
	for i, a := range arrs {
		shown[i] = *a
		shown[i].Token = ""
	}
	utils.JSONResponse(w, shown, http.StatusOK)
}

func (s *Server) handleGetVersion(w http.ResponseWriter, r *http.Request) {
	v := version.GetInfo()
	utils.JSONResponse(w, v, http.StatusOK)
}

func (s *Server) handleRunMountCacheCleanup(w http.ResponseWriter, r *http.Request) {
	mountMgr := s.manager.MountManager()
	if mountMgr == nil || !mountMgr.IsReady() {
		http.Error(w, "Mount is not ready", http.StatusServiceUnavailable)
		return
	}

	cleaner, ok := mountMgr.(mountCacheCleaner)
	if !ok {
		http.Error(w, "Manual cache cleanup is only available for DFS mounts", http.StatusBadRequest)
		return
	}

	cleanupStats, err := cleaner.CleanupCache()
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to run mount cache cleanup")
		http.Error(w, "Failed to run mount cache cleanup", http.StatusInternalServerError)
		return
	}

	if s.stats != nil {
		s.stats.Refresh()
	}

	utils.JSONResponse(w, map[string]any{
		"status": "success",
		"cache":  cleanupStats,
	}, http.StatusOK)
}

func (s *Server) handlePurgeMountCache(w http.ResponseWriter, r *http.Request) {
	mountMgr := s.manager.MountManager()
	if mountMgr == nil || !mountMgr.IsReady() {
		http.Error(w, "Mount is not ready", http.StatusServiceUnavailable)
		return
	}

	purger, ok := mountMgr.(mountCachePurger)
	if !ok {
		http.Error(w, "Cache purge is only available for DFS mounts", http.StatusBadRequest)
		return
	}

	purgeStats, err := purger.PurgeCache()
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to purge mount cache")
		http.Error(w, "Failed to purge mount cache", http.StatusInternalServerError)
		return
	}

	if s.stats != nil {
		s.stats.Refresh()
	}

	utils.JSONResponse(w, map[string]any{
		"status": "success",
		"cache":  purgeStats,
	}, http.StatusOK)
}

func (s *Server) handleGetTorrents(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}

	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 20
	}

	search := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("search")))
	category := strings.TrimSpace(r.URL.Query().Get("category"))
	state := strings.TrimSpace(r.URL.Query().Get("state"))
	sortBy := strings.TrimSpace(r.URL.Query().Get("sort_by"))
	sortOrder := strings.TrimSpace(r.URL.Query().Get("sort_order"))

	if sortBy == "" {
		sortBy = "added_on"
	}
	if sortOrder == "" {
		sortOrder = "desc"
	}

	allTorrents := s.manager.Queue().ListFilter("", config.ProtocolAll, "", nil, "added_on", false)
	for _, t := range allTorrents {
		t.Sanitize()
	}

	filteredTorrents := make([]*storage.Entry, 0)
	for _, t := range allTorrents {
		if search != "" {
			searchIn := strings.ToLower(t.Name + " " + t.InfoHash)
			if !strings.Contains(searchIn, search) {
				continue
			}
		}

		if category != "" && t.Category != category {
			continue
		}

		if state != "" && t.State != storage.TorrentState(state) {
			continue
		}

		filteredTorrents = append(filteredTorrents, t)
	}

	sortQueuedTorrents(filteredTorrents, sortBy, sortOrder)

	total := len(filteredTorrents)
	totalPages := (total + limit - 1) / limit
	offset := (page - 1) * limit

	var paginatedTorrents []*storage.Entry
	if offset < total {
		end := min(offset+limit, total)
		paginatedTorrents = filteredTorrents[offset:end]
	} else {
		paginatedTorrents = []*storage.Entry{}
	}

	categorySet := make(map[string]bool)
	for _, t := range allTorrents {
		if t.Category != "" {
			categorySet[t.Category] = true
		}
	}

	categories := make([]string, 0, len(categorySet))
	for c := range categorySet {
		categories = append(categories, c)
	}

	utils.JSONResponse(w, map[string]any{
		"torrents":    paginatedTorrents,
		"total":       total,
		"page":        page,
		"limit":       limit,
		"total_pages": totalPages,
		"has_prev":    page > 1,
		"has_next":    page < totalPages,
		"categories":  categories,
	}, http.StatusOK)
}

func sortQueuedTorrents(torrents []*storage.Entry, sortBy, sortOrder string) {
	if len(torrents) == 0 {
		return
	}

	less := func(i, j int) bool {
		var result bool
		switch sortBy {
		case "name":
			result = strings.ToLower(torrents[i].Name) < strings.ToLower(torrents[j].Name)
		case "size":
			result = torrents[i].Size < torrents[j].Size
		case "added_on":
			result = torrents[i].AddedOn.Before(torrents[j].AddedOn)
		case "progress":
			result = torrents[i].Progress < torrents[j].Progress
		case "category":
			result = strings.ToLower(torrents[i].Category) < strings.ToLower(torrents[j].Category)
		case "state":
			result = torrents[i].State < torrents[j].State
		default:
			result = torrents[i].AddedOn.Before(torrents[j].AddedOn)
		}

		if sortOrder == "desc" {
			return !result
		}
		return result
	}

	sort.Slice(torrents, less)
}

func (s *Server) handleDeleteTorrent(w http.ResponseWriter, r *http.Request) {
	hash := chi.URLParam(r, "hash")
	removeFromDebrid := r.URL.Query().Get("removeFromDebrid") == "true"
	if hash == "" {
		http.Error(w, "No hash provided", http.StatusBadRequest)
		return
	}
	var cleanup func(torrent *storage.Entry) error

	if removeFromDebrid {
		cleanup = func(t *storage.Entry) error {
			exists, _ := s.manager.EntryExists(t.InfoHash)
			if exists {
				// Remove the entry from manager fully, which will handle removing from debrid and deleting the entry
				return s.manager.DeleteEntry(t.InfoHash, true)
			}
			go s.manager.RemoveTorrentPlacements(t)
			return nil
		}
	}

	if s.preActionRefused(w, r, backup.ActionDeleteEntry) {
		return
	}
	if err := s.manager.Queue().Delete(hash, true, cleanup); err != nil {
		if errors.Is(err, appendstore.ErrKeyNotFound) {
			http.Error(w, "Entry not found", http.StatusNotFound)
			return
		}
		s.logger.Error().Err(err).Str("hash", hash).Msg("Failed to delete entry from queue")
		http.Error(w, "Failed to delete entry from queue", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleDeleteTorrents(w http.ResponseWriter, r *http.Request) {
	hashesStr := r.URL.Query().Get("hashes")
	removeFromDebrid := r.URL.Query().Get("removeFromDebrid") == "true"
	if hashesStr == "" {
		http.Error(w, "No hashes provided", http.StatusBadRequest)
		return
	}
	hashes := strings.Split(hashesStr, ",")
	var cleanup func(torrent *storage.Entry) error
	if removeFromDebrid {
		remove := s.removeEntry
		if remove == nil {
			remove = func(h string) error { return s.manager.DeleteEntry(h, true) }
		}
		cleanup = func(t *storage.Entry) error {
			exists, _ := s.manager.EntryExists(t.InfoHash)
			if exists {
				// Remove the entry from manager fully, which will handle removing from debrid and deleting the entry
				return remove(t.InfoHash)
			}
			go s.manager.RemoveTorrentPlacements(t)
			return nil
		}
	}
	if s.preActionRefused(w, r, backup.ActionDeleteEntries) {
		return
	}
	res, err := s.manager.Queue().DeleteWhereResult("", config.ProtocolAll, "", hashes, cleanup)
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to delete torrents")
		http.Error(w, "Failed to delete torrents", http.StatusInternalServerError)
		return
	}
	// A row whose record stayed, or whose debrid removal failed, is failed:
	// the other rows were still deleted, so the answer lists both.
	resp := DeleteTorrentsResult{Deleted: res.Deleted, Failed: slices.Clone(res.Failed)}
	for _, f := range res.CleanupFailed {
		s.logger.Error().Err(f.Err).Str("name", f.Entry.Name).Str("hash", f.Entry.InfoHash).
			Msg("Removing the entry from the debrid failed; its queue row is deleted")
		resp.Failed = append(resp.Failed, strings.ToLower(f.Entry.InfoHash))
	}
	if res.Err != nil {
		s.logger.Error().Err(res.Err).Msg("Failed to delete torrents")
	}
	if resp.Deleted == nil {
		resp.Deleted = []string{}
	}
	if resp.Failed == nil {
		resp.Failed = []string{}
	}
	if len(resp.Deleted) == 0 && len(resp.Failed) > 0 {
		utils.JSONResponse(w, resp, http.StatusInternalServerError)
		return
	}
	utils.JSONResponse(w, resp, http.StatusOK)
}

// DeleteTorrentsResult answers the bulk delete: the lower-case hashes
// removed whole, and those that failed (the queue row stayed, or the debrid
// removal failed).
type DeleteTorrentsResult struct {
	Deleted []string `json:"deleted"`
	Failed  []string `json:"failed"`
}

func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	arrStorage := s.manager.Arr()
	cfg := *config.Get()
	cfg.Arrs = arrStorage.SyncToConfig()
	bySession := authedBySession(r)
	if bySession {
		// Only the settings page's read sets the list its save is laid over;
		// a token caller cannot save (requireSession), and its blanked Arrs
		// must never reach a save.
		s.shownArrsMu.Lock()
		s.shownArrs = cfg.Arrs
		s.shownArrsMu.Unlock()
	} else {
		blankConfigSecrets(&cfg)
	}

	// Create response with API token info
	type ConfigResponse struct {
		*config.Config
		// Shadows the embedded field so the session secret is never sent.
		SessionSecret string `json:"session_secret,omitempty"`
		APIToken      string `json:"api_token,omitempty"`
		AuthUsername  string `json:"auth_username,omitempty"`
		// The settings page draws its event checkboxes from this list. It is
		// not part of config.Config, so a save never stores it.
		NotificationEvents []config.NotificationEventInfo `json:"notification_events"`
	}

	response := &ConfigResponse{Config: &cfg, NotificationEvents: config.NotificationEventList}

	// AddOrUpdate API token and auth information
	auth := cfg.GetAuth()
	if auth != nil {
		if auth.APIToken != "" && bySession {
			response.APIToken = auth.APIToken
		}
		response.AuthUsername = auth.Username
	}

	utils.JSONResponse(w, response, http.StatusOK)
}

// blankConfigSecrets clears every stored secret in cfg, a copy of the
// config, for a caller holding only the API token: debrid keys, Arr API
// keys, news-server and archive passwords, the SMB and rclone RC passwords,
// the Plex token, the STRM signing secret, the Arr webhook token and the
// notification URLs, which carry their own keys (the session secret is
// never sent at all). The slices are copied first: cfg
// shares them with the live config. A new secret setting belongs here and
// in TestTokenOnlyConfigReadHasNoSecrets.
func blankConfigSecrets(cfg *config.Config) {
	cfg.Debrids = slices.Clone(cfg.Debrids)
	for i := range cfg.Debrids {
		cfg.Debrids[i].APIKey = ""
		cfg.Debrids[i].DownloadAPIKeys = nil
		cfg.Debrids[i].RcPass = ""
	}
	cfg.Arrs = slices.Clone(cfg.Arrs)
	for i := range cfg.Arrs {
		cfg.Arrs[i].Token = ""
	}
	cfg.Usenet.Providers = slices.Clone(cfg.Usenet.Providers)
	for i := range cfg.Usenet.Providers {
		cfg.Usenet.Providers[i].Password = ""
	}
	cfg.Usenet.ArchivePasswords = nil
	cfg.SMB.Password = ""
	cfg.Mount.ExternalRclone.RCPassword = ""
	cfg.Plex.Token = ""
	cfg.Strm.Secret = ""
	cfg.WebhookToken = ""
	cfg.Notifications.WebhookURL = ""
	cfg.Notifications.CallbackURL = ""
	cfg.DiscordWebhook = ""
	cfg.CallbackURL = ""
	cfg.SessionSecret = ""
}

func (s *Server) handleUpdateConfig(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxConfigBodyBytes))
	if err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}

	var (
		previous config.Config
		before   []byte
		invalid  bool
	)
	// The whole save runs on a private copy of the current config, under the
	// config lock: a second save cannot slip in between the merge and the
	// write. Nothing in the callback may call config.Get or config.Update.
	shownArrs := s.takeShownArrs()
	updated, err := config.Update(func(current *config.Config) error {
		// The settings page was built from this list, so the save is laid over
		// it: an Arr the page showed and the save leaves out was deleted there.
		if shownArrs != nil {
			current.Arrs = shownArrs
		}
		snapshot, err := json.Marshal(current)
		if err != nil {
			return fmt.Errorf("Failed to read current config: %w", err)
		}
		// The form sends only the settings it has inputs for. Lay it over the
		// current config so every other setting keeps its value instead of
		// resetting.
		merged, err := config.MergeJSON(snapshot, body)
		if err != nil {
			invalid = true
			return fmt.Errorf("Invalid request body: %w", err)
		}
		var newConfig config.Config
		if err := json.Unmarshal(merged, &newConfig); err != nil {
			invalid = true
			return fmt.Errorf("Invalid request body: %w", err)
		}

		// Basic validation
		if newConfig.BindAddress == "" {
			newConfig.BindAddress = "0.0.0.0"
		}
		if newConfig.Port == "" {
			newConfig.Port = "8282"
		}
		if err := checkListenAddr(current, &newConfig); err != nil {
			invalid = true
			return err
		}
		newConfig.MigrateVirtualFolders()
		if err := newConfig.ValidateVirtualFolders(); err != nil {
			invalid = true
			return fmt.Errorf("Invalid virtual folders: %w", err)
		}
		if _, err := transport.ParseBlockedPeers(newConfig.Hearsay.BlockPrivatePeers, newConfig.Hearsay.Blocklist); err != nil {
			invalid = true
			return fmt.Errorf("Invalid hearsay blocklist: %w", err)
		}

		// Preserve fields that shouldn't be overwritten by frontend. The merge
		// above already keeps every key the form leaves out; the assignments below
		// predate it and stay as a second guard (Auth is json:"-", so the merge
		// cannot carry it). A regression in the merge shows in
		// TestHandleUpdateConfig_KeepsRepairSettingsTheFormDoesNotSend, not here.
		newConfig.Auth = current.GetAuth()
		newConfig.SessionSecret = current.SessionSecret
		// The frontend config form doesn't include use_auth or enable_webdav_auth,
		// so they would be zero-valued (false) in the decoded payload. Preserve
		// them from the current config so auth isn't silently disabled on every save.
		newConfig.UseAuth = current.UseAuth
		newConfig.EnableWebdavAuth = current.EnableWebdavAuth
		// The frontend never sends the STRM signing secret; a save must not
		// rotate it (rotation would invalidate every written .strm file).
		if newConfig.Strm.Secret == "" {
			newConfig.Strm.Secret = current.Strm.Secret
		}
		// The frontend settings form doesn't include webhook_token, so it would
		// be zero-valued (empty) in the decoded payload. Preserve it from the
		// current config the same way Auth is preserved above, so saving any other
		// setting doesn't silently disable Arr webhook authentication.
		newConfig.WebhookToken = current.WebhookToken
		// Saved by its own endpoint (handleUpdateWebhookTeardown), same reason.
		newConfig.ArrWebhookTeardown = current.ArrWebhookTeardown
		// The general settings form has no fields for these Repair knobs (they're
		// only ever set via the dedicated repair-config / overlay endpoints), so
		// they'd decode to zero-valued/"unset" here and get silently reset to
		// their defaults on every unrelated settings save - the same class of bug
		// that used to silently wipe the Arr webhook token.
		newConfig.Repair.PlaybackPadding = current.Repair.PlaybackPadding
		newConfig.Repair.Par2Repair = current.Repair.Par2Repair
		newConfig.Repair.Par2RepairOnSweep = current.Repair.Par2RepairOnSweep
		newConfig.Repair.PadMaxRunSegments = current.Repair.PadMaxRunSegments
		newConfig.Repair.PadMaxTotalSegments = current.Repair.PadMaxTotalSegments
		newConfig.Repair.PadMaxByteRatio = current.Repair.PadMaxByteRatio
		newConfig.Repair.Par2RepairMode = current.Repair.Par2RepairMode
		newConfig.Repair.Par2RepairMinSegments = current.Repair.Par2RepairMinSegments
		newConfig.Repair.PrecacheReadAhead = current.Repair.PrecacheReadAhead
		// Precache config (threshold/concurrency/next-episodes/max-bytes) has its
		// own dedicated save path (handleUpdatePrecacheConfig) - the general
		// settings form has no fields for it either, so without this it would
		// silently reset to defaults on every unrelated settings save, same bug
		// class as the Repair fields preserved above.
		newConfig.Precache = current.Precache
		// Plex has a dedicated endpoint (handleUpdatePlexConfig); preserve it here so
		// an unrelated settings save (e.g. editing an Arr) can't zero the Plex URL and
		// token, which silently opens the precache session gate. Same bug class as the
		// Precache/Repair preserves above.
		newConfig.Plex = current.Plex

		if err := newConfig.Backup.Validate(func(sc string) error {
			_, err := utils.ConvertToClockOrCronJobDef(sc)
			return err
		}); err != nil {
			invalid = true
			return err
		}

		if err := newConfig.ValidateRemoveStalledAfter(utils.ParseDuration); err != nil {
			invalid = true
			return err
		}
		if err := validateSettings(&newConfig); err != nil {
			invalid = true
			return err
		}

		keepUnsentArrWantedSearch(body, current.Arrs, newConfig.Arrs)
		if err := keepUnsentDebridKeys(body, current.Debrids, newConfig.Debrids); err != nil {
			invalid = true
			return fmt.Errorf("Invalid request body: %w", err)
		}
		if err := validateArrWantedSearch(newConfig.Arrs); err != nil {
			invalid = true
			return err
		}

		// Filter out empty or incomplete arrs
		validArrs := make([]config.Arr, 0, len(newConfig.Arrs))
		for _, a := range newConfig.Arrs {
			if a.Name != "" && a.Host != "" && a.Token != "" {
				validArrs = append(validArrs, a)
			}
		}
		newConfig.Arrs = validArrs

		// A config that fails Validate makes the install look new: every
		// page goes to the setup wizard. Refuse it, with the reason.
		if err := newConfig.Validate(); err != nil {
			invalid = true
			return err
		}

		// Update saves what the callback leaves in current. The save also
		// applies defaults, so the restart comparison below sees a
		// fully-normalized config on both sides.
		previous, before = *current, snapshot
		*current = newConfig
		return nil
	})
	if err != nil {
		if invalid {
			s.logger.Error().Err(err).Msg("Failed to decode config update request")
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.logger.Error().Err(err).Msg("Failed to save config")
		http.Error(w, "Error saving config: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Sync arr storage and apply what is live; a restart is needed only when
	// a field that requires it changed.
	s.logConfigChanges("settings", before, updated)
	restarted, err := s.manager.ApplySavedConfig(&previous, updated)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if restarted {
		go s.Restart()
	}

	utils.JSONResponse(w, map[string]any{"status": "success", "restarted": restarted}, http.StatusOK)
}

// keepUnsentDebridKeys gives each posted debrid every key the request left
// out, from the live entry with the same name. config.MergeJSON replaces
// arrays whole, and the Settings card has inputs for only some keys, so
// without this a save reset the rest: the torrent limit, the worker count
// and the deprecated per-debrid folder, rclone and directory settings. A
// key the request sends, even as zero or empty, replaces the live value.
// next is the decoded debrids list, index-aligned with body's.
func keepUnsentDebridKeys(body []byte, live, next []config.Debrid) error {
	var patch struct {
		Debrids []map[string]stdjson.RawMessage `json:"debrids"`
	}
	if err := stdjson.Unmarshal(body, &patch); err != nil || patch.Debrids == nil || len(patch.Debrids) != len(next) {
		return nil // no debrids posted: the merge kept the live list
	}
	byName := make(map[string]config.Debrid, len(live))
	for _, d := range live {
		if _, seen := byName[d.Name]; !seen {
			byName[d.Name] = d
		}
	}
	for i, sent := range patch.Debrids {
		old, ok := byName[next[i].Name]
		if !ok {
			continue
		}
		raw, err := stdjson.Marshal(old)
		if err != nil {
			return err
		}
		var keys map[string]stdjson.RawMessage
		if err := stdjson.Unmarshal(raw, &keys); err != nil {
			return err
		}
		for k, v := range sent {
			keys[k] = v
		}
		if raw, err = stdjson.Marshal(keys); err != nil {
			return err
		}
		var d config.Debrid
		if err := stdjson.Unmarshal(raw, &d); err != nil {
			return fmt.Errorf("debrid %q: %w", next[i].Name, err)
		}
		next[i] = d
	}
	return nil
}

// checkListenAddr refuses a port outside 1-65535 and, when the bind address
// or port changed, an address that cannot be bound (the address alone when
// only it changed). Both are cold settings: the save restarts the server on
// them at once, and a server that cannot listen leaves no Settings page to
// undo the change.
func checkListenAddr(current, next *config.Config) error {
	if p, err := strconv.Atoi(next.Port); err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("invalid port %q: must be 1-65535", next.Port)
	}
	bind := func(c *config.Config) string {
		if c.BindAddress == "" {
			return "0.0.0.0"
		}
		return c.BindAddress
	}
	if bind(next) == bind(current) && next.Port == current.Port {
		return nil
	}
	port := next.Port
	if port == current.Port {
		// The running server holds this port, and on Linux a wildcard
		// listener conflicts with any address on the same port: try the
		// new address alone on a spare port.
		port = "0"
	}
	addr := listenAddr(bind(next), port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("cannot listen on %s: %w", addr, err)
	}
	return ln.Close()
}

// takeShownArrs returns the Arr list the last settings read returned, once.
//
// That list is the saved Arrs plus the ones only runtime storage knows
// (auto-detected since the last save). A settings read used to write it into
// the shared config, which is how a save knew what the page had shown; the
// config is a read-only snapshot now, so the list is kept here instead and
// handed to the next save. A save without a settings read before it (an API
// client posting a few keys) gets nil and works from the saved list alone,
// so it never drops an Arr the page did not show.
func (s *Server) takeShownArrs() []config.Arr {
	s.shownArrsMu.Lock()
	defer s.shownArrsMu.Unlock()
	shown := s.shownArrs
	s.shownArrs = nil
	return shown
}

// maxConfigBodyBytes bounds a settings save's request body.
const maxConfigBodyBytes = 4 << 20

// logConfigChanges logs which config keys a save changed - names only, never
// values (the config holds tokens and passwords). On a production install Repair was
// switched off by a save on 2026-09-16 and nothing recorded which save or
// which field.
func (s *Server) logConfigChanges(source string, before []byte, after *config.Config) {
	now, err := json.Marshal(after)
	if err != nil {
		return
	}
	changed, err := config.ChangedJSONKeys(before, now)
	if err != nil || len(changed) == 0 {
		return
	}
	s.logger.Info().Str("source", source).Strs("changed_keys", changed).Msg("Settings saved")
	if slices.Contains(changed, "repair.enabled") && !after.Repair.Enabled {
		s.logger.Warn().Str("source", source).Msg("Settings save turned Repair off: no scheduled sweep until it is enabled again")
	}
}

func (s *Server) handlePreviewVirtualFolder(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Folder config.VirtualFolder `json:"folder"`
		Limit  int                  `json:"limit"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	config.NormalizeVirtualFolder(&req.Folder)
	if err := config.ValidateVirtualFolder(req.Folder, config.Get().VirtualFolderReservedNames()); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	total, samples, err := s.manager.PreviewVirtualFolder(req.Folder, req.Limit)
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to preview virtual folder")
		http.Error(w, "Failed to preview virtual folder: "+err.Error(), http.StatusInternalServerError)
		return
	}
	utils.JSONResponse(w, map[string]any{
		"total":   total,
		"samples": samples,
	}, http.StatusOK)
}

func (s *Server) handleStrmRegenerate(w http.ResponseWriter, r *http.Request) {
	if !config.Get().Strm.Active() {
		http.Error(w, "STRM is disabled or has no path configured", http.StatusBadRequest)
		return
	}
	s.manager.Strm().SweepAsync("regenerate")
	utils.JSONResponse(w, map[string]string{"status": "started"}, http.StatusAccepted)
}

func (s *Server) handleGetRepairConfig(w http.ResponseWriter, r *http.Request) {
	utils.JSONResponse(w, map[string]any{
		"repair":   config.Get().Repair,
		"defaults": config.RepairPolicyDefaults(),
	}, http.StatusOK)
}

func (s *Server) handleUpdateRepairConfig(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	before, err := json.Marshal(cfg)
	if err != nil {
		http.Error(w, "Failed to read current config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	current, err := json.Marshal(cfg.Repair)
	if err != nil {
		http.Error(w, "Failed to read current repair config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxConfigBodyBytes))
	if err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	// The Repair page's forms each send their own fields; the rest of the
	// repair settings keep their live values (see config.MergeJSON).
	merged, err := config.MergeJSON(current, body)
	if err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	var req config.RepairConfig
	if err := json.Unmarshal(merged, &req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}

	if req.Enabled {
		if strings.TrimSpace(req.Schedule) == "" {
			http.Error(w, "Schedule is required when repair is enabled", http.StatusBadRequest)
			return
		}
		if _, err := utils.ConvertToJobDef(req.Schedule); err != nil {
			http.Error(w, fmt.Sprintf("Invalid schedule: %v", err), http.StatusBadRequest)
			return
		}
		if req.RecheckInterval != "" {
			if _, err := utils.ParseDuration(req.RecheckInterval); err != nil {
				http.Error(w, fmt.Sprintf("Invalid recheck_interval: %v", err), http.StatusBadRequest)
				return
			}
		}
		if req.Source != "" && req.Source != config.RepairSourceArr && req.Source != config.RepairSourceManaged {
			http.Error(w, "Invalid source (must be 'arr' or 'managed')", http.StatusBadRequest)
			return
		}
	}
	if req.NNTPConnectionPercent < 0 || req.NNTPConnectionPercent > 100 {
		http.Error(w, "Invalid nntp_connection_percent (must be between 0 and 100)", http.StatusBadRequest)
		return
	}
	if req.VerificationConnections < 0 || req.VerificationConnections > 500 {
		http.Error(w, "Invalid verification_connections (must be between 0 and 500)", http.StatusBadRequest)
		return
	}
	for _, f := range []struct{ name, value string }{
		{"decode_detect_bytes", req.DecodeDetectBytes},
		{"decode_head_bytes", req.DecodeHeadBytes},
	} {
		v := strings.TrimSpace(f.value)
		if v == "" {
			continue
		}
		if n, err := config.ParseSize(v); err != nil || n <= 0 {
			http.Error(w, fmt.Sprintf("Invalid %s (expected a size like \"3GB\")", f.name), http.StatusBadRequest)
			return
		}
	}
	switch req.Par2RepairMode {
	case "", config.Par2RepairModeAutoAll, config.Par2RepairModeAutoThreshold, config.Par2RepairModeManual:
	default:
		http.Error(w, "Invalid par2_repair_mode (must be 'auto_all', 'auto_threshold', or 'manual')", http.StatusBadRequest)
		return
	}

	var previous config.Config
	cfg, err = config.Update(func(next *config.Config) error {
		previous = *next
		next.Repair = req
		return nil
	})
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to save repair config")
		http.Error(w, "Failed to save config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	s.logConfigChanges("repair", before, cfg)

	// A few repair settings are fixed when the services are built (see
	// config.RequiresRestart); a change to one restarts them, as the main
	// settings save does. The reply is the saved repair settings plus
	// "restarted", which the page reads them from as before.
	if previous.RequiresRestart(cfg) {
		go s.Restart()
		utils.JSONResponse(w, repairConfigReply{cfg.Repair, true}, http.StatusOK)
		return
	}

	if svc := s.manager.Repair(); svc != nil {
		if err := svc.ApplyConfig(); err != nil {
			s.logger.Warn().Err(err).Msg("Failed to apply repair config")
			http.Error(w, "Saved, but failed to apply: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	utils.JSONResponse(w, repairConfigReply{cfg.Repair, false}, http.StatusOK)
}

// repairConfigReply is the repair settings save's reply: the saved settings,
// inline, and whether the save restarts the services.
type repairConfigReply struct {
	config.RepairConfig
	Restarted bool `json:"restarted"`
}

func (s *Server) handleGetPrecacheConfig(w http.ResponseWriter, r *http.Request) {
	utils.JSONResponse(w, config.Get().Precache, http.StatusOK)
}

// handleUpdatePrecacheConfig saves config.Precache - separate from
// handleUpdateRepairConfig because it's a sibling Config field, not part of
// RepairConfig (see PrecacheConfig's doc comment). The body is merged over
// the live settings (see config.MergeJSON), so a field the form doesn't send
// keeps its value instead of resetting.
func (s *Server) handleUpdatePrecacheConfig(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get()
	current, err := json.Marshal(cfg.Precache)
	if err != nil {
		http.Error(w, "Failed to read current precache config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxConfigBodyBytes))
	if err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	merged, err := config.MergeJSON(current, body)
	if err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	var req config.PrecacheConfig
	if err := json.Unmarshal(merged, &req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.PrecacheThresholdPercent < 0 || req.PrecacheThresholdPercent > 100 {
		http.Error(w, "Invalid precache_threshold_percent (must be between 1 and 100, or 0 for default)", http.StatusBadRequest)
		return
	}
	if req.PrecacheNextEpisodes != nil && (*req.PrecacheNextEpisodes < 0 || *req.PrecacheNextEpisodes > 50) {
		http.Error(w, "Invalid precache_next_episodes (must be between 0 and 50)", http.StatusBadRequest)
		return
	}

	cfg, err = config.Update(func(next *config.Config) error { next.Precache = req; return nil })
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to save precache config")
		http.Error(w, "Failed to save config: "+err.Error(), http.StatusInternalServerError)
		return
	}

	utils.JSONResponse(w, cfg.Precache, http.StatusOK)
}

// plexTokenPlaceholder stands in for config.PlexConfig.Token in every
// response that leaves the server, so the token itself is never sent back
// to the browser. handleUpdatePlexConfig and handlePlexTestConnection both
// treat it (or a blank field) as "unchanged - use the saved token".
const plexTokenPlaceholder = "********"

var errPlexTokenForNewURL = errors.New("enter the token for this server")

// samePlexURL reports whether two Plex URLs are the same server, ignoring
// trailing slashes. The stored token may go only to the stored URL.
func samePlexURL(a, b string) bool {
	return strings.TrimRight(strings.TrimSpace(a), "/") == strings.TrimRight(strings.TrimSpace(b), "/")
}

// handleGetPlexConfig returns config.Plex (see PlexConfig's doc comment)
// with Token shadowed by plexTokenPlaceholder when set, so the repair page
// can render "token is set" without the token ever reaching the browser.
func (s *Server) handleGetPlexConfig(w http.ResponseWriter, r *http.Request) {
	cfg := config.Get().Plex
	if cfg.Token != "" {
		cfg.Token = plexTokenPlaceholder
	}
	utils.JSONResponse(w, cfg, http.StatusOK)
}

// handleUpdatePlexConfig saves config.Plex - its own dedicated endpoint,
// like repair/precache, rather than a field on the general settings form,
// so an unrelated settings save can't silently reset it (same bug class as
// the Repair/Precache preserve block in handleUpdateConfig). Token is
// write-only: a blank field or the plexTokenPlaceholder echoed back by
// handleGetPlexConfig leaves the saved token untouched, mirroring Auth's
// preserve-on-blank handling above.
func (s *Server) handleUpdatePlexConfig(w http.ResponseWriter, r *http.Request) {
	var req config.PlexConfig
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}

	switch req.ReapMode {
	case config.PlexReapOff, config.PlexReapDryRun, config.PlexReapOn, "":
	default:
		http.Error(w, "invalid plex_reap_mode: "+string(req.ReapMode), http.StatusBadRequest)
		return
	}
	cfg, err := config.Update(func(next *config.Config) error {
		if req.Token == "" || req.Token == plexTokenPlaceholder {
			if !samePlexURL(req.URL, next.Plex.URL) {
				return errPlexTokenForNewURL
			}
			req.Token = next.Plex.Token
		}
		if req.ReapMode == "" {
			// An older page that doesn't send the field keeps the saved mode.
			req.ReapMode = next.Plex.ReapMode
		}
		next.Plex = req
		return nil
	})
	if errors.Is(err, errPlexTokenForNewURL) {
		http.Error(w, errPlexTokenForNewURL.Error(), http.StatusBadRequest)
		return
	}
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to save plex config")
		http.Error(w, "Failed to save config: "+err.Error(), http.StatusInternalServerError)
		return
	}

	resp := cfg.Plex
	if resp.Token != "" {
		resp.Token = plexTokenPlaceholder
	}
	utils.JSONResponse(w, resp, http.StatusOK)
}

// handlePlexTestConnection probes a Plex server's /status/sessions endpoint
// with the url/token from the request body (not the saved config, mirroring
// handleSpeedTest) so the repair page's "Test connection" button can
// validate settings before they're saved. A plexTokenPlaceholder token
// falls back to the saved one so "Test" works without re-typing it.
// handlePlexReapStatus reports the reaper's mode, pending jobs, recent
// decisions and backlog scan.
func (s *Server) handlePlexReapStatus(w http.ResponseWriter, r *http.Request) {
	reaper := s.manager.PlexReaper()
	if reaper == nil {
		utils.JSONResponse(w, manager.PlexReapStatus{}, http.StatusOK)
		return
	}
	utils.JSONResponse(w, reaper.Status(), http.StatusOK)
}

// handlePlexReapScan starts a backlog scan (read-only; nothing is removed).
func (s *Server) handlePlexReapScan(w http.ResponseWriter, r *http.Request) {
	reaper := s.manager.PlexReaper()
	if reaper == nil || !config.Get().Plex.Enabled() {
		http.Error(w, "Plex is not configured", http.StatusBadRequest)
		return
	}
	if !reaper.StartScan() {
		http.Error(w, "A scan is already running", http.StatusConflict)
		return
	}
	utils.JSONResponse(w, map[string]any{"started": true}, http.StatusAccepted)
}

// handlePlexReapApply removes the stale versions of chosen backlog items
// (rating_keys; empty = every reapable one), re-checking every guard first.
// Refused while the post-restore hold is on, and preceded by a safety
// snapshot like the other destructive actions.
func (s *Server) handlePlexReapApply(w http.ResponseWriter, r *http.Request) {
	reaper := s.manager.PlexReaper()
	if reaper == nil || !config.Get().Plex.Enabled() {
		http.Error(w, "Plex is not configured", http.StatusBadRequest)
		return
	}
	var req struct {
		RatingKeys []string `json:"rating_keys"`
	}
	if r.ContentLength != 0 {
		if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
			return
		}
	}
	if s.manager.PostRestoreHold() {
		utils.JSONResponse(w, map[string]string{"error": "the post-restore hold is on; release it on the Backups page first"}, http.StatusConflict)
		return
	}
	if s.preActionRefused(w, r, backup.ActionPlexReapApply) {
		return
	}
	if !reaper.StartApply(req.RatingKeys) {
		http.Error(w, "A scan or apply is already running", http.StatusConflict)
		return
	}
	utils.JSONResponse(w, map[string]any{"started": true}, http.StatusAccepted)
}

// handleUpdateWebhookTeardown saves ArrWebhookTeardown on its own, like the
// webhook token, so the general settings form can't reset it.
func (s *Server) handleUpdateWebhookTeardown(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Enabled && config.Get().WebhookToken == "" {
		http.Error(w, "generate a webhook token first", http.StatusBadRequest)
		return
	}
	cfg, err := config.Update(func(next *config.Config) error {
		next.ArrWebhookTeardown = req.Enabled
		return nil
	})
	if err != nil {
		http.Error(w, "Failed to save config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	utils.JSONResponse(w, map[string]any{"enabled": cfg.ArrWebhookTeardown}, http.StatusOK)
}

func (s *Server) handlePlexTestConnection(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL   string `json:"url"`
		Token string `json:"token"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.URL == "" {
		http.Error(w, "url is required", http.StatusBadRequest)
		return
	}
	if req.Token == "" || req.Token == plexTokenPlaceholder {
		stored := config.Get().Plex
		if !samePlexURL(req.URL, stored.URL) {
			http.Error(w, errPlexTokenForNewURL.Error(), http.StatusBadRequest)
			return
		}
		req.Token = stored.Token
	}

	if err := manager.TestPlexConnection(config.PlexConfig{URL: req.URL, Token: req.Token}); err != nil {
		utils.JSONResponse(w, map[string]any{"ok": false, "error": err.Error()}, http.StatusOK)
		return
	}
	utils.JSONResponse(w, map[string]any{"ok": true}, http.StatusOK)
}

func (s *Server) handleRepairStatus(w http.ResponseWriter, r *http.Request) {
	svc := s.manager.Repair()
	if svc == nil {
		utils.JSONResponse(w, manager.RepairStatus{}, http.StatusOK)
		return
	}
	utils.JSONResponse(w, svc.Status(), http.StatusOK)
}

// handlePrecacheStatus reports the read-ahead / next-episode precache
// feature's live config and state (see Manager.PrecacheStatus) for the
// repair/overlay GUI's summary.
func (s *Server) handlePrecacheStatus(w http.ResponseWriter, r *http.Request) {
	utils.JSONResponse(w, s.manager.PrecacheStatus(), http.StatusOK)
}

// PrecachePurgeResult is the response for handlePurgeIncompletePrecache -
// see Precache.PurgeIncomplete.
type PrecachePurgeResult struct {
	Deleted         []string          `json:"deleted"`
	SkippedInflight []string          `json:"skipped_inflight"`
	Failed          []PurgeFailureDTO `json:"failed"`
	FreedBytes      int64             `json:"freed_bytes"`
}

// PurgeFailureDTO mirrors manager.PurgeFailure for the API response.
type PurgeFailureDTO struct {
	Name   string `json:"name"`
	Reason string `json:"reason"`
}

// handlePurgeIncompletePrecache clears precache entries whose DFS cache
// coverage never reached 1.0 (abandoned read-aheads, episodes precached but
// never watched, etc). Defaults to a dry run - pass ?execute=true to actually
// delete. Entries with a burst currently writing into them are always
// skipped (see Precache.InflightHas), dry-run or not, so the preview matches
// what an execute=true call would really do.
func (s *Server) handlePurgeIncompletePrecache(w http.ResponseWriter, r *http.Request) {
	execute, _ := strconv.ParseBool(strings.TrimSpace(r.URL.Query().Get("execute")))
	deleted, skippedInflight, failed, freedBytes, err := s.manager.PurgeIncompletePrecache(execute)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	failedDTO := make([]PurgeFailureDTO, 0, len(failed))
	for _, f := range failed {
		failedDTO = append(failedDTO, PurgeFailureDTO{Name: f.Name, Reason: f.Reason})
	}
	utils.JSONResponse(w, PrecachePurgeResult{
		Deleted:         deleted,
		SkippedInflight: skippedInflight,
		Failed:          failedDTO,
		FreedBytes:      freedBytes,
	}, http.StatusOK)
}

// handleRescanPrecache re-runs the on-disk cache scan so entries cached
// after startup - a fresh import, or Plex reading a file during intro
// detection or a library scan - show up in the readiness table without
// waiting for a restart. See Precache.Rescan.
func (s *Server) handleRescanPrecache(w http.ResponseWriter, r *http.Request) {
	s.manager.RescanPrecache()
	utils.JSONResponse(w, map[string]bool{"ok": true}, http.StatusOK)
}

// handlePausePrecache sets or clears the precache feature's global runtime
// pause (see Manager.SetPrecachePaused) - halting new read-ahead/next-episode
// bursts from starting without touching the saved read-ahead setting.
// Anything already downloading finishes; the pause itself is in-memory only
// and clears on restart.
func (s *Server) handlePausePrecache(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Paused bool `json:"paused"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	s.manager.SetPrecachePaused(req.Paused)
	utils.JSONResponse(w, map[string]bool{"paused": req.Paused}, http.StatusOK)
}

// handlePausePrecacheEntry sets or clears the runtime pause for one
// (info_hash,filename) pair (see Manager.SetPrecacheEntryPaused).
func (s *Server) handlePausePrecacheEntry(w http.ResponseWriter, r *http.Request) {
	var req struct {
		InfoHash string `json:"info_hash"`
		Filename string `json:"filename"`
		Paused   bool   `json:"paused"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	req.InfoHash = strings.TrimSpace(req.InfoHash)
	req.Filename = strings.TrimSpace(req.Filename)
	if req.InfoHash == "" || req.Filename == "" {
		http.Error(w, "info_hash and filename are required", http.StatusBadRequest)
		return
	}
	s.manager.SetPrecacheEntryPaused(req.InfoHash, req.Filename, req.Paused)
	utils.JSONResponse(w, map[string]bool{"paused": req.Paused}, http.StatusOK)
}

func (s *Server) handleRunRepair(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IgnoreLastChecked bool   `json:"ignore_last_checked,omitempty"`
		Force             bool   `json:"force,omitempty"`
		AutoRepair        *bool  `json:"auto_repair,omitempty"`
		UnrestrictLink    bool   `json:"unrestrict_link,omitempty"`
		Protocol          string `json:"protocol,omitempty"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil && err != io.EOF {
			http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
			return
		}
	}
	ignoreLastChecked := req.IgnoreLastChecked || req.Force
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("ignore_last_checked"))) {
	case "1", "true", "yes", "on":
		ignoreLastChecked = true
	}
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("force"))) {
	case "1", "true", "yes", "on":
		ignoreLastChecked = true
	}
	autoRepair := req.AutoRepair
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("auto_repair"))) {
	case "1", "true", "yes", "on":
		v := true
		autoRepair = &v
	case "0", "false", "no", "off":
		v := false
		autoRepair = &v
	}
	unrestrictLink := req.UnrestrictLink
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("unrestrict_link"))) {
	case "1", "true", "yes", "on":
		unrestrictLink = true
	case "0", "false", "no", "off":
		unrestrictLink = false
	}
	protocolScope := strings.ToLower(strings.TrimSpace(req.Protocol))
	if queryProtocol := strings.TrimSpace(r.URL.Query().Get("protocol")); queryProtocol != "" {
		protocolScope = strings.ToLower(queryProtocol)
	}
	switch protocolScope {
	case "", "all", "both", "torrent", "nzb":
		if protocolScope == "both" {
			protocolScope = "all"
		}
	default:
		http.Error(w, "Invalid protocol; expected all, torrent, or nzb", http.StatusBadRequest)
		return
	}

	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	id, err := svc.RunNow(manager.RepairRunOptions{
		IgnoreLastChecked: ignoreLastChecked,
		AutoRepair:        autoRepair,
		UnrestrictLink:    unrestrictLink,
		ProtocolScope:     protocolScope,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	utils.JSONResponse(w, map[string]string{"run_id": id}, http.StatusOK)
}

func (s *Server) handleStopRepair(w http.ResponseWriter, r *http.Request) {
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	if err := svc.StopRun(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleListRepairRuns(w http.ResponseWriter, r *http.Request) {
	runs, err := s.manager.Storage().ListRepairRuns()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	utils.JSONResponse(w, runs, http.StatusOK)
}

func (s *Server) handleGetRepairRun(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if id == "" {
		http.Error(w, "No run ID provided", http.StatusBadRequest)
		return
	}
	run, err := s.manager.Storage().GetRepairRun(id)
	if err != nil {
		http.Error(w, "Run not found", http.StatusNotFound)
		return
	}
	utils.JSONResponse(w, run, http.StatusOK)
}

func (s *Server) handleClearRepairRuns(w http.ResponseWriter, r *http.Request) {
	if s.preActionRefused(w, r, backup.ActionClearRepairRuns) {
		return
	}
	if err := s.manager.Storage().ClearRepairRuns(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleListEntryHealth(w http.ResponseWriter, r *http.Request) {
	statusFilter := strings.TrimSpace(r.URL.Query().Get("status"))
	out := make([]*storage.EntryHealth, 0)
	_ = s.manager.Storage().ForEachEntryHealth(func(state *storage.EntryHealth) error {
		if statusFilter != "" && string(state.Status) != statusFilter {
			return nil
		}
		// A health record's backing entry can be deleted through a path that
		// leaves the record itself behind (see Manager.EntryNameHasBackingEntry) -
		// never show a record for something that no longer exists.
		if !s.manager.EntryNameHasBackingEntry(state.EntryName) {
			return nil
		}
		out = append(out, state)
		return nil
	})
	sort.Slice(out, func(i, j int) bool {
		return out[i].EntryName < out[j].EntryName
	})
	utils.JSONResponse(w, out, http.StatusOK)
}

func (s *Server) handleGetEntryHealth(w http.ResponseWriter, r *http.Request) {
	name := utils.PathUnescape(chi.URLParam(r, "name"))
	if name == "" {
		http.Error(w, "No entry name provided", http.StatusBadRequest)
		return
	}
	state, err := s.manager.Storage().GetEntryHealth(name)
	if err != nil {
		http.Error(w, "Entry health not found", http.StatusNotFound)
		return
	}
	utils.JSONResponse(w, s.healthWithLiveDamage(state), http.StatusOK)
}

// entryHealthView is a health record as served, with the overlay's live
// damage for the entry beside it.
type entryHealthView struct {
	*storage.EntryHealth
	PendingDeadSegments int  `json:"pending_dead_segments,omitempty"`
	Par2Terminal        bool `json:"par2_terminal,omitempty"`
}

// healthWithLiveDamage returns state as served. A record is written only by
// a probe, and nothing a read pads or PAR2 decides updates it, so a file
// that took damage since reads "healthy" until the next probe, days later.
// While the overlay holds unrepaired damage for the entry, a stored
// "healthy" is served as "stale" with the pending count; the stored record
// is unchanged.
func (s *Server) healthWithLiveDamage(state *storage.EntryHealth) any {
	if state == nil {
		return state
	}
	return healthView(state, s.manager.EntryDamage(state.EntryName))
}

func healthView(state *storage.EntryHealth, d manager.EntryDamage) any {
	if d.PendingDeadSegments == 0 {
		return state
	}
	view := *state
	if view.Status == storage.HealthHealthy {
		view.Status = storage.HealthStale
	}
	return entryHealthView{EntryHealth: &view, PendingDeadSegments: d.PendingDeadSegments, Par2Terminal: d.Par2Terminal}
}

func (s *Server) handleRecheckMedia(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Arr         string `json:"arr"`
		MediaID     string `json:"media_id"`
		Fix         bool   `json:"fix"`
		ForceDecode bool   `json:"force_decode"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.MediaID) == "" {
		http.Error(w, "media_id is required", http.StatusBadRequest)
		return
	}
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	run, err := svc.RecheckMedia(s.manager.Context(), strings.TrimSpace(req.Arr), strings.TrimSpace(req.MediaID), manager.MediaIDAny, req.Fix, req.ForceDecode)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		// Returning the run record (when present) gives the caller the
		// failure detail captured in storage as well as the message.
		if run != nil {
			utils.JSONResponse(w, map[string]any{
				"error": err.Error(),
				"run":   run,
			}, status)
			return
		}
		http.Error(w, err.Error(), status)
		return
	}
	utils.JSONResponse(w, run, http.StatusOK)
}

func (s *Server) handleRecheckEntry(w http.ResponseWriter, r *http.Request) {
	name := utils.PathUnescape(chi.URLParam(r, "name"))
	if name == "" {
		http.Error(w, "No entry name provided", http.StatusBadRequest)
		return
	}
	fix := r.URL.Query().Get("fix") == "true"
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	var wait time.Duration
	if raw := r.URL.Query().Get("wait"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			http.Error(w, "Invalid wait (a duration such as 90s)", http.StatusBadRequest)
			return
		}
		wait = min(d, maxRecheckWait)
	}
	state, err := svc.RecheckEntry(s.manager.Context(), name, fix)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if wait > 0 {
		// ?wait=<duration>: answer with the finished record, or 202 with the
		// in-progress reply (its active_run_id is the run to wait for) when the
		// recheck is still going.
		if svc.WaitRecheck(r.Context(), state.ActiveRunID, wait) {
			final, err := s.manager.Storage().GetEntryHealth(name)
			if err != nil || final == nil {
				http.Error(w, "Entry health not found: the recheck removed it", http.StatusNotFound)
				return
			}
			utils.JSONResponse(w, s.healthWithLiveDamage(final), http.StatusOK)
			return
		}
		utils.JSONResponse(w, state, http.StatusAccepted)
		return
	}
	utils.JSONResponse(w, state, http.StatusOK)
}

// maxRecheckWait caps how long a recheck request with ?wait= holds the
// connection.
const maxRecheckWait = 10 * time.Minute

// repairRowIDs is what the Repair page showed for each row it acts on: per
// entry name, the info hashes of the files listed under it (broken files for
// Fix and Clear, unverified files for Replace).
type repairRowIDs map[string][]string

func brokenFileIDs(h *storage.EntryHealth) []string {
	ids := make([]string, 0, len(h.BrokenFiles))
	for _, f := range h.BrokenFiles {
		ids = append(ids, f.InfoHash)
	}
	return ids
}

func unverifiedFileIDs(h *storage.EntryHealth) []string {
	ids := make([]string, 0, len(h.UnverifiedFiles))
	for _, f := range h.UnverifiedFiles {
		ids = append(ids, f.InfoHash)
	}
	return ids
}

// idSet is ids trimmed, without empties and duplicates, sorted: the files of
// one entry often share one hash, and the order is not part of the identity.
func idSet(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id = strings.TrimSpace(id); id != "" {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// refuseStaleRepairRows checks the named rows of a delete, clear or re-grab
// request against their records before anything is acted on. A record whose
// files now carry other ids than the page showed was re-grabbed or checked
// again since the page loaded, and acting by name would act on that other
// copy: one such name refuses the whole request with 409 listing them, and
// nothing is done. A name sent without ids (a page from an older build), or
// whose record's files carry none, is acted on by name with one WARN for the
// request. A name with no record passes: the action skips it. No names means
// every entry, with no row to check.
func (s *Server) refuseStaleRepairRows(w http.ResponseWriter, action string, names []string, sent repairRowIDs, fileIDs func(*storage.EntryHealth) []string) bool {
	shown := make(map[string][]string, len(sent))
	for name, ids := range sent {
		shown[strings.TrimSpace(name)] = ids
	}
	var stale, unsent, unchecked []string
	for _, name := range names {
		if name = strings.TrimSpace(name); name == "" {
			continue
		}
		want, ok := shown[name]
		if !ok {
			unsent = append(unsent, name)
			continue
		}
		h, err := s.manager.Storage().GetEntryHealth(name)
		if errors.Is(err, appendstore.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			http.Error(w, fmt.Sprintf("Could not read the repair record of %s, nothing was done: %v", name, err), http.StatusInternalServerError)
			return true
		}
		have := idSet(fileIDs(h))
		switch {
		case len(have) == 0:
			unchecked = append(unchecked, name)
		case !slices.Equal(have, idSet(want)):
			stale = append(stale, name)
		}
	}
	if len(stale) > 0 {
		http.Error(w, "Changed since the page loaded (re-grabbed or checked again), nothing was done. Reload and try again: "+strings.Join(stale, ", "), http.StatusConflict)
		return true
	}
	if len(unsent) > 0 {
		s.logger.Warn().Str("action", action).Strs("entries", unsent).
			Msg("Repair request names entries without the file ids its page showed (a page from an older build?), so it acts by name; a later release will refuse such requests")
	}
	if len(unchecked) > 0 {
		s.logger.Warn().Str("action", action).Strs("entries", unchecked).
			Msg("Repair request acts by name: these records list no file ids to check the copy against")
	}
	return false
}

// handleFixBroken kicks off the Arr delete + re-search pass on currently
// broken entries. Body: {"names": ["...", ...], "ids": {"<name>": ["<info
// hash>", ...]}}; ids are the broken files' info hashes the page showed (see
// refuseStaleRepairRows). Empty/missing names ⇒ fix every broken entry in
// storage.
func (s *Server) handleFixBroken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Names []string     `json:"names,omitempty"`
		IDs   repairRowIDs `json:"ids,omitempty"`
	}
	// Body is optional; ignore decode errors for empty / missing bodies.
	if r.Body != nil && r.ContentLength != 0 {
		if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
			return
		}
	}
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	if s.refuseStaleRepairRows(w, backup.ActionFixBroken, req.Names, req.IDs, brokenFileIDs) {
		return
	}
	if s.preActionRefused(w, r, backup.ActionFixBroken) {
		return
	}
	run, err := svc.FixBroken(s.manager.Context(), req.Names)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	utils.JSONResponse(w, run, http.StatusOK)
}

// handleListDebridGone lists torrent entries no configured debrid can serve
// (their debrid is gone from config, or re-insertion gave up) and what a bulk
// fix would do with each: delete the orphans no Arr points at, re-grab the
// rest. Lists every Arr's library first, so it takes about a minute.
// ?limit=N caps both name lists (default 50); totals always cover every entry.
func (s *Server) handleListDebridGone(w http.ResponseWriter, r *http.Request) {
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	res, err := svc.FindDebridGone(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 50
	}
	res.Entries = res.Entries[:min(limit, len(res.Entries))]
	res.Orphans = res.Orphans[:min(limit, len(res.Orphans))]
	utils.JSONResponse(w, res, http.StatusOK)
}

// handleFixDebridGone runs one bulk batch over unservable torrent entries.
// With ?delete=1 it deletes up to ?delete_limit=N (default 200) orphans no
// Arr points at; it then marks up to ?limit=N (default 50) entries an Arr
// still points at broken and runs Fix broken on them: delete, blocklist and
// re-search through their Arr. 409 while another repair run is active.
func (s *Server) handleFixDebridGone(w http.ResponseWriter, r *http.Request) {
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	q := r.URL.Query()
	opts := manager.DebridGoneFixOptions{Delete: q.Get("delete") == "1" || q.Get("delete") == "true"}
	opts.Limit, _ = strconv.Atoi(q.Get("limit"))
	opts.DeleteLimit, _ = strconv.Atoi(q.Get("delete_limit"))
	if s.preActionRefused(w, r, backup.ActionFixDebridGone) {
		return
	}
	res, err := svc.FixDebridGone(s.manager.Context(), opts)
	if err != nil && res.Deleted > 0 {
		// The deletes happened; report them with why the re-grab did not start.
		res.Error = err.Error()
		err = nil
	}
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	utils.JSONResponse(w, res, http.StatusOK)
}

// handleListUnverified lists healthy entries with a file the last probe could
// not verify, each file with its reason (storage.EntryHealth.UnverifiedFiles).
func (s *Server) handleListUnverified(w http.ResponseWriter, r *http.Request) {
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	list, err := svc.ListUnverified()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if list == nil {
		list = []*storage.EntryHealth{}
	}
	utils.JSONResponse(w, list, http.StatusOK)
}

// handleReplaceUnverified re-grabs the replaceable files (tail truncated,
// volumes out of order) of unverified
// entries without blocklisting their releases. Body: {"names": [...],
// "ids": {"<name>": [...]}, "limit": N, "force": bool}; ids are the
// unverified files' info hashes the page showed (see refuseStaleRepairRows);
// no names means every such entry, limit defaults to 25; force re-grabs a
// posting the Arr brought back after a re-grab away from it (listed as
// deferred otherwise). 409 while another repair run is active.
func (s *Server) handleReplaceUnverified(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Names []string     `json:"names,omitempty"`
		IDs   repairRowIDs `json:"ids,omitempty"`
		Limit int          `json:"limit,omitempty"`
		Force bool         `json:"force,omitempty"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
			return
		}
	}
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	if s.refuseStaleRepairRows(w, backup.ActionReplaceUnverified, req.Names, req.IDs, unverifiedFileIDs) {
		return
	}
	if s.preActionRefused(w, r, backup.ActionReplaceUnverified) {
		return
	}
	res, err := svc.ReplaceUnverified(s.manager.Context(), req.Names, req.Limit, req.Force)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	utils.JSONResponse(w, res, http.StatusOK)
}

// handleClearBroken clears currently broken files without asking the Arr to
// re-search for replacements. Body: {"names": ["...", ...], "ids": {"<name>":
// [...]}}; ids are the broken files' info hashes the caller saw (see
// refuseStaleRepairRows). Empty/missing names ⇒ clear every broken entry in
// storage.
func (s *Server) handleClearBroken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Names []string     `json:"names,omitempty"`
		IDs   repairRowIDs `json:"ids,omitempty"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
			return
		}
	}
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	if s.refuseStaleRepairRows(w, backup.ActionClearBroken, req.Names, req.IDs, brokenFileIDs) {
		return
	}
	if s.preActionRefused(w, r, backup.ActionClearBroken) {
		return
	}
	run, err := svc.ClearBroken(s.manager.Context(), req.Names)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	utils.JSONResponse(w, run, http.StatusOK)
}

// handleClearSuperseded checks every currently-broken entry against the
// configured Arrs and clears whichever ones the library has already
// replaced with a working copy, without touching anything the Arrs still
// reference. Returns a JSON summary for the UI to toast. A failure to build
// the Arr reference set clears nothing and is reported as 502, since a
// partial/failed Arr lookup must never be treated as "nothing is referenced".
func (s *Server) handleClearSuperseded(w http.ResponseWriter, r *http.Request) {
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	if s.preActionRefused(w, r, backup.ActionClearSuperseded) {
		return
	}
	result, err := svc.ClearSuperseded(s.manager.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	utils.JSONResponse(w, result, http.StatusOK)
}

func (s *Server) handleClearRepairState(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Statuses []string `json:"statuses"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body: "+err.Error(), http.StatusBadRequest)
		return
	}

	statuses := make([]storage.HealthStatus, 0, len(req.Statuses))
	for _, raw := range req.Statuses {
		status, ok := parseRepairHealthStatus(raw)
		if !ok {
			http.Error(w, "Invalid repair health status: "+raw, http.StatusBadRequest)
			return
		}
		statuses = append(statuses, status)
	}
	if len(statuses) == 0 {
		http.Error(w, "At least one status is required", http.StatusBadRequest)
		return
	}

	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	if s.preActionRefused(w, r, backup.ActionClearRepairState) {
		return
	}
	result, err := svc.ClearStates(statuses)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	utils.JSONResponse(w, result, http.StatusOK)
}

// handleClearDecodeVerification zeroes the DecodeVerifiedAt,
// DecodeVerifiedFingerprint and DecodeVerifiedCoverage fields on all
// EntryHealth records. Each entry is decoded again at its next check; this does
// not make any entry due sooner.
func (s *Server) handleClearDecodeVerification(w http.ResponseWriter, r *http.Request) {
	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}
	if s.preActionRefused(w, r, backup.ActionClearDecodeVerification) {
		return
	}
	cleared, err := svc.ClearDecodeVerification()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	utils.JSONResponse(w, map[string]any{"cleared": cleared}, http.StatusOK)
}

func parseRepairHealthStatus(raw string) (storage.HealthStatus, bool) {
	switch storage.HealthStatus(strings.ToLower(strings.TrimSpace(raw))) {
	case storage.HealthHealthy:
		return storage.HealthHealthy, true
	case storage.HealthBroken:
		return storage.HealthBroken, true
	case storage.HealthRepairing:
		return storage.HealthRepairing, true
	case storage.HealthStale:
		return storage.HealthStale, true
	case storage.HealthUnknown:
		return storage.HealthUnknown, true
	case storage.HealthUnsupported:
		return storage.HealthUnsupported, true
	default:
		return "", false
	}
}

func (s *Server) handleRefreshAPIToken(w http.ResponseWriter, r *http.Request) {
	signedIn := s.validSession(r, config.Get())
	token, updated, err := s.refreshAPIToken()
	if errors.Is(err, errNoLogin) {
		s.sendJSONError(w, "No login is set up, so there is no API token to refresh", http.StatusConflict)
		return
	}
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to refresh API token")
		http.Error(w, "Failed to refresh token: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if signedIn {
		s.renewSession(w, r, updated, "")
	}

	utils.JSONResponse(w, map[string]any{
		"token":   token,
		"message": "API token refreshed successfully",
	}, http.StatusOK)
}

func (s *Server) handleUpdateAuth(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username        string `json:"username"`
		Password        string `json:"password"`
		ConfirmPassword string `json:"confirm_password"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Asked before the save, which makes the caller's session stale.
	signedIn := s.validSession(r, config.Get())

	// Check if trying to disable authentication (both empty)
	if req.Username == "" && req.Password == "" {
		// Disable authentication
		_, err := config.Update(func(next *config.Config) error {
			auth := next.GetAuth()
			if auth == nil {
				auth = &config.Auth{}
			}
			next.UseAuth = false
			auth.Username = ""
			auth.Password = ""
			return next.SaveAuth(auth)
		})
		if err != nil {
			s.logger.Error().Err(err).Msg("Failed to save auth config")
			http.Error(w, "Failed to save authentication settings", http.StatusInternalServerError)
			return
		}

		utils.JSONResponse(w, map[string]string{
			"message": "Authentication disabled successfully",
		}, http.StatusOK)
		return
	}

	// Validate required fields
	if req.Username == "" {
		http.Error(w, "Username is required", http.StatusBadRequest)
		return
	}
	if req.Password == "" {
		http.Error(w, "Password is required", http.StatusBadRequest)
		return
	}
	if req.Password != req.ConfirmPassword {
		http.Error(w, "Passwords do not match", http.StatusBadRequest)
		return
	}

	// Hash the password
	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to hash password")
		http.Error(w, "Failed to process password", http.StatusInternalServerError)
		return
	}

	// Update and save the auth settings, then the main config
	updated, err := config.Update(func(next *config.Config) error {
		// Switched on before the read: GetAuth returns nil with the login
		// off, and the stored API token would be replaced.
		next.UseAuth = true
		auth := next.GetAuth()
		auth.Username = req.Username
		auth.Password = string(hashedPassword)
		return next.SaveAuth(auth)
	})
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to save auth config")
		http.Error(w, "Failed to save authentication settings", http.StatusInternalServerError)
		return
	}
	if signedIn {
		s.renewSession(w, r, updated, req.Username)
	}

	utils.JSONResponse(w, map[string]string{
		"message": "Authentication settings updated successfully",
	}, http.StatusOK)
}
