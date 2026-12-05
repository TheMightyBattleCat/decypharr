package server

import (
	"cmp"
	"crypto/subtle"
	stdjson "encoding/json"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	json "github.com/bytedance/sonic"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// handleTautulli handles webhooks from Tautulli. When the payload includes a
// tvdb/tmdb id (or a generic media_id), the repair system runs a targeted
// recheck against that specific media — the v2 equivalent of v1's
// "media-id-scoped repair job". A tmdb_id is only asked of Radarr and a
// tvdb_id only of Sonarr; a media_id says neither, so it needs arr. When no
// media id is supplied the webhook falls back to a full manual sweep.
func (s *Server) handleTautulli(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Topic   string `json:"topic"`
		Arr     string `json:"arr,omitempty"`
		MediaID string `json:"media_id,omitempty"`
		TvdbID  string `json:"tvdb_id,omitempty"`
		TmdbID  string `json:"tmdb_id,omitempty"`
		Fix     bool   `json:"fix,omitempty"`
		// ForceDecode re-runs the full decode verification even on
		// fingerprint-clean entries. Omitted/false keeps the previous behavior.
		ForceDecode bool `json:"force_decode,omitempty"`
	}
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&payload); err != nil {
		s.logger.Error().Err(err).Msg("Failed to parse webhook body")
		http.Error(w, "Failed to parse webhook body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if payload.Topic != "tautulli" {
		http.Error(w, "Invalid topic", http.StatusBadRequest)
		return
	}

	svc := s.manager.Repair()
	if svc == nil {
		http.Error(w, "Repair service not available", http.StatusServiceUnavailable)
		return
	}

	arrName := strings.TrimSpace(payload.Arr)
	mediaID, kind := strings.TrimSpace(payload.MediaID), manager.MediaIDAny
	if mediaID != "" && arrName == "" {
		http.Error(w, "media_id needs arr; without it send tmdb_id or tvdb_id", http.StatusBadRequest)
		return
	}
	if mediaID == "" {
		mediaID, kind = strings.TrimSpace(payload.TmdbID), manager.MediaIDTmdb
	}
	if mediaID == "" {
		mediaID, kind = strings.TrimSpace(payload.TvdbID), manager.MediaIDTvdb
	}
	if mediaID == "" {
		// No targeting → fall back to a full sweep.
		if _, err := svc.RunNow(manager.RepairRunOptions{}); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}

	// A webhook is an automatic trigger, so check-only mode (Auto-repair
	// off) covers it too: fix=true only repairs while the setting is on.
	// The UI's Recheck goes through its own handler and keeps its flag.
	fix := payload.Fix
	if fix && !config.Get().Repair.AutoRepair {
		fix = false
		if tautulliWarnedCheckOnly.CompareAndSwap(false, true) {
			s.logger.Warn().Msg("Tautulli webhook asks for fix=true but Auto-repair is off: rechecking only, nothing is deleted or re-searched")
		}
	}

	run, err := svc.RecheckMedia(s.manager.Context(), arrName, mediaID, kind, fix, payload.ForceDecode)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already running") {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}

	if run != nil {
		s.logger.Info().
			Str("run_id", run.ID).
			Str("arr", payload.Arr).
			Str("media_id", mediaID).
			Bool("fix", fix).
			Msg("Tautulli webhook: media recheck triggered")
	}
	w.WriteHeader(http.StatusOK)
}

// arrWebhookFile is the shape of Sonarr's episodeFile / Radarr's movieFile
// block. Only the fields the cleanup path needs are decoded; everything
// else in the real payload (quality, media info, ids, ...) is ignored.
type arrWebhookFile struct {
	RelativePath string `json:"relativePath,omitempty"`
	Path         string `json:"path,omitempty"`
	// SceneName is the original release name, preserved by Sonarr/Radarr
	// even after the file is renamed into the library on import - unlike
	// Path/RelativePath, it still matches the name decypharr stored the
	// download under.
	SceneName string `json:"sceneName,omitempty"`
	// PreviousPath is set on a Rename event's renamed files.
	PreviousPath string `json:"previousPath,omitempty"`
}

// arrWebhookPayload covers both Sonarr's and Radarr's webhook notification
// shape with one struct: the two Arrs use different field names
// (episodeFile/series vs movieFile/movie) for the same concepts, so both are
// declared as optional and file()/rootPath() pick whichever is present.
// Field names follow Radarr/Sonarr's Webhook*Payload classes (camelCase):
// Download carries isUpgrade + deletedFiles, Rename carries
// renamedMovieFiles/renamedEpisodeFiles with previousPath.
type arrWebhookPayload struct {
	EventType    string `json:"eventType"`
	InstanceName string `json:"instanceName,omitempty"`
	DownloadID   string `json:"downloadId,omitempty"`
	DeleteReason string `json:"deleteReason,omitempty"`
	IsUpgrade    bool   `json:"isUpgrade,omitempty"`

	Series *struct {
		ID    int    `json:"id,omitempty"`
		Title string `json:"title,omitempty"`
		Path  string `json:"path,omitempty"`
	} `json:"series,omitempty"`
	Movie *struct {
		ID         int    `json:"id,omitempty"`
		Title      string `json:"title,omitempty"`
		FolderPath string `json:"folderPath,omitempty"`
	} `json:"movie,omitempty"`

	EpisodeFile *arrWebhookFile `json:"episodeFile,omitempty"`
	MovieFile   *arrWebhookFile `json:"movieFile,omitempty"`

	// DeletedFiles is the replaced files in a Download, but a bool in
	// MovieDelete and SeriesDelete: read it through replacedFiles.
	DeletedFiles        stdjson.RawMessage `json:"deletedFiles,omitempty"`
	RenamedMovieFiles   []arrWebhookFile   `json:"renamedMovieFiles,omitempty"`
	RenamedEpisodeFiles []arrWebhookFile   `json:"renamedEpisodeFiles,omitempty"`
}

// title returns the movie or series title.
func (p *arrWebhookPayload) title() string {
	if p.Series != nil {
		return p.Series.Title
	}
	if p.Movie != nil {
		return p.Movie.Title
	}
	return ""
}

// mediaID returns the Radarr movie id or Sonarr series id.
func (p *arrWebhookPayload) mediaID() int {
	if p.Series != nil {
		return p.Series.ID
	}
	if p.Movie != nil {
		return p.Movie.ID
	}
	return 0
}

// rootPath returns the series or movie folder.
func (p *arrWebhookPayload) rootPath() string {
	if p.Series != nil {
		return p.Series.Path
	}
	if p.Movie != nil {
		return p.Movie.FolderPath
	}
	return ""
}

// file returns whichever of episodeFile/movieFile the payload carries.
func (p *arrWebhookPayload) file() *arrWebhookFile {
	if p.EpisodeFile != nil {
		return p.EpisodeFile
	}
	return p.MovieFile
}

// replacedFiles returns the files a Download event replaced. It is empty for
// every other event.
func (p *arrWebhookPayload) replacedFiles() ([]arrWebhookFile, error) {
	if p.EventType != "Download" || len(p.DeletedFiles) == 0 {
		return nil, nil
	}
	var files []arrWebhookFile
	if err := json.ConfigDefault.Unmarshal(p.DeletedFiles, &files); err != nil {
		return nil, err
	}
	return files, nil
}

// webhookTokenMatches reports whether the request's ?token= query parameter
// equals the configured webhook_token, compared in constant time. It is false
// when no webhook_token is configured.
func webhookTokenMatches(r *http.Request) bool {
	token := config.Get().WebhookToken
	if token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(r.URL.Query().Get("token")), []byte(token)) == 1
}

// tautulliAuth guards /webhooks/tautulli, which can start a repair sweep. It
// accepts the webhook_token as ?token= (the same credential /webhooks/arr
// takes, for callers that cannot set headers); anything else goes through the
// normal authMiddleware (API token as "Authorization: Bearer <token>", or a
// web session).
func (s *Server) tautulliAuth(next http.Handler) http.Handler {
	protected := s.authMiddleware(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if webhookTokenMatches(r) {
			next.ServeHTTP(w, r)
			return
		}
		protected.ServeHTTP(w, r)
	})
}

// These keep each no-token warning to once per process. It is logged the first
// time the endpoint is actually hit with no token configured - not at startup,
// since config can change without a restart via /api/config, and re-checking
// per request always reflects the current value. Atomic because requests run
// concurrently.
var arrWebhookWarnedUnauthenticated atomic.Bool
var arrWebhookWarnedDeleteNoToken atomic.Bool

// tautulliWarnedCheckOnly keeps the "fix=true downgraded to check-only"
// warning to once per process.
var tautulliWarnedCheckOnly atomic.Bool

// handleRefreshWebhookToken generates a new Arr webhook token and saves it,
// for the settings page's Generate/Refresh Token action.
func (s *Server) handleRefreshWebhookToken(w http.ResponseWriter, _ *http.Request) {
	token, err := s.refreshWebhookToken()
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to refresh Arr webhook token")
		http.Error(w, "Failed to refresh token: "+err.Error(), http.StatusInternalServerError)
		return
	}

	utils.JSONResponse(w, map[string]any{
		"token":   token,
		"message": "Webhook token refreshed successfully",
	}, http.StatusOK)
}

// refreshWebhookToken generates a new Arr webhook token and saves it.
// Unlike the API token (stored in a separate auth file), WebhookToken lives
// directly on the main Config struct, so this loads the live config, sets
// only the token field, and saves immediately - deliberately not routing
// through handleUpdateConfig's whole-config decode/save path, which would
// reintroduce the same round-trip risk this field was already preserved
// against.
func (s *Server) refreshWebhookToken() (string, error) {
	token, err := s.generateAPIToken()
	if err != nil {
		return "", err
	}

	if _, err := config.Update(func(next *config.Config) error {
		next.WebhookToken = token
		return nil
	}); err != nil {
		return "", err
	}

	return token, nil
}

// handleArrWebhook handles Sonarr/Radarr's built-in Webhook notification.
// When a file is deleted or replaced by an upgrade, the matching usenet
// download is torn down immediately instead of waiting for the next
// scheduled sweep to infer it - see Manager.HandleArrWebhookCleanup for the
// actual cleanup and its idempotency/usenet-only guarantees.
//
// This endpoint is entirely optional: Sonarr/Radarr have no obligation to
// call it, and decypharr's existing scheduled cleanup is completely
// unaffected by whether it's configured. It is
// registered outside the auth-required route group (see server.go) since
// Sonarr/Radarr's Webhook connection type can't supply decypharr's normal
// session/API-token auth - only an optional ?token= query parameter, checked
// here rather than by the shared authMiddleware.
func (s *Server) handleArrWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if token := config.Get().WebhookToken; token != "" {
		if !webhookTokenMatches(r) {
			http.Error(w, "Invalid or missing token", http.StatusUnauthorized)
			return
		}
	} else if arrWebhookWarnedUnauthenticated.CompareAndSwap(false, true) {
		s.logger.Warn().Msg("Arr webhook: no webhook_token configured - /webhooks/arr accepts any request")
	}

	var payload arrWebhookPayload
	if err := json.ConfigDefault.NewDecoder(r.Body).Decode(&payload); err != nil {
		s.logger.Error().Err(err).Msg("Arr webhook: failed to parse payload")
		http.Error(w, "Failed to parse webhook body: "+err.Error(), http.StatusBadRequest)
		return
	}

	switch payload.EventType {
	case "Test":
		// Sonarr/Radarr send this from the "Test" button in the UI and
		// refuse to save the notification unless it gets a 200 back.
		w.WriteHeader(http.StatusOK)
		return
	case "Download", "Rename":
		s.handleArrReapWebhook(&payload)
		w.WriteHeader(http.StatusOK)
		return
	case "MovieFileDelete", "EpisodeFileDelete":
		// Handled below.
	default:
		// MovieDelete/SeriesDelete carry no single file to act on; the
		// scheduled sweep covers these regardless.
		s.logger.Debug().Str("event_type", payload.EventType).Msg("Arr webhook: event type not handled, ignoring")
		w.WriteHeader(http.StatusOK)
		return
	}

	if config.Get().WebhookToken == "" {
		// Any caller can reach this route without a token, so a delete
		// notice is not trusted to remove a download.
		if arrWebhookWarnedDeleteNoToken.CompareAndSwap(false, true) {
			s.logger.Warn().Msg("Arr webhook: file delete ignored, no webhook_token configured")
		}
		w.WriteHeader(http.StatusOK)
		return
	}

	if !config.Get().ArrWebhookTeardown {
		s.logger.Debug().Str("event_type", payload.EventType).Str("delete_reason", payload.DeleteReason).
			Msg("Arr webhook: file delete ignored (arr_webhook_teardown off)")
		w.WriteHeader(http.StatusOK)
		return
	}

	var fileName, libraryPath, sceneName string
	if f := payload.file(); f != nil {
		fileName = filepath.Base(cmp.Or(f.RelativePath, f.Path))
		libraryPath = cmp.Or(f.Path, f.RelativePath)
		sceneName = f.SceneName
	}

	action, entryName, matchedBy := s.manager.HandleArrWebhookCleanup(manager.ArrWebhookEvent{
		DownloadID:   payload.DownloadID,
		DeleteReason: payload.DeleteReason,
		FileName:     fileName,
		LibraryPath:  libraryPath,
		SceneName:    sceneName,
	})

	// The delete/upgrade cleanup can resolve an entry via several tiers, from
	// most to least certain; the log only needs to say which tier hit.
	matchedByLog := matchedBy
	if matchedBy == "downloadId" || matchedBy == "filename" {
		matchedByLog = "existing"
	}

	s.logger.Info().
		Str("arr_event_type", payload.EventType).
		Str("arr_delete_reason", payload.DeleteReason).
		Str("arr_matched_by", matchedByLog).
		Str("arr_entry_name", entryName).
		Str("arr_file_name", fileName).
		Str("arr_action", action).
		Msg("Arr webhook: processed")

	w.WriteHeader(http.StatusOK)
}

// reapNotices turns a Download or Rename event into Plex reaper notices, and
// the folder whose pending re-grab jobs an import should bring forward.
//   - Download with isUpgrade: deletedFiles are the replaced files.
//   - Rename: each renamed file's previousPath is the replaced name.
//   - Any Download: a decypharr re-grab's replacement has landed in the
//     series/movie folder, so its pending job is nudged.
func (p *arrWebhookPayload) reapNotices() (notices []manager.PlexReapNotice, nudgeDir string) {
	switch p.EventType {
	case "Download":
		var current string
		if f := p.file(); f != nil {
			current = f.Path
		}
		// handleArrReapWebhook logs a list that does not decode.
		if deleted, _ := p.replacedFiles(); p.IsUpgrade && len(deleted) > 0 {
			stale := make([]string, 0, len(deleted))
			for _, f := range deleted {
				if f.Path != "" {
					stale = append(stale, f.Path)
				}
			}
			if len(stale) > 0 {
				notices = append(notices, manager.PlexReapNotice{
					Source: manager.ReapSourceUpgrade, StalePaths: stale, CurrentPath: current,
					TitleHint: p.title(), MediaID: p.mediaID(),
				})
			}
		}
		nudgeDir = p.rootPath()
		if nudgeDir == "" && current != "" {
			nudgeDir = filepath.Dir(current)
		}
	case "Rename":
		for _, f := range append(slices.Clone(p.RenamedMovieFiles), p.RenamedEpisodeFiles...) {
			if f.PreviousPath == "" || f.PreviousPath == f.Path {
				continue
			}
			notices = append(notices, manager.PlexReapNotice{
				Source: manager.ReapSourceRename, StalePaths: []string{f.PreviousPath}, CurrentPath: f.Path,
				TitleHint: p.title(), MediaID: p.mediaID(),
			})
		}
	}
	return notices, nudgeDir
}

// handleArrReapWebhook feeds a Download or Rename event to the Plex reaper.
func (s *Server) handleArrReapWebhook(p *arrWebhookPayload) {
	deleted, err := p.replacedFiles()
	if err != nil {
		s.logger.Warn().Err(err).Msg("Arr webhook: deletedFiles not understood, replaced files not queued")
	}
	notices, nudgeDir := p.reapNotices()
	reaper := s.manager.PlexReaper()
	for _, n := range notices {
		reaper.Enqueue(n)
	}
	if nudgeDir != "" {
		reaper.NudgeFolder(nudgeDir)
	}
	s.logger.Info().Str("arr_event_type", p.EventType).Bool("is_upgrade", p.IsUpgrade).
		Int("deleted_files", len(deleted)).
		Int("renamed_files", len(p.RenamedMovieFiles)+len(p.RenamedEpisodeFiles)).
		Int("reap_notices", len(notices)).Str("title", p.title()).
		Str("download_id", p.DownloadID).Msg("Arr webhook: processed")
}
