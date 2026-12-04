package webdav

import (
	"crypto/subtle"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

func init() {
	chi.RegisterMethod("PROPFIND")
	chi.RegisterMethod("PROPPATCH")
	chi.RegisterMethod("MKCOL")
	chi.RegisterMethod("COPY")
	chi.RegisterMethod("MOVE")
	chi.RegisterMethod("LOCK")
	chi.RegisterMethod("UNLOCK")
}

const (
	PROPFIND = "PROPFIND"
)

type Handler struct {
	logger  *logger.RateLimitedLogger
	manager *manager.Manager
}

func NewHandler(mgr *manager.Manager) *Handler {
	log := logger.NewRateLimitedLogger(logger.WithLogger(logger.New("webdav")))
	h := &Handler{
		logger:  log,
		manager: mgr,
	}
	return h
}

func (h *Handler) readinessMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-h.manager.IsReady():
			// WebDAV is ready, proceed
			next.ServeHTTP(w, r)
		default:
			// WebDAV is still initializing
			w.Header().Set("Retry-After", "5")
			http.Error(w, "WebDAV service is initializing, please try again shortly", http.StatusServiceUnavailable)
		}
	})
}

func (h *Handler) Routes() chi.Router {
	r := chi.NewRouter()
	r.Use(h.readinessMiddleware)
	r.Use(h.commonMiddleware)
	r.Use(middleware.AllowContentEncoding("gzip"))
	h.mountRoutes(r)
	return r
}

// mountRoutes registers every WebDAV path on r, with the auth middleware in
// front of all but the internal path. Split out of Routes so tests can serve
// the real routes without the readiness gate.
func (h *Handler) mountRoutes(r chi.Router) {
	r.Use(EscapedRoutePath)

	// The internal path is a static prefix, so chi matches it ahead of the
	// {group} routes below. Its folder levels answer 404: nothing is ever
	// listed through it. It sits outside the auth middleware: its file
	// handler checks a per-probe token itself, whatever the toggles say.
	internal := "/" + manager.EntryInternalFolder
	r.HandleFunc(internal, http.NotFound)
	r.HandleFunc(internal+"/{infohash}", http.NotFound)
	r.HandleFunc(internal+"/{infohash}/{file}", h.handleInternalFile)

	r.Group(func(r chi.Router) {
		// Always install the auth middleware; whether it actually enforces
		// auth is decided live per-request from config, so toggling
		// UseAuth/EnableWebdavAuth takes effect without rebuilding the router
		// (no restart).
		r.Use(h.authMiddleware)
		r.HandleFunc("/", h.handleRoot)
		r.HandleFunc("/{group}", h.handleGroup)
		r.HandleFunc("/{group}/{torrent}", h.handleTorrentFolder)
		r.HandleFunc("/{group}/{torrent}/{file}", h.handleTorrentFile)
		r.HandleFunc("/stream/{group}/{torrent}/{file}", h.handleTorrentFile)
	})
}

// EscapedRoutePath makes the routes of the router it is used on match the
// request's escaped path, so their path parameters arrive escaped and the
// handler's one utils.PathUnescape decodes them exactly once. Without it chi
// matches on the already decoded r.URL.Path whenever the client escaped the
// way Go does (r.URL.RawPath empty), and a name holding "%41", "%2F" or "%25"
// was decoded a second time into another name. When RawPath is set, chi
// already routes on it and nothing changes. Use it as the router's first
// middleware: it must run before that router matches a route.
func EscapedRoutePath(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rctx := chi.RouteContext(r.Context()); rctx != nil && r.URL.RawPath == "" {
			if rctx.RoutePath == "" {
				rctx.RoutePath = r.URL.EscapedPath()
			} else {
				// A mounted router's RoutePath is the decoded tail of
				// r.URL.Path; escaping is per byte, so escaping the tail
				// gives the tail of the escaped path.
				rctx.RoutePath = (&url.URL{Path: rctx.RoutePath}).EscapedPath()
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) IsDisabled() bool {
	cfg := config.Get()
	return cfg.DisableWebDav
}

func (h *Handler) handler(current *manager.FileInfo, children []manager.FileInfo, w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "HEAD":
		h.handleHead(current, w, r)
	case "GET":
		if current == nil {
			http.Error(w, "Not Found", http.StatusNotFound)
			return
		}
		h.handleGet(current, w, r)
	case "DELETE":
		h.handleDelete(current, w, r)
	case PROPFIND:
		h.handlePropfind(current, children, w, r)
	case "COPY":
		h.handleCopy(current, w, r, false)
	case "OPTIONS":
		h.handleOptions(w, r)
	case "MOVE":
		h.handleCopy(current, w, r, true)
	default:
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
}

func (h *Handler) handleRoot(w http.ResponseWriter, r *http.Request) {
	current := h.manager.RootInfo()
	children := h.manager.GetEntries()
	h.handler(current, children, w, r)
}

func (h *Handler) handleGroup(w http.ResponseWriter, r *http.Request) {
	group := utils.PathUnescape(chi.URLParam(r, "group"))
	currentInfo, rawEntries := h.manager.GetEntryChildren(group)
	if currentInfo == nil {
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}
	h.handler(currentInfo, rawEntries, w, r)

}

func (h *Handler) handleTorrentFolder(w http.ResponseWriter, r *http.Request) {
	torrent := utils.PathUnescape(chi.URLParam(r, "torrent"))

	currentInfo, children := h.manager.GetTorrentChildren(torrent)
	if currentInfo == nil {
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}
	h.handler(currentInfo, children, w, r)
}

func (h *Handler) handleTorrentFile(w http.ResponseWriter, r *http.Request) {
	torrent := utils.PathUnescape(chi.URLParam(r, "torrent"))
	file := utils.PathUnescape(chi.URLParam(r, "file"))
	currentInfo, err := h.manager.GetTorrentFile(torrent, file)
	if err != nil || currentInfo == nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}
	h.handler(currentInfo, nil, w, r)
}

// handleInternalFile serves webdav/__internal__/<infohash>/<file>, the path
// our own ffprobe checks (import gate and repair sweep) read through. It finds
// the file by the stored entry's InfoHash and the file's name, so the caller
// never builds a folder name: a season split out of a multi-season NZB (its
// files carry the parent's NZB ID) and a same-name grab need nothing special.
//
// Only a probe token minted for this very file (Manager.MintProbeToken) opens
// it, and only while that probe runs, whatever the auth toggles say: a WebDAV
// password is refused too. It answers GET and HEAD only, and every GET is a
// verification read (see verificationReadContext).
func (h *Handler) handleInternalFile(w http.ResponseWriter, r *http.Request) {
	infoHash := utils.PathUnescape(chi.URLParam(r, "infohash"))
	name := utils.PathUnescape(chi.URLParam(r, "file"))
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !h.manager.ProbeTokenAllows(tok, infoHash, name) {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	entry, file, err := h.manager.InternalFile(infoHash, name)
	if err != nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	w.Header().Set("ETag", fmt.Sprintf("\"%x-%x\"", file.AddedOn.Unix(), file.Size))
	w.Header().Set("Last-Modified", file.AddedOn.UTC().Format(http.TimeFormat))
	w.Header().Set("Content-Type", utils.GetContentType(file.Name))
	w.Header().Set("Accept-Ranges", "bytes")
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.FormatInt(file.Size, 10))
		w.WriteHeader(http.StatusOK)
		return
	}

	r = r.WithContext(verificationReadContext(r.Context(), infoHash, file.Name))
	// Not a client stream: no stream record (see streamResponse).
	if err := h.streamResponse(entry, file.Name, file.Size, w, r, false); err != nil {
		h.writeStreamError(entry.Name, file.Name, err, w)
	}
}

func (h *Handler) commonMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("DAV", "1, 2")
		w.Header().Set("Allow", "OPTIONS, PROPFIND GET, HEAD, POST, PUT, DELETE, MKCOL, PROPPATCH, COPY, MOVE, LOCK, UNLOCK")
		// No Access-Control-* headers: no WebDAV client here (rclone, Plex,
		// ffprobe, the Arrs) is a browser page, and allowing every origin let
		// any web site list the library and send deletes.

		next.ServeHTTP(w, r)
	})
}

func (h *Handler) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read the auth toggles live so changes apply without a restart.
		cfg := config.Get()
		if !cfg.UseAuth {
			next.ServeHTTP(w, r)
			return
		}
		// Reads need credentials only when WebDAV auth is on as well. A
		// request that can change something (DELETE, MOVE, COPY, anything
		// else) needs the UI credentials whenever the login is on.
		if isReadMethod(r.Method) {
			if !cfg.EnableWebdavAuth {
				next.ServeHTTP(w, r)
				return
			}
		}

		username, password, ok := r.BasicAuth()
		if !ok || !config.VerifyAuth(username, password) {
			w.Header().Set("WWW-Authenticate", `Basic realm="Restricted"`)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// isReadMethod reports whether a WebDAV method only reads.
func isReadMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, PROPFIND:
		return true
	}
	return false
}

// isInternalBearer reports whether the request carries the manager's
// process-wide internal token. No caller sends it any more: our own ffprobe
// checks use per-probe tokens on the internal path (handleInternalFile), and
// the auth middleware no longer accepts this token. Only handleDownload still
// looks at it, to serve such a read as a verification read.
func (h *Handler) isInternalBearer(r *http.Request) bool {
	token := h.manager.InternalToken()
	if token == "" {
		return false
	}
	after, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(after), []byte(token)) == 1
}
