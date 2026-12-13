package server

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/gorilla/sessions"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/server/qbit"
	"github.com/sirrobot01/decypharr/pkg/server/sabnzbd"
	"github.com/sirrobot01/decypharr/pkg/server/webdav"
	"github.com/sirrobot01/decypharr/pkg/stats"
)

//go:embed templates/*
var content embed.FS

//go:embed assets/build/*
var assetsEmbed embed.FS

//go:embed assets/images/*
var imagesEmbed embed.FS

type AddRequest struct {
	Url        string   `json:"url"`
	Arr        string   `json:"arr"`
	File       string   `json:"file"`
	NotSymlink bool     `json:"notSymlink"`
	Content    string   `json:"content"`
	Seasons    []string `json:"seasons"`
	Episodes   []string `json:"episodes"`
}

type ArrResponse struct {
	Name string `json:"name"`
	Url  string `json:"url"`
}

type ContentResponse struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Type  string `json:"type"`
	ArrID string `json:"arr"`
}

type Server struct {
	router      *chi.Mux
	logger      zerolog.Logger
	manager     *manager.Manager
	webdav      *webdav.Handler
	stats       *stats.Collector
	cookie      *sessions.CookieStore
	templates   *template.Template
	urlBase     string
	restartFunc func()

	// removeEntry removes a stored entry and its debrid placements; nil is
	// the manager's DeleteEntry. Tests replace it to fail one removal.
	removeEntry func(infoHash string) error

	// signedOut is loaded on first use; see signedOutSet.
	signedOutOnce sync.Once
	signedOut     *signedOutSessions

	// shownArrs is the Arr list the last settings read returned and no save
	// has used yet. See takeShownArrs.
	shownArrsMu sync.Mutex
	shownArrs   []config.Arr
}

func New(mgr *manager.Manager) *Server {
	l := logger.New("http")
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)
	r.Use(middleware.StripSlashes)
	r.Use(middleware.RedirectSlashes)

	cfg := config.Get()

	templates := template.Must(template.ParseFS(
		content,
		"templates/layout.html",
		"templates/setup_layout.html",
		"templates/index.html",
		"templates/download.html",
		"templates/repair.html",
		"templates/backups.html",
		"templates/links.html",
		"templates/stats.html",
		"templates/config.html",
		"templates/browse.html",
		"templates/login.html",
		"templates/register.html",
		"templates/setup.html",
	))
	cookieStore := sessions.NewCookieStore([]byte(cfg.SecretKey()))
	cookieStore.Options = &sessions.Options{
		Path:     utils.CookiePath(cfg.URLBase),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	}
	// Sets the codecs' limit too (30 days by default): a cookie value older
	// than this is refused even if a copy of it is sent again.
	cookieStore.MaxAge(int(sessionMaxAge / time.Second))

	statsCollector := stats.New(mgr)

	s := &Server{
		logger:    l,
		manager:   mgr,
		stats:     statsCollector,
		cookie:    cookieStore,
		templates: templates,
		urlBase:   cfg.URLBase,
	}
	s.signedOutSet() // load it now, so a bad file is logged at start
	// Before any route: refuses state-changing requests from other sites'
	// pages on every mount, whatever use_auth is.
	r.Use(s.sameOriginOnly)

	qb := qbit.New(mgr)
	sb := sabnzbd.New(mgr)
	wd := webdav.NewHandler(mgr)
	s.webdav = wd

	routes := make(map[string]http.Handler)
	routes["/api/v2"] = qb.Routes()

	if !wd.IsDisabled() {
		routes["/webdav"] = wd.Routes()
	}
	// Serves the URLs written into .strm files; independent of DisableWebDav.
	routes["/stream"] = wd.StreamRoutes()
	routes["/sabnzbd"] = sb.Routes()

	// Trim trailing slash so chi registers the URLBase root path itself
	routePath := cfg.URLBase
	if routePath != "/" {
		routePath = strings.TrimSuffix(routePath, "/")
	}
	r.Route(routePath, func(r chi.Router) {
		// Mount web routes
		r.Mount("/", s.WebRoutes())

		for path, handler := range routes {
			r.Mount(path, handler)
		}

		r.Group(func(r chi.Router) {
			r.Use(s.authMiddleware)

			r.Route("/debug", func(r chi.Router) {
				r.Get("/stats", s.stats.Handler())
				r.Post("/speedtest", s.handleSpeedTest)
				r.Get("/logs", s.getLogs)
				r.Get("/logs/rclone", s.getRcloneLogs)
				r.Get("/ingests", s.handleIngests)
				r.Get("/ingests/{debrid}", s.handleIngestsByDebrid)
			})
		})

		// Webhooks. Tautulli goes through the normal auth or the webhook token;
		// the Arr webhook checks its optional ?token= itself.
		r.With(s.tautulliAuth).Post("/webhooks/tautulli", s.handleTautulli)
		r.Post("/webhooks/arr", s.handleArrWebhook)
	})
	s.router = r
	return s
}

func (s *Server) SetRestartFunc(restartFunc func()) {
	s.restartFunc = restartFunc
}

func (s *Server) Restart() {
	if s.restartFunc != nil {
		time.Sleep(200 * time.Millisecond)
		s.restartFunc()
	} else {
		s.logger.Warn().Msg("Restart function not set")
	}
}

// shutdownGrace is how long Start waits for open responses before closing them.
var shutdownGrace = 10 * time.Second

// listenAddr joins a bind address and port; an IPv6 address may be given
// with or without brackets.
func listenAddr(bind, port string) string {
	return net.JoinHostPort(strings.TrimSuffix(strings.TrimPrefix(bind, "["), "]"), port)
}

func (s *Server) Start(ctx context.Context) error {
	cfg := config.Get()

	addr := listenAddr(cfg.BindAddress, cfg.Port)
	// Bind before anything else: with no listener there is no UI, API or
	// download-client endpoint, so the error goes back to the caller and
	// the process stops instead of running on unreachable.
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("cannot listen on %s: %w", addr, err)
	}

	// Start background stats collector
	s.stats.Start(ctx)

	s.logger.Info().Msgf("Starting server on %s%s", addr, cfg.URLBase)
	srv := &http.Server{
		Addr:    addr,
		Handler: s.router,
	}

	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error().Err(err).Msgf("Error starting server")
		}
	}()

	<-ctx.Done()
	s.logger.Info().Msg("Shutting down gracefully...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	began := time.Now()
	err = srv.Shutdown(shutdownCtx)
	if errors.Is(err, context.DeadlineExceeded) {
		// A long playback response never ends by itself: cut it so the
		// stop (or settings restart) can go on.
		s.logger.Warn().Msgf("Open HTTP responses still running after %.0f s; closing them", time.Since(began).Seconds())
		return srv.Close()
	}
	return err
}

// writeLogOpenError answers a log file that could not be opened: one that has
// not been written yet is not found.
func writeLogOpenError(w http.ResponseWriter, err error) {
	if errors.Is(err, fs.ErrNotExist) {
		http.Error(w, "No log file yet", http.StatusNotFound)
		return
	}
	http.Error(w, "Error reading log file", http.StatusInternalServerError)
}

func (s *Server) getLogs(w http.ResponseWriter, r *http.Request) {
	logFile := filepath.Join(logger.GetLogPath(), "decypharr.log")

	// Open and read the file
	file, err := os.Open(logFile)
	if err != nil {
		writeLogOpenError(w, err)
		return
	}
	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			s.logger.Error().Err(err).Msg("Error closing log file")
		}
	}(file)

	// Set headers
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", "inline; filename=application.log")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Expires", "0")

	// Stream the file
	if _, err := io.Copy(w, file); err != nil {
		http.Error(w, "Error streaming log file", http.StatusInternalServerError)
		return
	}
}

func (s *Server) getRcloneLogs(w http.ResponseWriter, r *http.Request) {
	// Rclone logs resides in the same directory as the application logs
	logFile := filepath.Join(logger.GetLogPath(), "rclone.log")
	// Open and read the file
	file, err := os.Open(logFile)
	if err != nil {
		writeLogOpenError(w, err)
		return
	}
	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			return
		}
	}(file)

	// Set headers
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", "inline; filename=application.log")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Expires", "0")

	// Stream the file
	if _, err := io.Copy(w, file); err != nil {
		http.Error(w, fmt.Sprintf("error stremaing file %s", err), http.StatusInternalServerError)
		return
	}
}
