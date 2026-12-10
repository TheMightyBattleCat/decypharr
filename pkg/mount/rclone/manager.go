package rclone

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/rclone"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"gopkg.in/natefinch/lumberjack.v2"
)

const (
	FSName     = "decypharr:"
	ConfigName = "decypharr"
)

// Manager handles the rclone RC server and provides mount operations
type Manager struct {
	cmd           *exec.Cmd
	configDir     string
	logger        zerolog.Logger
	ctx           context.Context
	cancel        context.CancelFunc
	serverReady   chan struct{}
	readyOnce     sync.Once
	serverStarted atomic.Bool
	stopping      atomic.Bool
	info          atomic.Pointer[MountInfo]
	manager       *manager.Manager
	webdavURL     string

	client *rclone.Client

	// Credentials rcd is launched with and the client sends.
	rcUser string
	rcPass string

	// lifeMu guards cmd and exited. exited is closed when the current rcd
	// process has exited; the monitor goroutine and Stop both wait on it.
	lifeMu sync.Mutex
	exited chan struct{}

	// recoverMu serialises health checks and recovery. healthFails and
	// relaunches are only touched under it.
	recoverMu   sync.Mutex
	healthFails int
	relaunches  int

	// mountMu serialises mount attempts (first launch, relaunch, remount).
	mountMu     sync.Mutex
	monitorOnce sync.Once
}

type MountInfo struct {
	LocalPath  string `json:"local_path"`
	WebDAVURL  string `json:"webdav_url"`
	Mounted    bool   `json:"mounted"`
	MountedAt  string `json:"mounted_at,omitempty"`
	ConfigName string `json:"config_name"`
	Error      string `json:"error,omitempty"`
}

type RCRequest struct {
	Command string         `json:"command"`
	Args    map[string]any `json:"args,omitempty"`
}

type RCResponse struct {
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// NewManager creates a new rclone RC manager
func NewManager(manager *manager.Manager) *Manager {

	mainCfg := config.Get()
	cfg := mainCfg.Mount
	configDir := filepath.Join(config.GetMainPath(), "rclone")
	_logger := logger.New("rclone")

	if mainCfg.DisableWebDav {
		_logger.Info().Msg("WebDAV support is disabled by configuration, can't use rclone with WebDAV features")
		return nil
	}

	// Ensure config directory exists
	if err := os.MkdirAll(configDir, 0755); err != nil {
		_logger.Error().Err(err).Msg("Failed to create rclone config directory")
	}

	bindAddress := mainCfg.BindAddress
	if bindAddress == "" {
		bindAddress = "localhost"
	}

	baseUrl := fmt.Sprintf("http://%s:%s", bindAddress, mainCfg.Port)
	webdavUrl, err := url.JoinPath(baseUrl, mainCfg.URLBase, "webdav")
	if err != nil {
		return nil
	}

	if !strings.HasSuffix(webdavUrl, "/") {
		webdavUrl += "/"
	}

	ctx, cancel := context.WithCancel(context.Background())
	// rcd can read, write and delete files, so it listens on loopback only
	// and requires credentials.
	rcUser, rcPass := randomSecret(), randomSecret()
	rcServer := fmt.Sprintf("http://127.0.0.1:%s", cfg.Rclone.Port)
	rcloneClient := rclone.NewClient(rcServer, rcUser, rcPass, _logger)

	m := &Manager{
		configDir:   configDir,
		logger:      _logger,
		ctx:         ctx,
		cancel:      cancel,
		client:      rcloneClient,
		rcUser:      rcUser,
		rcPass:      rcPass,
		serverReady: make(chan struct{}),
		webdavURL:   webdavUrl,
		manager:     manager,
	}
	return m
}

// randomSecret returns 32 random bytes, hex-encoded.
func randomSecret() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b) // never returns an error
	return hex.EncodeToString(b)
}

// Start starts the rclone RC server. The process is not tied to ctx: a
// cancelled service context must not kill rcd before Stop unmounts through
// it.
func (m *Manager) Start(_ context.Context) error {
	cfg := config.Get().Mount
	m.lifeMu.Lock()
	defer m.lifeMu.Unlock()
	if m.serverStarted.Load() {
		return nil
	}
	if m.stopping.Load() {
		return fmt.Errorf("rclone manager is stopping")
	}
	// Use lumberjack for log rotation instead of rclone's --log-file
	rotatingLog := &lumberjack.Logger{
		Filename:   filepath.Join(logger.GetLogPath(), "rclone.log"),
		MaxSize:    10, // 10 MB
		MaxAge:     15, // 15 days
		MaxBackups: 5,  // Keep max 5 backup files
		Compress:   true,
	}

	args := []string{
		"rcd",
		"--rc-addr", "127.0.0.1:" + cfg.Rclone.Port,
		"--config", filepath.Join(config.GetMainPath(), "rclone", "rclone.conf"),
		// No --log-file, we capture output directly
	}

	logLevel := cfg.Rclone.LogLevel
	if logLevel != "" {
		if !slices.Contains([]string{"DEBUG", "INFO", "NOTICE", "ERROR"}, logLevel) {
			logLevel = "INFO"
		}
		// At DEBUG rclone prints the options it reads from the
		// environment, the rc password included.
		if logLevel == "DEBUG" {
			m.logger.Warn().Msg("rclone log level DEBUG would log the RC password, using INFO")
			logLevel = "INFO"
		}
		args = append(args, "--log-level", logLevel)
	}

	if cfg.Rclone.CacheDir != "" {
		if err := os.MkdirAll(cfg.Rclone.CacheDir, 0755); err == nil {
			args = append(args, "--cache-dir", cfg.Rclone.CacheDir)
		}
	}
	cmd := exec.Command("rclone", args...)
	cmd.Env = m.rcdEnv()

	// Route rclone output through lumberjack for rotation
	cmd.Stdout = rotatingLog
	cmd.Stderr = rotatingLog

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to start rclone: %w", err)
	}
	exited := make(chan struct{})
	m.cmd = cmd
	m.exited = exited
	m.serverStarted.Store(true)

	go m.watchProcess(cmd, exited)
	go m.mountWhenReady(exited)
	return nil
}

// rcdEnv is rcd's environment. The RC credentials go here, not in the
// arguments, which other local accounts can read. An inherited
// RCLONE_LOG_LEVEL=DEBUG is dropped: it overrides --log-level while rclone
// reads the environment, and would print the password.
func (m *Manager) rcdEnv() []string {
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		return kv == "RCLONE_LOG_LEVEL=DEBUG"
	})
	return append(env, "RCLONE_RC_USER="+m.rcUser, "RCLONE_RC_PASS="+m.rcPass)
}

// watchProcess reaps rcd. It marks the server as gone and closes exited, so
// a health check can relaunch it and Stop knows it has ended.
func (m *Manager) watchProcess(cmd *exec.Cmd, exited chan struct{}) {
	err := cmd.Wait()
	switch {
	case err == nil:
		m.logger.Info().Msg("Client RC server exited normally")
	case WasHardTerminated(err): // SIGKILL on *nix; non-zero exit on Windows
		m.logger.Info().Msg("Client RC server hard-terminated")
	default:
		m.logger.Info().Err(err).Msg("Client RC server exited")
	}
	m.lifeMu.Lock()
	if m.cmd == cmd {
		m.serverStarted.Store(false)
	}
	m.lifeMu.Unlock()
	close(exited)

	if m.stopping.Load() || m.ctx.Err() != nil {
		return
	}
	m.logger.Warn().Msg("Client RC server exited unexpectedly, relaunching")
	m.setMountState(false, "rclone RC server exited")
	go m.recoverAfterExit()
}

// mountWhenReady waits for this launch's rcd to answer, then mounts.
func (m *Manager) mountWhenReady(exited <-chan struct{}) {
	defer func() {
		if r := recover(); r != nil {
			m.logger.Error().Interface("panic", r).Msg("Panic in rclone RC server monitor")
		}
	}()

	m.waitForServer(exited)
	m.readyOnce.Do(func() { close(m.serverReady) })
	select {
	case <-exited:
		return
	default:
	}
	if m.ctx.Err() != nil {
		return
	}

	if err := m.startMount(m.ctx); err != nil {
		m.logger.Error().Err(err).Msgf("Failed to mount rclone filesystem")
	} else {
		m.logger.Info().Msgf("Successfully mounted rclone filesystem")
	}
}

// Stop unmounts through rcd while it is still running, then stops it.
func (m *Manager) Stop() error {
	m.stopping.Store(true)
	defer m.serverStarted.Store(false)
	if !m.serverStarted.Load() {
		m.cancel()
		return nil
	}

	m.logger.Info().Msg("Stopping rclone RC server")

	// Unmount first, under a context of its own: the manager's is cancelled
	// next.
	unmountCtx, cancelUnmount := context.WithTimeout(context.Background(), 10*time.Second)
	m.stopMount(unmountCtx)
	cancelUnmount()

	m.cancel()

	m.lifeMu.Lock()
	cmd, exited := m.cmd, m.exited
	m.lifeMu.Unlock()
	if cmd == nil || cmd.Process == nil || exited == nil {
		return nil
	}

	// Try graceful shutdown first
	if err := cmd.Process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
		if killErr := cmd.Process.Kill(); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
			return killErr
		}
	}
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		m.logger.Warn().Msg("Client RC server did not exit after SIGINT, killing it")
		if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return err
		}
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			m.logger.Error().Msg("Client RC server cleanup timeout")
		}
	}

	m.logger.Info().Msg("Client RC server stopped")
	return nil
}

func (m *Manager) getMountInfo() *MountInfo {
	return m.info.Load()
}

func (m *Manager) IsMounted() bool {
	info := m.getMountInfo()
	return info != nil && info.Mounted
}

// Start creates the mount using rclone RC
func (m *Manager) startMount(ctx context.Context) error {
	// Check if already mounted
	if m.IsMounted() {
		m.logger.Info().Msg("Mount is already mounted")
		return nil
	}

	// Try to ping rcd
	if err := m.client.Ping(ctx); err != nil {
		return fmt.Errorf("rclone RC server is not reachable: %w", err)
	}

	if err := m.mountWithRetry(ctx, 3); err != nil {
		m.logger.Error().Err(err).Msg("Mount operation failed")
		return err
	}
	m.monitorOnce.Do(func() { go m.MonitorMounts(m.ctx) })
	return nil
}

func (m *Manager) stopMount(ctx context.Context) {
	if !m.IsMounted() {
		m.logger.Info().Msgf("Mount is not mounted, skipping unmount")
		return
	}

	m.logger.Info().Msg("Unmounting via RC")

	m.unmount(ctx)
	m.logger.Info().Msgf("Successfully unmounted %s", m.getMountInfo().LocalPath)
}

// setMountState stores a copy of the mount info with Mounted and Error
// changed; readers may hold the old one.
func (m *Manager) setMountState(mounted bool, errMsg string) {
	info := m.getMountInfo()
	if info == nil {
		return
	}
	next := *info
	next.Mounted = mounted
	next.Error = errMsg
	m.info.Store(&next)
}

// IsReady returns true if the RC server is ready
func (m *Manager) IsReady() bool {
	select {
	case <-m.serverReady:
		return true
	default:
		return false
	}
}

// Refresh refreshes directories in the VFS cache
func (m *Manager) Refresh(dirs []string) error {
	mountInfo := m.getMountInfo()
	if mountInfo == nil || !mountInfo.Mounted {
		return fmt.Errorf("mount is not mounted")
	}

	if err := m.client.Refresh(context.Background(), dirs, FSName); err != nil {
		m.logger.Error().Err(err).
			Msg("Failed to refresh directory")
		return fmt.Errorf("failed to refresh directory %s : %w", dirs, err)
	}
	return nil
}

func (m *Manager) GetLogger() zerolog.Logger {
	return m.logger
}

func (m *Manager) Type() string {
	return "rclone"
}

// waitForServer waits for the RC server to become available
func (m *Manager) waitForServer(exited <-chan struct{}) {
	maxAttempts := 30
	for range maxAttempts {
		if m.ctx.Err() != nil {
			return
		}

		if err := m.client.Ping(m.ctx); err == nil {
			return
		}

		select {
		case <-exited:
			return
		case <-m.ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}

	m.logger.Error().Msg("Client RC server not responding - mount operations will be disabled")
}
