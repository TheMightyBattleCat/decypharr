package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/backup"
	"github.com/sirrobot01/decypharr/pkg/manager"

	"github.com/sirrobot01/decypharr/cmd/decypharr"
)

// defaultPprofAddr keeps pprof on this machine: it has no authentication.
const defaultPprofAddr = "127.0.0.1:6060"

// pprofLoopbackOnly reports whether only this machine can reach addr. An empty
// host listens on every interface.
func pprofLoopbackOnly(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func main() {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("FATAL: Recovered from panic in main: %v\n", r)
			debug.PrintStack()
			// Returning from main would exit 0: a service manager would take
			// a failed start for a clean stop and not restart it.
			os.Exit(1)
		}
	}()

	// "decypharr backup ..." restores without starting the server.
	if backup.IsCLICommand(os.Args[1:]) {
		os.Exit(backup.RunCLI(context.Background(), os.Args[2:], backup.CLIEnv{
			Out: os.Stdout, Err: os.Stderr, NewService: manager.NewOfflineBackupService,
		}))
	}

	var configPath string
	var pprofAddr string

	// Create a default config directory if it doesn't exist
	flag.StringVar(&configPath, "config", "", "path to the data folder")
	flag.StringVar(&pprofAddr, "pprof", defaultPprofAddr, "pprof server address (set to empty to disable)")
	flag.Parse()

	// get enable pprof flag from environment variable if not set via flag
	enablePprof := os.Getenv("ENABLE_PPROF") != ""

	if configPath == "" {
		defaultDir, err := os.UserHomeDir()
		if err != nil {
			// If we can't get the user home directory, fallback to current directory
			defaultDir = "."
		}
		defaultConfigDir := filepath.Join(defaultDir, ".decypharr")
		configPath = defaultConfigDir
	}

	config.SetConfigPath(configPath)
	cfg := config.Get()
	if limit, ok := cfg.GoMemoryLimit(); ok {
		debug.SetMemoryLimit(limit)
		l := logger.Default()
		l.Info().Msgf("Go heap soft limit set to %d MiB", limit>>20)
	}

	// Buffer pools are owned by their subsystems: the DFS cache (vfs.NewCache)
	// and the usenet reader each create a buffer.Pool with their own configured
	// RAM budget and disk limit.

	// Start pprof server if enabled
	if pprofAddr != "" && enablePprof {
		if !pprofLoopbackOnly(pprofAddr) {
			l := logger.Default()
			l.Warn().Msgf("pprof listens on %s with no authentication", pprofAddr)
		}
		go func() {
			log.Printf("Starting pprof server on %s", pprofAddr)
			if err := http.ListenAndServe(pprofAddr, nil); err != nil {
				log.Printf("pprof server error: %v", err)
			}
		}()
	}

	// Create a context canceled on SIGINT/SIGTERM
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := decypharr.Start(ctx); err != nil {
		if errors.Is(err, decypharr.ErrNotStarted) {
			// The whole report: one line, with nothing added to it.
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		log.Fatal(err)
	}
}
