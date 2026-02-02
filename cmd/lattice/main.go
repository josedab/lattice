// Lattice is a next-generation service mesh data plane written in Go.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lattice-proxy/lattice/internal/admin"
	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/internal/nextgen"
	"github.com/lattice-proxy/lattice/internal/proxy"
)

var (
	version   = "0.1.0"
	gitCommit = "unknown"
	buildDate = "unknown"
)

func main() {
	// Parse flags
	configPath := flag.String("c", "", "Path to configuration file")
	showVersion := flag.Bool("version", false, "Show version information")
	validateOnly := flag.Bool("validate", false, "Validate configuration and exit")
	adminAddr := flag.String("admin", ":15000", "Admin server address")

	flag.Parse()

	// Show version
	if *showVersion {
		fmt.Printf("Lattice %s (commit: %s, built: %s)\n", version, gitCommit, buildDate)
		os.Exit(0)
	}

	// Load configuration
	var cfg *config.Config
	var err error

	if *configPath != "" {
		cfg, err = config.Load(*configPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
			os.Exit(1)
		}
	} else {
		cfg = config.DefaultConfig()
	}

	// Validate-only mode: check config and exit
	if *validateOnly {
		if *configPath == "" {
			fmt.Fprintln(os.Stderr, "Error: --validate requires a configuration file (-c)")
			os.Exit(1)
		}
		fmt.Println("Configuration is valid.")
		os.Exit(0)
	}

	// Override admin address from flag
	if *adminAddr != "" {
		cfg.Admin.Address = *adminAddr
	}

	// Create context
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Create proxy server
	server, err := proxy.NewServer(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error creating server: %v\n", err)
		os.Exit(1)
	}

	// Initialize next-gen components based on configuration
	nextGenComponents := nextgen.InitComponents(ctx, cfg, server.GetLogger())

	// Create admin server
	adminServer := admin.NewServer(
		&admin.Config{
			Address:     cfg.Admin.Address,
			EnablePprof: cfg.Admin.EnablePprof,
		},
		server.GetClusterManager(),
		server.GetMetrics(),
		server.GetLogger(),
	)

	// Register next-gen admin endpoints
	nextgen.RegisterAdminEndpoints(adminServer, nextGenComponents)

	// Start admin server in background
	go func() {
		if err := adminServer.Start(); err != nil {
			server.GetLogger().Error("admin server error", map[string]any{"error": err.Error()})
		}
	}()

	// Start proxy server
	if err := server.Start(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "Error starting server: %v\n", err)
		os.Exit(1)
	}

	// Wait for signal
	sig := <-sigChan
	server.GetLogger().Info("received signal, shutting down", map[string]any{"signal": sig.String()})

	// Graceful shutdown
	cancel()

	// Use configured shutdown timeout or default to 30 seconds
	shutdownTimeout := cfg.Server.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = 30 * time.Second
	}

	// Shutdown admin server with timeout context
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()

	if err := adminServer.Shutdown(shutdownCtx); err != nil {
		server.GetLogger().Error("admin shutdown error", map[string]any{"error": err.Error()})
	}

	if err := server.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "Error stopping server: %v\n", err)
		os.Exit(1)
	}
}
