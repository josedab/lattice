// Lattice is a next-generation service mesh data plane written in Go.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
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
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes the main logic and returns an exit code.
// It is separated from main() to enable testing.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lattice", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("c", "", "Path to configuration file")
	showVersion := fs.Bool("version", false, "Show version information")
	validateOnly := fs.Bool("validate", false, "Validate configuration and exit")
	adminAddr := fs.String("admin", ":15000", "Admin server address")

	if err := fs.Parse(args); err != nil {
		return 1
	}

	// Show version
	if *showVersion {
		fmt.Fprintf(stdout, "Lattice %s (commit: %s, built: %s)\n", version, gitCommit, buildDate)
		return 0
	}

	// Load configuration
	var cfg *config.Config
	var err error

	if *configPath != "" {
		cfg, err = config.Load(*configPath)
		if err != nil {
			fmt.Fprintf(stderr, "Error loading config: %v\n", err)
			return 1
		}
	} else {
		cfg = config.DefaultConfig()
	}

	// Validate-only mode: check config and exit
	if *validateOnly {
		if *configPath == "" {
			fmt.Fprintln(stderr, "Error: --validate requires a configuration file (-c)")
			return 1
		}
		result := config.Validate(cfg)
		if !result.IsValid() {
			fmt.Fprintf(stderr, "Configuration validation failed:\n%s", result.String())
			return 1
		}
		fmt.Fprintln(stdout, "Configuration is valid.")
		return 0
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
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)

	// Create proxy server
	server, err := proxy.NewServer(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "Error creating server: %v\n", err)
		return 1
	}

	// Initialize next-gen components based on configuration
	nextGenComponents := nextgen.InitComponents(ctx, cfg, server.GetLogger())

	// Wire next-gen components into proxy request flow
	nextgen.WireProxyComponents(server, nextGenComponents, cfg)

	// Create admin server
	admin.SetBuildInfo(version, gitCommit, buildDate)
	adminServer := admin.NewServer(
		&admin.Config{
			Address:      cfg.Admin.Address,
			EnablePprof:  cfg.Admin.EnablePprof,
			ReadTimeout:  cfg.Admin.ReadTimeout,
			WriteTimeout: cfg.Admin.WriteTimeout,
			CORS: admin.CORSConfig{
				Enabled:        cfg.Admin.CORS.Enabled,
				AllowedOrigins: cfg.Admin.CORS.AllowedOrigins,
				AllowedMethods: cfg.Admin.CORS.AllowedMethods,
				AllowedHeaders: cfg.Admin.CORS.AllowedHeaders,
				MaxAge:         cfg.Admin.CORS.MaxAge,
			},
			Auth: admin.AuthConfig{
				Enabled:         cfg.Admin.Auth.Enabled,
				APIKey:          cfg.Admin.Auth.APIKey,
				AllowedIPs:      cfg.Admin.Auth.AllowedIPs,
				RateLimitPerIP:  cfg.Admin.Auth.RateLimitPerIP,
				RateLimitWindow: cfg.Admin.Auth.RateLimitWindow,
			},
		},
		server.GetClusterManager(),
		server.GetMetrics(),
		server.GetLogger(),
	)

	// Register next-gen admin endpoints
	nextgen.RegisterAdminEndpoints(adminServer, nextGenComponents)

	// Wire config provider for safe config dump (secrets masked)
	adminServer.SetConfigProvider(func() any {
		return cfg.ToSafeDump()
	})

	// Wire filter provider for filter chain introspection
	adminServer.SetFilterProvider(func() []admin.FilterChainInfo {
		fm := server.GetFilterManager()
		chainNames := fm.ListChains()
		chains := make([]admin.FilterChainInfo, 0, len(chainNames))
		for _, name := range chainNames {
			chain := fm.GetChain(name)
			if chain == nil {
				continue
			}
			filterNames := chain.Filters()
			filters := make([]admin.FilterInfo, len(filterNames))
			for i, fn := range filterNames {
				filters[i] = admin.FilterInfo{Name: fn}
			}
			chains = append(chains, admin.FilterChainInfo{
				Name:    name,
				Filters: filters,
			})
		}
		return chains
	})

	// Start admin server in background
	go func() {
		if err := adminServer.Start(); err != nil {
			server.GetLogger().Error("admin server error", map[string]any{"error": err.Error()})
		}
	}()

	// Start proxy server
	if err := server.Start(ctx); err != nil {
		fmt.Fprintf(stderr, "Error starting server: %v\n", err)
		return 1
	}

	// Start config file watcher for continuous hot-reload
	if *configPath != "" {
		watcher, watchErr := config.NewWatcher(&config.WatcherConfig{
			Path:         *configPath,
			PollInterval: 5 * time.Second,
		})
		if watchErr != nil {
			server.GetLogger().Warn("failed to start config watcher, falling back to SIGHUP-only reload", map[string]any{
				"error": watchErr.Error(),
			})
		} else {
			watcher.OnChange(func(newCfg, _ *config.Config) {
				reloadStart := time.Now()
				if reloadErr := server.ReloadConfig(newCfg); reloadErr != nil {
					server.GetLogger().Error("config hot-reload failed", map[string]any{
						"error": reloadErr.Error(),
					})
					server.GetMetrics().RecordConfigReload(false, time.Since(reloadStart))
				} else {
					cfg = newCfg
					server.GetLogger().Info("configuration hot-reloaded successfully")
					server.GetMetrics().RecordConfigReload(true, time.Since(reloadStart))
				}
			})
			go watcher.Start(ctx)
		}
	}

	// Wait for signal
	for {
		sig := <-sigChan
		if sig == syscall.SIGHUP {
			// Reload configuration
			if *configPath == "" {
				server.GetLogger().Warn("SIGHUP received but no config file specified, skipping reload")
				continue
			}
			server.GetLogger().Info("SIGHUP received, reloading configuration", map[string]any{
				"config_path": *configPath,
			})

			reloadStart := time.Now()
			newCfg, reloadErr := config.Load(*configPath)
			if reloadErr != nil {
				server.GetLogger().Error("config reload failed: invalid config", map[string]any{
					"error": reloadErr.Error(),
				})
				server.GetMetrics().RecordConfigReload(false, time.Since(reloadStart))
				continue
			}

			result := config.Validate(newCfg)
			if !result.IsValid() {
				server.GetLogger().Error("config reload failed: validation errors", map[string]any{
					"errors": result.String(),
				})
				server.GetMetrics().RecordConfigReload(false, time.Since(reloadStart))
				continue
			}

			if reloadErr = server.ReloadConfig(newCfg); reloadErr != nil {
				server.GetLogger().Error("config reload failed", map[string]any{
					"error": reloadErr.Error(),
				})
			} else {
				// Update config reference for config dump
				cfg = newCfg
				server.GetLogger().Info("configuration reloaded successfully")
			}
			continue
		}

		// SIGINT or SIGTERM - shut down
		server.GetLogger().Info("received signal, shutting down", map[string]any{"signal": sig.String()})
		break
	}

	// Graceful shutdown
	signal.Stop(sigChan)
	cancel()

	// Stop next-gen components
	nextGenComponents.Stop()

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
		fmt.Fprintf(stderr, "Error stopping server: %v\n", err)
		return 1
	}

	return 0
}
