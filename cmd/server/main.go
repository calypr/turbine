package server

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/adaptor"
	"github.com/gofiber/fiber/v3/middleware/recover"

	"github.com/spf13/cobra"
	yaml "sigs.k8s.io/yaml"

	"github.com/calypr/turbine/pkg/config"
	wes "github.com/calypr/turbine/pkg/server"
	generated_wes "github.com/calypr/turbine/pkg/server/generated/wes"
	"github.com/calypr/turbine/pkg/storage"
	"github.com/calypr/turbine/pkg/storage/memory"
	"github.com/calypr/turbine/pkg/storage/postgres"
)

var Port = 9080

var configPath string

// loadConfig loads the turbine config from configPath using a YAML parser.
// When configPath is empty (or the env var TURBINE_CONFIG is unset), an empty
// config is returned so the server starts with no engines registered.
func loadConfig(configPath string) (config.Config, error) {
	var cfg config.Config

	path := configPath
	if path == "" {
		path = os.Getenv("TURBINE_CONFIG")
	}
	if path == "" {
		return cfg, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config file: %w", err)
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config file: %w", err)
	}
	return cfg, nil
}

func openDatabase(conf config.DatabaseConfig) (storage.Database, error) {
	var db storage.Database
	if conf.Postgres != nil {
		db = postgres.New(conf.Postgres.DSN)
	} else {
		db = memory.New()
	}
	return db, db.Connect()
}

var Cmd = &cobra.Command{
	Use:     "serve",
	Aliases: []string{"run"},
	Short:   "Starts the WES API server",
	Run: func(cmd *cobra.Command, args []string) {
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
		slog.SetDefault(logger)

		fatal := func(msg string, args ...any) {
			logger.Error(msg, args...)
			os.Exit(1)
		}

		// Load config (if provided) and register the configured engines.
		cfg, err := loadConfig(configPath)
		if err != nil {
			fatal("failed to load config", "err", err)
		}

		// Build Fiber runtime and middleware pipeline.
		app := fiber.New(fiber.Config{
			ReadTimeout:    30 * time.Second,
			WriteTimeout:   120 * time.Second,
			IdleTimeout:    120 * time.Second,
			ReadBufferSize: 64 * 1024,
			AppName:        "Turbine WES Server",
		})
		app.Use(recover.New())

		// Open the persistence backend (source of truth for run state). When no
		// backend is configured, fall back to the in-memory store.
		db, err := openDatabase(cfg.Database)
		if err != nil {
			fatal("failed to start database", "err", err)
		}

		// Generate OpenAPI routes as net/http handlers, then mount them on Fiber v3.
		// Fiber's adaptor preserves the generated request/response semantics while
		// keeping Fiber as the process's HTTP server.
		wesSrv := wes.NewWESServer(db)
		if err := wesSrv.SetupRunners(cfg); err != nil {
			fatal("failed to configure runners", "err", err)
		}
		wesSrv.StartWatcher()

		handler := generated_wes.NewStrictHandler(wesSrv, nil)
		wesHandler := generated_wes.HandlerWithOptions(handler, generated_wes.StdHTTPServerOptions{
			BaseURL: "/ga4gh/wes/v1",
		})
		app.Use(adaptor.HTTPHandler(wesHandler))

		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(sigCh)

		addr := fmt.Sprintf(":%d", Port)
		logger.Info("server starting", "addr", addr)

		errCh := make(chan error, 1)
		go func() {
			if err := app.Listen(addr); err != nil {
				errCh <- err
			}
		}()

		select {
		case err := <-errCh:
			fatal("server listen failed", "err", err)
		case sig := <-sigCh:
			logger.Info("shutdown signal received", "signal", sig.String())
		case <-cmd.Context().Done():
			logger.Info("shutdown requested by context cancellation")
		}

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := app.ShutdownWithContext(shutdownCtx); err != nil {
			fatal("server shutdown failed", "err", err)
		}
		wesSrv.Shutdown()
		logger.Info("server shutdown complete")

	},
}

func init() {
	Cmd.Flags().StringVar(&configPath, "config", "", "Path to a YAML config file (e.g. engines). Falls back to $TURBINE_CONFIG; empty means no engines registered.")
}
