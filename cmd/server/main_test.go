package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/internal/storage/memory"
	"github.com/calypr/turbine/internal/storage/postgres"
)

func TestLoadConfigYAMLRoundTrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "turbine.yaml")
	// Note: engines.<name> maps to config.EngineConfig, which nests the
	// per-engine sub-configs (galaxy, nextflow, ...) one level deeper.
	doc := []byte("server: http://127.0.0.1:9080\n" +
		"engines:\n" +
		"  nextflow:\n" +
		"    version: \"24.10\"\n" +
		"  galaxy:\n" +
		"    galaxy:\n" +
		"      server: \"http://localhost:8080\"\n")
	if err := os.WriteFile(path, doc, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}

	if cfg.Engines["nextflow"].Version != "24.10" {
		t.Fatalf("nextflow version = %q, want 24.10", cfg.Engines["nextflow"].Version)
	}
	if cfg.Engines["galaxy"].Galaxy == nil || cfg.Engines["galaxy"].Galaxy.Server != "http://localhost:8080" {
		t.Fatalf("galaxy config = %+v, want server http://localhost:8080", cfg.Engines["galaxy"])
	}
}

// TestOpenDatabaseSelectsPostgres verifies that a configured postgres block
// routes to the Postgres backend (and that a bad DSN surfaces a connect error,
// not a nil backend or the memory fallback).
func TestOpenDatabaseSelectsPostgres(t *testing.T) {
	db, err := openDatabase(config.DatabaseConfig{
		Postgres: &config.PostgresConfig{DSN: "postgres://unused@localhost:1/none"},
	})
	if err == nil {
		t.Fatal("expected a connection error for an unreachable DSN")
	}
	if db == nil {
		t.Fatal("expected a non-nil backend with a connection error")
	}
	if _, ok := db.(*postgres.Store); !ok {
		t.Fatalf("expected *postgres.Store, got %T", db)
	}
}

func TestOpenDatabaseMemoryBackend(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config config.DatabaseConfig
	}{
		{name: "default"},
		{name: "explicit", config: config.DatabaseConfig{Memory: &config.MemoryConfig{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := openDatabase(tc.config)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := db.(*memory.Store); !ok {
				t.Fatalf("expected *memory.Store, got %T", db)
			}
		})
	}
}
