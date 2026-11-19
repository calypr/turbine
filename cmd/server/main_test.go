package server

import (
	"os"
	"path/filepath"
	"testing"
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
