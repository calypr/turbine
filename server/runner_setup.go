package server

import (
	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/runner"
)

// SetupRunners registers one runner per engine declared in the config.
//
// Each configured engine is wrapped in a generic EngineRunner whose version is
// taken from the engine's config (defaulting to "latest"). This is what the
// WES service-info endpoint advertises as supported engines.
func (s *WESServer) SetupRunners(cfg config.Config) {
	for name, ec := range cfg.Engines {
		var r runner.Runner

		switch name {
		case "nextflow":
			if ec.Nextflow != nil {
				r = runner.NewNextflowRunner(*ec.Nextflow, cfg.TesServer)
			} else {
				r = runner.NewNextflowRunner(config.NextflowConfig{}, cfg.TesServer)
			}
		case "galaxy":
			if ec.Galaxy != nil {
				r = runner.NewGalaxyRunner(*ec.Galaxy)
			} else {
				r = runner.NewGalaxyRunner(config.GalaxyConfig{})
			}
		case "cromwell":
			if ec.Cromwell != nil {
				r = runner.NewCromwellRunner(*ec.Cromwell)
			} else {
				r = runner.NewCromwellRunner(config.CromwellConfig{})
			}
		case "sprocket":
			if ec.Sprocket != nil {
				r = runner.NewSprocketRunner(*ec.Sprocket)
			} else {
				r = runner.NewSprocketRunner(config.SprocketConfig{})
			}
		case "snakemake":
			if ec.Snakemake != nil {
				r = runner.NewSnakemakeRunner(*ec.Snakemake)
			} else {
				r = runner.NewSnakemakeRunner(config.SnakemakeConfig{})
			}
		}

		if r == nil {
			continue
		}

		if ec.Version != "" {
			switch rr := r.(type) {
			case *runner.NextflowRunner:
				rr.VersionString = ec.Version
			case *runner.GalaxyRunner:
				rr.VersionString = ec.Version
			case *runner.CromwellRunner:
				rr.VersionString = ec.Version
			case *runner.SprocketRunner:
				rr.VersionString = ec.Version
			case *runner.SnakemakeRunner:
				rr.VersionString = ec.Version
			}
		}

		s.mu.Lock()
		s.engines[name] = r
		s.mu.Unlock()
		_ = r.Setup()
	}
}
