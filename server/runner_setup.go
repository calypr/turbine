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

		if ec.Nextflow != nil {
			r = runner.NewNextflowRunner(*ec.Nextflow, cfg.TesServer)
		} else if ec.Galaxy != nil {
			r = runner.NewGalaxyRunner(*ec.Galaxy)
		} else if ec.Cromwell != nil {
			r = runner.NewCromwellRunner(*ec.Cromwell)
		} else if ec.Sprocket != nil {
			r = runner.NewSprocketRunner(*ec.Sprocket)
		} else if ec.Snakemake != nil {
			r = runner.NewSnakemakeRunner(*ec.Snakemake)
		}

		if r != nil {
			if err := r.Setup(); err != nil {
				// Skip engines that fail to set up rather than aborting the whole server.
				continue
			}
			// Advertise the configured engine version (defaulting to the
			// runner's own version when none is configured).
			r.SetVersion(ec.Version)
			s.mu.Lock()
			s.engines[name] = r
			s.mu.Unlock()
		}
	}
}
