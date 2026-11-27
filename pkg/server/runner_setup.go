package server

import (
	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/runner"
)

// SetupRunners registers one runner per engine declared in the config.
//
// Each configured engine is wrapped in a generic EngineRunner whose version is
// taken from the engine's config (defaulting to "latest"). This is what the
// WES service-info endpoint advertises as supported engines.
func (s *WESServer) SetupRunners(cfg config.Config) {
	// Stash the shared S3 config so WESServer.RunWorkflow can compute and
	// persist each run's output directory (s3://<bucket>/<prefix>/runs/<id>/).
	s.mu.Lock()
	s.s3 = cfg.S3
	s.mu.Unlock()

	for name, ec := range cfg.Engines {
		var r runner.Runner

		if ec.Nextflow != nil {
			r = runner.NewNextflowRunner(*ec.Nextflow, cfg.Tes, cfg.S3)
		} else if ec.Galaxy != nil {
			r = runner.NewGalaxyRunner(*ec.Galaxy)
		} else if ec.Cromwell != nil {
			r = runner.NewCromwellRunner(*ec.Cromwell)
		} else if ec.Sprocket != nil {
			r = runner.NewSprocketRunner(*ec.Sprocket, cfg.Tes, cfg.S3)
		} else if ec.Toil != nil {
			r = runner.NewToilRunner(*ec.Toil, cfg.Tes, cfg.S3)
		} else if ec.Snakemake != nil {
			r = runner.NewSnakemakeRunner(*ec.Snakemake)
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
			case *runner.ToilRunner:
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
