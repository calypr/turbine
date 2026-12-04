package server

import (
	"fmt"
	"maps"

	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/runner"
)

// SetupRunners validates configured engines before advertising them in WES
// service info. An invalid runner leaves the server configuration unchanged.
func (s *WESServer) SetupRunners(cfg config.Config) error {
	engines := make(map[string]runner.Runner, len(cfg.Engines))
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

		if err := r.Setup(); err != nil {
			return fmt.Errorf("configure engine %q: %w", name, err)
		}
		engines[name] = r
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.s3 = cfg.S3
	maps.Copy(s.engines, engines)
	return nil
}
