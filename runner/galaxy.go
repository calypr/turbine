package runner

// This is a proxy runner for Galaxy workflows. It implements the [Runner] interface.
// It will act as an intermediary between the Galaxy workflow engine and the Turbine system
//

import (
	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

func NewGalaxyRunner(conf config.GalaxyConfig) *GalaxyRunner {
	return &GalaxyRunner{
		VersionString: "latest",
	}
}

type GalaxyRunner struct {
	VersionString string
}

// RunTask implements [Runner].
func (r *GalaxyRunner) RunTask(task wes.RunRequest) error {
	panic("unimplemented")
}

func (r *GalaxyRunner) Version() string {
	return r.VersionString
}

func (r *GalaxyRunner) Setup() error {
	// Implement the setup logic for Galaxy here.
	return nil
}

func (r *GalaxyRunner) Run() error {
	// Implement the logic to run a Galaxy workflow here.
	return nil
}
