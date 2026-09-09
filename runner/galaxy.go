package runner

// This is a proxy runner for Galaxy workflows. It implements the [Runner] interface.
// It will act as an intermediary between the Galaxy workflow engine and the Turbine system
//

import (
	"fmt"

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

// RunTask implements [Runner]. Not yet implemented.
func (r *GalaxyRunner) RunTask(task wes.RunRequest) (string, error) {
	return "", fmt.Errorf("galaxy runner: RunTask not implemented")
}

func (r *GalaxyRunner) Version() string {
	return r.VersionString
}

func (r *GalaxyRunner) Setup() error {
	// Implement the setup logic for Galaxy here.
	return nil
}
