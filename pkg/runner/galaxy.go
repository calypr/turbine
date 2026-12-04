package runner

// This is a proxy runner for Galaxy workflows. It implements the [Runner] interface.
// It will act as an intermediary between the Galaxy workflow engine and the Turbine system
//

import (
	"fmt"

	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/server/generated/wes"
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

// Status implements [Runner]. Not yet implemented.
func (r *GalaxyRunner) Status(backendID string) (wes.State, error) {
	return wes.UNKNOWN, fmt.Errorf("galaxy runner: Status not implemented")
}

// Logs implements [Runner]. Not yet implemented; returns an empty log and no
// tasks (the runner cannot be dispatched).
func (r *GalaxyRunner) Logs(backendID string, runID string) (wes.Log, []wes.TaskLog, error) {
	return wes.Log{}, nil, nil
}

func (r *GalaxyRunner) Version() string {
	return r.VersionString
}

// SetVersion overrides the advertised Galaxy version.
func (r *GalaxyRunner) SetVersion(v string) {
	if v != "" {
		r.VersionString = v
	}
}

func (r *GalaxyRunner) Setup() error {
	// Implement the setup logic for Galaxy here.
	return nil
}
