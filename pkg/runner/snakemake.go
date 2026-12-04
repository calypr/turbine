package runner

import (
	"fmt"

	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/server/generated/wes"
)

func NewSnakemakeRunner(conf config.SnakemakeConfig) *SnakemakeRunner {
	return &SnakemakeRunner{
		VersionString: "latest",
	}
}

type SnakemakeRunner struct {
	VersionString string
}

func (r *SnakemakeRunner) Version() string {
	return r.VersionString
}

// SetVersion overrides the advertised Snakemake version.
func (r *SnakemakeRunner) SetVersion(v string) {
	if v != "" {
		r.VersionString = v
	}
}

func (r *SnakemakeRunner) Setup() error {
	// Implement the setup logic for Snakemake here.
	return nil
}

// RunTask implements [Runner]. Not yet implemented.
func (r *SnakemakeRunner) RunTask(task wes.RunRequest) (string, error) {
	return "", fmt.Errorf("snakemake runner: RunTask not implemented")
}

// Status implements [Runner]. Not yet implemented.
func (r *SnakemakeRunner) Status(backendID string) (wes.State, error) {
	return wes.UNKNOWN, fmt.Errorf("snakemake runner: Status not implemented")
}

// Logs implements [Runner]. Not yet implemented; returns an empty log and no
// tasks (the runner cannot be dispatched).
func (r *SnakemakeRunner) Logs(backendID string, runID string) (wes.Log, []wes.TaskLog, error) {
	return wes.Log{}, nil, nil
}
