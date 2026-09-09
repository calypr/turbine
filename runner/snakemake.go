package runner

import (
	"fmt"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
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

func (r *SnakemakeRunner) Setup() error {
	// Implement the setup logic for Snakemake here.
	return nil
}

// RunTask implements [Runner]. Not yet implemented.
func (r *SnakemakeRunner) RunTask(task wes.RunRequest) (string, error) {
	return "", fmt.Errorf("snakemake runner: RunTask not implemented")
}
