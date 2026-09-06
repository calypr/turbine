package runner

import (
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

// RunTask implements [Runner].
func (r *SnakemakeRunner) RunTask(task wes.RunRequest) error {
	panic("unimplemented")
}

func (r *SnakemakeRunner) Run() error {
	// Implement the logic to run a Snakemake workflow here.
	return nil
}
