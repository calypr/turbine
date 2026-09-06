package runner

// The Nextflow runner is designed to execute Nextflow workflows.
// It will execute Nextflow workflows using the specified Docker image. The work will
// be sent to the configured TES server. The image should be a nextflow runner image
// that includes the Nextflow binary and the GA4GH TES configuration. The server
// will be told the URL of the TES server to which it should send the workflow execution requests.

import (
	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

type NextflowRunner struct {
	VersionString string
}

func NewNextflowRunner(conf config.NextflowConfig) *NextflowRunner {
	return &NextflowRunner{
		VersionString: "latest",
	}
}

// RunTask implements [Runner].
func (r *NextflowRunner) RunTask(task wes.RunRequest) error {
	panic("unimplemented")
}

// Setup implements [Runner].
func (r *NextflowRunner) Setup() error {
	panic("unimplemented")
}

func (r *NextflowRunner) Version() string {
	return r.VersionString
}

func (r *NextflowRunner) Run() error {
	// Implement the logic to run a Nextflow workflow here.
	return nil
}
