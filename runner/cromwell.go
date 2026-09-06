package runner

// The Cromwell runner is designed to work as a proxy endpoints for Cromwell server interactions.
// The Cromwell workflow API spec can be found at
// https://github.com/broadinstitute/cromwell/blob/develop/engine/src/main/resources/swagger/cromwell.yaml
// The primary configuration is the host URL of the Cromwell server.

import (
	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

func NewCromwellRunner(conf config.CromwellConfig) *CromwellRunner {
	return &CromwellRunner{
		VersionString: "latest",
	}
}

type CromwellRunner struct {
	VersionString string
}

func (r *CromwellRunner) Version() string {
	return r.VersionString
}

func (r *CromwellRunner) Setup() error {
	// Implement the setup logic for Cromwell here.
	return nil
}

// RunTask implements [Runner].
func (r *CromwellRunner) RunTask(task wes.RunRequest) error {
	panic("unimplemented")
}

func (r *CromwellRunner) Run() error {
	// Implement the logic to run a Cromwell workflow here.
	return nil
}
