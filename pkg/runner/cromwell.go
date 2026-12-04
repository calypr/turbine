package runner

// The Cromwell runner is designed to work as a proxy endpoints for Cromwell server interactions.
// The Cromwell workflow API spec can be found at
// https://github.com/broadinstitute/cromwell/blob/develop/engine/src/main/resources/swagger/cromwell.yaml
// The primary configuration is the host URL of the Cromwell server.

import (
	"fmt"

	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/server/generated/wes"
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

// SetVersion overrides the advertised Cromwell version.
func (r *CromwellRunner) SetVersion(v string) {
	if v != "" {
		r.VersionString = v
	}
}

func (r *CromwellRunner) Setup() error {
	// Implement the setup logic for Cromwell here.
	return nil
}

// RunTask implements [Runner]. Not yet implemented.
func (r *CromwellRunner) RunTask(task wes.RunRequest) (string, error) {
	return "", fmt.Errorf("cromwell runner: RunTask not implemented")
}

// Status implements [Runner]. Not yet implemented.
func (r *CromwellRunner) Status(backendID string) (wes.State, error) {
	return wes.UNKNOWN, fmt.Errorf("cromwell runner: Status not implemented")
}

// Logs implements [Runner]. Not yet implemented; returns an empty log and no
// tasks (the runner cannot be dispatched).
func (r *CromwellRunner) Logs(backendID string, runID string) (wes.Log, []wes.TaskLog, error) {
	return wes.Log{}, nil, nil
}
