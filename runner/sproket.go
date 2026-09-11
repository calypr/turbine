package runner

import (
	"fmt"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

func NewSprocketRunner(conf config.SprocketConfig) *SprocketRunner {
	return &SprocketRunner{
		VersionString: "latest",
	}
}

type SprocketRunner struct {
	VersionString string
}

func (r *SprocketRunner) Version() string {
	return r.VersionString
}

// SetVersion overrides the advertised Sprocket version.
func (r *SprocketRunner) SetVersion(v string) {
	if v != "" {
		r.VersionString = v
	}
}

func (r *SprocketRunner) Setup() error {
	// Implement the setup logic for Sprocket here.
	return nil
}

// RunTask implements [Runner]. Not yet implemented.
func (r *SprocketRunner) RunTask(task wes.RunRequest) (string, error) {
	return "", fmt.Errorf("sprocket runner: RunTask not implemented")
}

// Status implements [Runner]. Not yet implemented.
func (r *SprocketRunner) Status(backendID string) (wes.State, error) {
	return wes.UNKNOWN, fmt.Errorf("sprocket runner: Status not implemented")
}
