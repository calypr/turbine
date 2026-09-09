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

func (r *SprocketRunner) Setup() error {
	// Implement the setup logic for Sprocket here.
	return nil
}

// RunTask implements [Runner]. Not yet implemented.
func (r *SprocketRunner) RunTask(task wes.RunRequest) (string, error) {
	return "", fmt.Errorf("sprocket runner: RunTask not implemented")
}
