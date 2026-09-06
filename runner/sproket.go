package runner

import (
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

// RunTask implements [Runner].
func (r *SprocketRunner) RunTask(task wes.RunRequest) error {
	panic("unimplemented")
}

func (r *SprocketRunner) Run() error {
	// Implement the logic to run a Sprocket workflow here.
	return nil
}
