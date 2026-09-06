package runner

import generated_wes "github.com/calypr/turbine/apigen/server/wes"

type Runner interface {
	Setup() error
	RunTask(task generated_wes.RunRequest) error
	Version() string
}
