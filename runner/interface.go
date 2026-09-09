package runner

import generated_wes "github.com/calypr/turbine/apigen/server/wes"

type Runner interface {
	Setup() error
	// RunTask executes a WES run request via the runner's backend and returns
	// the backend's task id (e.g. the TES task id). The caller (the WES
	// server) tracks that id and polls the backend for completion.
	RunTask(task generated_wes.RunRequest) (string, error)
	Version() string
}
