package runner

import generated_wes "github.com/calypr/turbine/apigen/server/wes"

// Runner is the contract every workflow engine backend implements. A runner
// translates a WES run into its backend's execution model and reports progress
// back as WES states.
type Runner interface {
	Setup() error
	// RunTask executes a WES run request via the runner's backend and returns
	// the backend's task id (e.g. the TES task id). The caller (the WES
	// server's background watcher) stores that id and later polls the backend
	// for completion via Status.
	RunTask(task generated_wes.RunRequest) (string, error)
	// Status reports the current WES state for the run identified by backendID
	// in this runner's backend. It must be safe to call repeatedly and must
	// return generated_wes.UNKNOWN (with an error) when the backend cannot be
	// reached.
	Status(backendID string) (generated_wes.State, error)
	Version() string
	// SetVersion overrides the version the runner advertises (e.g. the
	// engine version configured for it). It is called by the WES server when
	// wiring up a runner from config.
	SetVersion(v string)
}
