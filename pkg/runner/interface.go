package runner

import generated_wes "github.com/calypr/turbine/pkg/server/generated/wes"

// RunIDTag is the tag the watcher carries in RunRequest.Tags with the WES run
// id (e.g. "run-1"). The WES request itself does not carry its own id (it is
// minted by db.AddRun after the request is received), so runners that need it
// — e.g. to derive an s3:// output destination or log prefix — read it from
// this tag. See WESServer/Watcher.submit.
const RunIDTag = "turbine.run_id"

// DispatchTokenTag identifies a single manager task submission across retries
// of the database write and across watcher restarts.
const DispatchTokenTag = "turbine.dispatch_token"

// DispatchLookup finds a manager task after a submission with an unknown result.
// An empty ID and nil error mean the backend has no matching task.
type DispatchLookup interface {
	LookupDispatch(token string) (string, error)
}

// Runner is the contract every workflow engine backend implements. A runner
// translates a WES run into its backend's execution model and reports progress
// back as WES states.
type Runner interface {
	Setup() error
	// RunTask executes a WES run request via the runner's backend and returns
	// the backend's task id (e.g. the TES task id). The caller (the WES
	// server's background watcher) stores that id and later polls the backend
	// for completion via Status. Watchers set RunIDTag on the request's Tags
	// before calling RunTask, so runners can read it.
	RunTask(task generated_wes.RunRequest) (string, error)
	// Status reports the current WES state for the run identified by backendID
	// in this runner's backend. It must be safe to call repeatedly and must
	// return generated_wes.UNKNOWN (with an error) when the backend cannot be
	// reached.
	Status(backendID string) (generated_wes.State, error)
	// Logs returns the run's top-level log and its per-task logs. backendID
	// identifies the manager task in this runner's backend; runID is the WES
	// run id (read from the task's RunIDTag) used to enumerate nested tasks.
	// The top-level log is the workflow run's own stdout/stderr, exit code, and
	// timing; per-task logs are one entry per nested task (one per step of the
	// workflow) with the same shape. The implementation may consult the backend
	// (TES) for the manager task and its nested tasks. It is safe to call
	// repeatedly; on backend error, it returns the error and partial/empty
	// values.
	Logs(backendID string, runID string) (generated_wes.Log, []generated_wes.TaskLog, error)
	Version() string
	// SetVersion overrides the version the runner advertises (e.g. the
	// engine version configured for it). It is called by the WES server when
	// wiring up a runner from config.
	SetVersion(v string)
}
