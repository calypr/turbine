package dbi

import (
	"time"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

// RunRecord is the full server-side record for a single WES run. It extends
// the WES RunRequest with the server-tracked state: the current WES state, the
// runner-specific backend identifier (e.g. a TES task id or a Cromwell workflow
// id) used to poll for progress, and the name of the engine (runner) that owns
// the run. BackendID and EngineName are not part of the public WES RunStatus
// or RunLog responses; they exist so the background watcher knows how to reach
// the run's backend.
type RunRecord struct {
	ID                string
	Request           wes.RunRequest
	State             wes.State
	BackendID         string
	EngineName        string
	DispatchToken     string
	DispatchStartedAt *time.Time
	// OutputDir, when set, is the s3:// directory the run's published workflow
	// outputs are expected to be copied to. It is populated by the WESServer
	// from the S3 config at dispatch time and returned in the WES GetRunLog
	// response's `outputs` field.
	OutputDir string
	// RunLog is the run's top-level log (stdout/stderr, exit code, timing)
	// captured by the watcher once the run reaches a terminal state. It is
	// returned in the WES GetRunLog response's `run_log` field.
	RunLog wes.Log
	// TaskLogs is one entry per nested task (per workflow step) captured along
	// with RunLog. It is returned in the WES GetRunLog response's `task_logs`
	// array and the ListTasks response.
	TaskLogs []wes.TaskLog
}

// Database is the persistence backend for WES runs. All state read by the WES
// handlers and written by the background watcher flows through this interface,
// so the in-memory and future SQL implementations behave identically.
type Database interface {
	Connect() error

	// AddRun stores a new run in the INITIALIZING state and returns its id.
	AddRun(req wes.RunRequest, engineName string) (string, error)

	// GetRun returns the full record for id, or an error if it does not exist.
	GetRun(id string) (RunRecord, error)

	// UpdateRunState sets the WES state for id.
	UpdateRunState(id string, state wes.State) error

	// ClaimDispatch records the only dispatch attempt allowed for an initializing run.
	ClaimDispatch(id, token string, startedAt time.Time) (bool, error)

	// FailDispatch marks an unmatched dispatch as failed if it is still pending.
	FailDispatch(id, token string) (bool, error)

	// SetBackendID records the runner's backend identifier for id.
	SetBackendID(id string, backendID string) error

	// SetOutputDir records the s3:// output directory for id (see RunRecord).
	SetOutputDir(id string, dir string) error

	// SetLog records the run's top-level log and per-task logs for id. It is
	// called by the watcher once the run reaches a terminal state. The values
	// are deep-copied so subsequent mutations by the caller do not affect the
	// stored record.
	SetLog(id string, log wes.Log, tasks []wes.TaskLog) error

	// ListActiveRuns returns all runs whose state is not yet terminal.
	ListActiveRuns() ([]RunRecord, error)

	// ListAll returns every stored run.
	ListAll() ([]RunRecord, error)

	// ListRunStatuses returns the lightweight projection used by WES run listing.
	ListRunStatuses() ([]wes.RunStatus, error)
}

// IsTerminalState reports whether a WES state is terminal, i.e. the run will
// not progress further and no longer needs to be polled.
func IsTerminalState(state wes.State) bool {
	switch state {
	case wes.COMPLETE, wes.EXECUTORERROR, wes.SYSTEMERROR, wes.CANCELED, wes.PREEMPTED:
		return true
	default:
		return false
	}
}

// StartDatabase constructs and connects a Database from config. It returns a
// nil Database (with a nil error) when no backend is configured, so callers may
// fall back to an in-memory store.
func StartDatabase(conf config.DatabaseConfig) (Database, error) {
	switch {
	case conf.Postgres != nil:
		db := NewPostgres(conf.Postgres.DSN)
		return db, db.Connect()
	case conf.Memory != nil:
		db := NewMemory()
		return db, db.Connect()
	default:
		return nil, nil
	}
}
