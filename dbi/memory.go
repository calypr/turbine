package dbi

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/calypr/turbine/apigen/server/wes"
)

// ErrNotConnected is returned by operations performed before Connect.
var ErrNotConnected = errors.New("dbi: not connected")

// ErrNotFound is returned when an operation references an unknown run id.
var ErrNotFound = errors.New("dbi: run not found")

// memory is an in-memory implementation of Database.
//
// Runs are stored keyed by id. AddRun generates ids in the same "run-N"
// scheme used by the WES server, so the two stay interchangeable. Values are
// stored as pointers so UpdateRun can mutate them in place, and GetRun
// returns a deep copy so callers cannot mutate stored state.
type memory struct {
	mu        sync.RWMutex
	connected bool
	runs      map[string]*RunRecord
	nextID    atomic.Int64
}

// NewMemory returns a new in-memory Database. Call Connect before use.
func NewMemory() Database {
	return &memory{runs: make(map[string]*RunRecord)}
}

// Connect marks the database ready. It always succeeds.
func (m *memory) Connect() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.connected = true
	return nil
}

func (m *memory) checkConnected() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.connected {
		return ErrNotConnected
	}
	return nil
}

// AddRun deep-copies req and stores it under a freshly generated id (initially
// in the INITIALIZING state), which is returned to the caller.
func (m *memory) AddRun(req wes.RunRequest, engineName string) (string, error) {
	if err := m.checkConnected(); err != nil {
		return "", err
	}
	id := fmt.Sprintf("run-%d", m.nextID.Add(1))

	rec := &RunRecord{
		ID:         id,
		Request:    cloneRunRequest(req),
		State:      wes.INITIALIZING,
		EngineName: engineName,
	}
	m.mu.Lock()
	m.runs[id] = rec
	m.mu.Unlock()
	return id, nil
}

// UpdateRunState sets the WES state for id. It returns an error if no run
// exists for id.
func (m *memory) UpdateRunState(id string, state wes.State) error {
	if err := m.checkConnected(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.runs[id]
	if !ok {
		return ErrNotFound
	}
	rec.State = state
	return nil
}

// SetOutputDir records the s3:// output destination for id.
func (m *memory) SetOutputDir(id string, dir string) error {
	if err := m.checkConnected(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.runs[id]
	if !ok {
		return ErrNotFound
	}
	rec.OutputDir = dir
	return nil
}

func (m *memory) ClaimDispatch(id, token string, startedAt time.Time) (bool, error) {
	if err := m.checkConnected(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.runs[id]
	if !ok || rec.State != wes.INITIALIZING || rec.BackendID != "" || rec.DispatchToken != "" {
		return false, nil
	}
	rec.DispatchToken = token
	rec.DispatchStartedAt = &startedAt
	return true, nil
}

func (m *memory) FailDispatch(id, token string) (bool, error) {
	if err := m.checkConnected(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.runs[id]
	if !ok || rec.State != wes.INITIALIZING || rec.BackendID != "" || rec.DispatchToken != token {
		return false, nil
	}
	rec.State = wes.SYSTEMERROR
	return true, nil
}

// SetBackendID records the runner's backend identifier for id. It returns an
// error if no run exists for id.
func (m *memory) SetBackendID(id string, backendID string) error {
	if err := m.checkConnected(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.runs[id]
	if !ok {
		return ErrNotFound
	}
	rec.BackendID = backendID
	return nil
}

// SetLog records the run's top-level log and per-task logs for id.
func (m *memory) SetLog(id string, log wes.Log, tasks []wes.TaskLog) error {
	if err := m.checkConnected(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.runs[id]
	if !ok {
		return ErrNotFound
	}
	rec.RunLog = cloneLog(log)
	rec.TaskLogs = cloneTaskLogs(tasks)
	return nil
}

// GetRun returns a deep copy of the stored record, or an error if it does not
// exist.
func (m *memory) GetRun(id string) (RunRecord, error) {
	if err := m.checkConnected(); err != nil {
		return RunRecord{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.runs[id]
	if !ok {
		return RunRecord{}, ErrNotFound
	}
	return cloneRecord(*rec), nil
}

// ListActiveRuns returns deep copies of all runs whose state is not terminal.
func (m *memory) ListActiveRuns() ([]RunRecord, error) {
	if err := m.checkConnected(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]RunRecord, 0, len(m.runs))
	for _, rec := range m.runs {
		if !IsTerminalState(rec.State) {
			out = append(out, cloneRecord(*rec))
		}
	}
	return out, nil
}

// ListAll returns deep copies of every stored run.
func (m *memory) ListAll() ([]RunRecord, error) {
	if err := m.checkConnected(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]RunRecord, 0, len(m.runs))
	for _, rec := range m.runs {
		out = append(out, cloneRecord(*rec))
	}
	return out, nil
}

func (m *memory) ListRunStatuses() ([]wes.RunStatus, error) {
	if err := m.checkConnected(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]wes.RunStatus, 0, len(m.runs))
	for _, rec := range m.runs {
		state := rec.State
		out = append(out, wes.RunStatus{RunId: rec.ID, State: &state})
	}
	return out, nil
}

// cloneRecord returns a deep copy of rec, detaching its request's interface
// values (e.g. workflow_params) from the stored record.
func cloneRecord(rec RunRecord) RunRecord {
	if rec.DispatchStartedAt != nil {
		startedAt := *rec.DispatchStartedAt
		rec.DispatchStartedAt = &startedAt
	}
	rec.Request = cloneRunRequest(rec.Request)
	rec.RunLog = cloneLog(rec.RunLog)
	rec.TaskLogs = cloneTaskLogs(rec.TaskLogs)
	return rec
}

// cloneLog returns a deep copy of the WES Log, allocating fresh pointers for
// each non-nil scalar field so the copy does not alias the input.
func cloneLog(log wes.Log) wes.Log {
	out := log
	if log.Name != nil {
		v := *log.Name
		out.Name = &v
	}
	if log.Cmd != nil {
		v := *log.Cmd
		out.Cmd = &v
	}
	if log.StartTime != nil {
		v := *log.StartTime
		out.StartTime = &v
	}
	if log.EndTime != nil {
		v := *log.EndTime
		out.EndTime = &v
	}
	if log.Stdout != nil {
		v := *log.Stdout
		out.Stdout = &v
	}
	if log.Stderr != nil {
		v := *log.Stderr
		out.Stderr = &v
	}
	if log.ExitCode != nil {
		v := *log.ExitCode
		out.ExitCode = &v
	}
	if log.SystemLogs != nil {
		v := *log.SystemLogs
		out.SystemLogs = &v
	}
	return out
}

// cloneTaskLogs returns a deep copy of a TaskLog slice (nil-safe), allocating
// fresh pointers for each non-nil scalar field.
func cloneTaskLogs(in []wes.TaskLog) []wes.TaskLog {
	if in == nil {
		return nil
	}
	out := make([]wes.TaskLog, len(in))
	for i, tl := range in {
		out[i] = tl
		if tl.StartTime != nil {
			v := *tl.StartTime
			out[i].StartTime = &v
		}
		if tl.EndTime != nil {
			v := *tl.EndTime
			out[i].EndTime = &v
		}
		if tl.Stdout != nil {
			v := *tl.Stdout
			out[i].Stdout = &v
		}
		if tl.Stderr != nil {
			v := *tl.Stderr
			out[i].Stderr = &v
		}
		if tl.ExitCode != nil {
			v := *tl.ExitCode
			out[i].ExitCode = &v
		}
		if tl.Cmd != nil {
			v := *tl.Cmd
			out[i].Cmd = &v
		}
		if tl.SystemLogs != nil {
			v := *tl.SystemLogs
			out[i].SystemLogs = &v
		}
	}
	return out
}

// cloneRunRequest returns a deep copy of req via a JSON round-trip. This keeps
// the interface values (e.g. workflow_params) fully detached from the stored
// run.
func cloneRunRequest(req wes.RunRequest) wes.RunRequest {
	raw, err := json.Marshal(req)
	if err != nil {
		return req
	}
	var out wes.RunRequest
	if err := json.Unmarshal(raw, &out); err != nil {
		return req
	}
	return out
}
