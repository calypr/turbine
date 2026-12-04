package server

// Package wes implements the workflow execution service (WES) API handlers.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	generated_wes "github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/dbi"
	"github.com/calypr/turbine/runner"
)

// PollOptions tunes the background watcher loop that submits runs and polls
// their runner's backend for a terminal state.
type PollOptions struct {
	// Initial is the first backoff interval between polls of a run.
	Initial time.Duration
	// Max caps the backoff interval (exponential backoff saturates here).
	Max time.Duration
}

// defaultPoll is the standard poll schedule: start at 1s, double each poll,
// cap at 1m.
var defaultPoll = PollOptions{Initial: time.Second, Max: time.Minute}

// WESServer implements the WES server interface. All run state is persisted
// through a dbi.Database (the source of truth); the in-memory maps that once
// held run state have been removed. A single background watcher
// (see watcher.go) submits runs to their runner and polls for completion.
type WESServer struct {
	mu      sync.RWMutex
	engines map[string]runner.Runner

	// db is the persistence backend and the source of truth for run state.
	db dbi.Database
	// poll tunes the background watcher loop.
	poll PollOptions

	// s3 carries the shared S3 config (from config.Config). RunWorkflow uses it
	// to compute each run's output directory (s3://<bucket>/<prefix>/runs/<id>/)
	// and persist it on the RunRecord so GetRunLog can report it to the caller.
	s3 config.S3Config

	// watcher is the single background goroutine that submits and polls runs.
	watcher *Watcher
}

// NewWESServer creates a new WESServer instance that reads and writes run
// state through db.
func NewWESServer(db dbi.Database) *WESServer {
	return &WESServer{
		engines: make(map[string]runner.Runner),
		db:      db,
		poll:    defaultPoll,
	}
}

// SetPoll overrides the watcher's poll schedule. It must be called before
// StartWatcher.
func (s *WESServer) SetPoll(poll PollOptions) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.poll = poll
}

// StartWatcher launches the single background goroutine that submits runs and
// polls their runners until they reach a terminal state.
func (s *WESServer) StartWatcher() {
	// NewWatcher reads the poll schedule (taking the read lock), so build it
	// before taking the write lock to avoid self-deadlock.
	w := NewWatcher(s)
	s.mu.Lock()
	s.watcher = w
	s.mu.Unlock()
	w.Start()
}

// StopWatcher stops the background watcher, if one is running.
func (s *WESServer) StopWatcher() {
	s.mu.Lock()
	w := s.watcher
	s.watcher = nil
	s.mu.Unlock()
	if w != nil {
		w.Stop()
	}
}

// Shutdown stops any in-flight background watcher.
func (s *WESServer) Shutdown() {
	s.StopWatcher()
}

// Ensure WESServer implements StrictServerInterface at compile time.
var _ generated_wes.StrictServerInterface = (*WESServer)(nil)

// --- helpers ---

// engineFor returns the runner selected for req, mirroring the engine
// resolution rules: an explicitly requested engine, else the sole configured
// engine, else nil.
func (s *WESServer) engineFor(req *generated_wes.RunRequest) runner.Runner {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if req.WorkflowEngine != nil && *req.WorkflowEngine != "" {
		if r, ok := s.engines[*req.WorkflowEngine]; ok {
			return r
		}
		return nil
	}
	if len(s.engines) == 1 {
		for _, r := range s.engines {
			return r
		}
	}
	return nil
}

// --- StrictServerInterface ---

func (s *WESServer) ListRuns(ctx context.Context, req generated_wes.ListRunsRequestObject) (generated_wes.ListRunsResponseObject, error) {
	statuses, err := s.db.ListRunStatuses()
	if err != nil {
		slog.Error("failed to list runs", "error", err)
		return generated_wes.ListRuns500JSONResponse(databaseError()), nil
	}

	sort.Slice(statuses, func(i, j int) bool { return statuses[i].RunId < statuses[j].RunId })
	items := make([]generated_wes.RunListResponse_Runs_Item, 0, len(statuses))
	for _, rs := range statuses {
		item := generated_wes.RunListResponse_Runs_Item{}
		if err := item.FromRunStatus(rs); err != nil {
			return nil, fmt.Errorf("failed to wrap run status: %w", err)
		}
		items = append(items, item)
	}

	resp := generated_wes.ListRuns200JSONResponse{Runs: &items}
	return resp, nil
}

func (s *WESServer) RunWorkflow(ctx context.Context, req generated_wes.RunWorkflowRequestObject) (generated_wes.RunWorkflowResponseObject, error) {
	if req.Body == nil {
		return runWorkflowBadRequest("multipart request body is required"), nil
	}

	form, err := req.Body.ReadForm(32 << 20)
	if err != nil {
		return runWorkflowBadRequest(fmt.Sprintf("invalid multipart request: %v", err)), nil
	}
	defer form.RemoveAll()

	workflowType := formValue(form.Value, "workflow_type")
	workflowTypeVersion := formValue(form.Value, "workflow_type_version")
	workflowURL := formValue(form.Value, "workflow_url")
	if workflowType == "" || workflowTypeVersion == "" || workflowURL == "" {
		return runWorkflowBadRequest("workflow_type, workflow_type_version, and workflow_url are required"), nil
	}

	workflowParams, err := jsonMap(formValue(form.Value, "workflow_params"))
	if err != nil {
		return runWorkflowBadRequest("workflow_params must be a JSON object"), nil
	}
	tags, err := jsonStringMap(formValue(form.Value, "tags"))
	if err != nil {
		return runWorkflowBadRequest("tags must be a JSON object with string values"), nil
	}
	engineParameters, err := jsonStringMap(formValue(form.Value, "workflow_engine_parameters"))
	if err != nil {
		return runWorkflowBadRequest("workflow_engine_parameters must be a JSON object with string values"), nil
	}

	slog.Info("run workflow", "workflow_type", workflowType, "workflow_type_version", workflowTypeVersion, "workflow_url", workflowURL)

	runRequest := generated_wes.RunRequest{
		WorkflowType:        workflowType,
		WorkflowTypeVersion: workflowTypeVersion,
		WorkflowUrl:         workflowURL,
	}
	if workflowParams != nil {
		runRequest.WorkflowParams = &workflowParams
	}
	if tags != nil {
		runRequest.Tags = &tags
	}
	if engineParameters != nil {
		runRequest.WorkflowEngineParameters = &engineParameters
	}
	if workflowEngine := formValue(form.Value, "workflow_engine"); workflowEngine != "" {
		runRequest.WorkflowEngine = &workflowEngine
	}
	if workflowEngineVersion := formValue(form.Value, "workflow_engine_version"); workflowEngineVersion != "" {
		runRequest.WorkflowEngineVersion = &workflowEngineVersion
	}

	// Record the run in the database (source of truth) and return its id
	// immediately. Submission to the runner and polling for completion are
	// handled by the single background watcher.
	runID, err := s.db.AddRun(runRequest, engineName(&runRequest))
	if err != nil {
		return nil, fmt.Errorf("failed to store run: %w", err)
	}

	// Persist the s3:// output directory for this run (when S3 output is
	// configured) so GetRunLog can report it to the caller. The value is
	// derived from the shared S3 config + the freshly-minted run id.
	s.mu.RLock()
	s3cfg := s.s3
	s.mu.RUnlock()
	if outDir := s3cfg.RunOutputDir(runID); outDir != "" {
		if err := s.db.SetOutputDir(runID, outDir); err != nil {
			// Best-effort: the run is still recorded; we log but do not fail.
			// The output will simply be unreported by GetRunLog.
		}
	}

	return generated_wes.RunWorkflow200JSONResponse(generated_wes.RunId{RunId: &runID}), nil
}

// engineName returns the engine name to record for a run request. It is the
// explicitly requested engine, or empty when the run must be resolved to the
// sole configured engine by the watcher.
func engineName(req *generated_wes.RunRequest) string {
	if req.WorkflowEngine != nil {
		return *req.WorkflowEngine
	}
	return ""
}

func (s *WESServer) GetRunStatus(ctx context.Context, req generated_wes.GetRunStatusRequestObject) (generated_wes.GetRunStatusResponseObject, error) {
	rec, err := s.db.GetRun(req.RunId)
	if errors.Is(err, dbi.ErrNotFound) {
		return generated_wes.GetRunStatus404JSONResponse(notFound("run not found")), nil
	}
	if err != nil {
		slog.Error("failed to load run", "run_id", req.RunId, "error", err)
		return generated_wes.GetRunStatus500JSONResponse(databaseError()), nil
	}
	state := rec.State
	return generated_wes.GetRunStatus200JSONResponse(generated_wes.RunStatus{RunId: rec.ID, State: &state}), nil
}

func (s *WESServer) GetRunLog(ctx context.Context, req generated_wes.GetRunLogRequestObject) (generated_wes.GetRunLogResponseObject, error) {
	rec, err := s.db.GetRun(req.RunId)
	if errors.Is(err, dbi.ErrNotFound) {
		return generated_wes.GetRunLog404JSONResponse(notFound("run not found")), nil
	}
	if err != nil {
		slog.Error("failed to load run", "run_id", req.RunId, "error", err)
		return generated_wes.GetRunLog500JSONResponse(databaseError()), nil
	}

	state := rec.State
	request := rec.Request

	// Build the run_log from the stored log (set by the watcher on terminal
	// state). When the run is not yet terminal, the log is the zero value and
	// is omitted from the response via `omitempty` (a RunLog with all-nil
	// fields marshals to `{}` and is omitted when RunLog pointer is nil).
	var log *generated_wes.Log
	if rec.RunLog.Stdout != nil || rec.RunLog.Stderr != nil || rec.RunLog.ExitCode != nil ||
		rec.RunLog.Name != nil || rec.RunLog.StartTime != nil || rec.RunLog.EndTime != nil ||
		rec.RunLog.Cmd != nil || rec.RunLog.SystemLogs != nil {
		l := rec.RunLog
		log = &l
	}

	// Build the (deprecated) task_logs array from the stored per-task logs.
	// Each TaskLog is wrapped in the Log | TaskLog union via FromTaskLog.
	taskLogs := make([]generated_wes.RunLog_TaskLogs_Item, 0, len(rec.TaskLogs))
	for _, tl := range rec.TaskLogs {
		var item generated_wes.RunLog_TaskLogs_Item
		if err := item.FromTaskLog(tl); err != nil {
			// Defensive: TaskLog marshals to JSON reliably. A failure here is
			// a bug, but we prefer to surface the run_log over losing the whole
			// response.
			continue
		}
		taskLogs = append(taskLogs, item)
	}

	resp := generated_wes.RunLog{
		RunId:    &rec.ID,
		State:    &state,
		Request:  &request,
		TaskLogs: &taskLogs,
	}
	if log != nil {
		resp.RunLog = log
	}
	// Report the s3:// output directory (if one was derived at dispatch time)
	// so the WES caller knows where to go look for the workflow's published
	// outputs.
	if rec.OutputDir != "" {
		resp.Outputs = &map[string]interface{}{"dir": rec.OutputDir}
	}
	return generated_wes.GetRunLog200JSONResponse(resp), nil
}

func (s *WESServer) CancelRun(ctx context.Context, req generated_wes.CancelRunRequestObject) (generated_wes.CancelRunResponseObject, error) {
	rec, err := s.db.GetRun(req.RunId)
	if errors.Is(err, dbi.ErrNotFound) {
		return generated_wes.CancelRun404JSONResponse(notFound("run not found")), nil
	}
	if err != nil {
		slog.Error("failed to load run", "run_id", req.RunId, "error", err)
		return generated_wes.CancelRun500JSONResponse(databaseError()), nil
	}

	// A terminal run cannot be cancelled; it is already in its final state, so
	// just return it unchanged.
	if dbi.IsTerminalState(rec.State) {
		return generated_wes.CancelRun200JSONResponse(generated_wes.RunId{RunId: &rec.ID}), nil
	}

	// Mark the run CANCELING. The background watcher completes the transition
	// to CANCELED (no backend cancellation is issued).
	if err := s.db.UpdateRunState(req.RunId, generated_wes.CANCELING); err != nil {
		return nil, fmt.Errorf("failed to cancel run: %w", err)
	}

	return generated_wes.CancelRun200JSONResponse(generated_wes.RunId{RunId: &rec.ID}), nil
}

func (s *WESServer) ListTasks(ctx context.Context, req generated_wes.ListTasksRequestObject) (generated_wes.ListTasksResponseObject, error) {
	rec, err := s.db.GetRun(req.RunId)
	if errors.Is(err, dbi.ErrNotFound) {
		return generated_wes.ListTasks404JSONResponse(notFound("run not found")), nil
	}
	if err != nil {
		slog.Error("failed to load run", "run_id", req.RunId, "error", err)
		return generated_wes.ListTasks500JSONResponse(databaseError()), nil
	}

	tasks := make([]generated_wes.TaskLog, 0, len(rec.TaskLogs))
	tasks = append(tasks, rec.TaskLogs...)
	return generated_wes.ListTasks200JSONResponse(generated_wes.TaskListResponse{TaskLogs: &tasks}), nil
}

func (s *WESServer) GetTask(ctx context.Context, req generated_wes.GetTaskRequestObject) (generated_wes.GetTaskResponseObject, error) {
	rec, err := s.db.GetRun(req.RunId)
	if errors.Is(err, dbi.ErrNotFound) {
		return generated_wes.GetTask404JSONResponse(notFound("run not found")), nil
	}
	if err != nil {
		slog.Error("failed to load run", "run_id", req.RunId, "error", err)
		return generated_wes.GetTask500JSONResponse(databaseError()), nil
	}

	for _, tl := range rec.TaskLogs {
		if tl.Id == req.TaskId {
			return generated_wes.GetTask200JSONResponse(tl), nil
		}
	}
	return generated_wes.GetTask404JSONResponse(notFound("task not found")), nil
}

func (s *WESServer) GetServiceInfo(ctx context.Context, req generated_wes.GetServiceInfoRequestObject) (generated_wes.GetServiceInfoResponseObject, error) {
	s.mu.RLock()
	workflowEngineVersions := make(map[string]generated_wes.WorkflowEngineVersion, len(s.engines))
	for name, r := range s.engines {
		workflowEngineVersions[name] = generated_wes.WorkflowEngineVersion{
			WorkflowEngineVersion: &[]string{r.Version()},
		}
	}
	s.mu.RUnlock()

	info := generated_wes.ServiceInfo{
		AuthInstructionsUrl:             "",
		DefaultWorkflowEngineParameters: []generated_wes.DefaultWorkflowEngineParameter{},
		Id:                              "org.ga4gh.turbine",
		Name:                            "Turbine Workflow Execution Service",
		SupportedFilesystemProtocols:    []string{"http", "https", "drs", "s3"},
		SupportedWesVersions:            []string{"1.1.0"},
		SystemStateCounts:               map[string]int64{},
		Tags:                            map[string]string{},
		Type: generated_wes.ServiceType{
			Group:    "org.ga4gh",
			Artifact: "wes",
			Version:  "1.1.0",
		},
		Version:                "dev",
		WorkflowEngineVersions: workflowEngineVersions,
		WorkflowTypeVersions: map[string]generated_wes.WorkflowTypeVersion{
			"CWL": {WorkflowTypeVersion: ptrStrings([]string{"v1.2"})},
			"WDL": {WorkflowTypeVersion: ptrStrings([]string{"1.1"})},
		},
	}
	info.Organization.Name = "Calypr"
	info.Organization.Url = "https://github.com/calypr"
	return generated_wes.GetServiceInfo200JSONResponse(info), nil
}

func formValue(values map[string][]string, name string) string {
	if values == nil || len(values[name]) == 0 {
		return ""
	}
	return values[name][0]
}

func jsonMap(value string) (map[string]interface{}, error) {
	if value == "" {
		return nil, nil
	}
	var result map[string]interface{}
	return result, json.Unmarshal([]byte(value), &result)
}

func jsonStringMap(value string) (map[string]string, error) {
	if value == "" {
		return nil, nil
	}
	var result map[string]string
	return result, json.Unmarshal([]byte(value), &result)
}

func databaseError() generated_wes.ErrorResponse {
	message, code := "database operation failed", int32(500)
	return generated_wes.ErrorResponse{Msg: &message, StatusCode: &code}
}

func notFound(message string) generated_wes.ErrorResponse {
	statusCode := int32(404)
	return generated_wes.ErrorResponse{Msg: &message, StatusCode: &statusCode}
}

func runWorkflowBadRequest(message string) generated_wes.RunWorkflow400JSONResponse {
	statusCode := int32(400)
	return generated_wes.RunWorkflow400JSONResponse(generated_wes.ErrorResponse{Msg: &message, StatusCode: &statusCode})
}

func ptrStrings(values []string) *[]string { return &values }
