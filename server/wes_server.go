package server

// Package wes implements the workflow execution service (WES) API handlers.

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	generated_wes "github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/internal/tesclient"
	"github.com/calypr/turbine/runner"
)

// PollOptions tunes the background loop that polls a runner's backend for a
// run's terminal state.
type PollOptions struct {
	// Initial is the first backoff interval between polls.
	Initial time.Duration
	// Max caps the backoff interval (exponential backoff saturates here).
	Max time.Duration
}

// defaultPoll is the standard poll schedule: start at 1s, double each poll,
// cap at 1m.
var defaultPoll = PollOptions{Initial: time.Second, Max: time.Minute}

// WESServer is the in-memory implementation of the WES server interface.
type WESServer struct {
	mu         sync.RWMutex
	runs       map[string]*generated_wes.RunStatus
	tasks      map[string][]generated_wes.TaskLog
	requests   map[string]*generated_wes.RunRequest
	tesTaskIDs map[string]string
	nextID     int

	engines map[string]runner.Runner

	// tes is the client used to poll a runner's backend for completion. When
	// nil, runs are recorded but not dispatched/pollled.
	tes *tesclient.Client
	// poll tunes the background poll loop.
	poll PollOptions

	// pollCtx cancels all in-flight background polls (used on shutdown).
	pollCtx    context.Context
	pollCancel context.CancelFunc
}

// NewWESServer creates a new WESServer instance.
func NewWESServer() *WESServer {
	ctx, cancel := context.WithCancel(context.Background())
	return &WESServer{
		runs:       make(map[string]*generated_wes.RunStatus),
		tasks:      make(map[string][]generated_wes.TaskLog),
		requests:   make(map[string]*generated_wes.RunRequest),
		tesTaskIDs: make(map[string]string),
		engines:    make(map[string]runner.Runner),
		nextID:     1,
		poll:       defaultPoll,
		pollCtx:    ctx,
		pollCancel: cancel,
	}
}

// SetTESEndpoint configures the TES/Funnel endpoint used to poll a runner's
// task to completion. It must be called before runs are submitted. An empty
// endpoint disables dispatch.
func (s *WESServer) SetTESEndpoint(endpoint string) {
	if endpoint == "" {
		s.tes = nil
		return
	}
	s.tes = tesclient.NewClient(endpoint)
}

// Shutdown cancels any in-flight background poll loops.
func (s *WESServer) Shutdown() {
	if s.pollCancel != nil {
		s.pollCancel()
	}
}

// Ensure WESServer implements StrictServerInterface at compile time.
var _ generated_wes.StrictServerInterface = (*WESServer)(nil)

// --- helpers ---

func (s *WESServer) nextRunID() string {
	id := fmt.Sprintf("run-%d", s.nextID)
	s.nextID++
	return id
}

// --- StrictServerInterface ---

func (s *WESServer) ListRuns(ctx context.Context, req generated_wes.ListRunsRequestObject) (generated_wes.ListRunsResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	runIDs := make([]string, 0, len(s.runs))
	for runID := range s.runs {
		runIDs = append(runIDs, runID)
	}
	sort.Strings(runIDs)

	items := make([]generated_wes.RunListResponse_Runs_Item, 0, len(runIDs))
	for _, runID := range runIDs {
		run := s.runs[runID]
		var rs generated_wes.RunStatus
		if run != nil {
			rs = *run
		}
		item := generated_wes.RunListResponse_Runs_Item{}
		if err := item.FromRunStatus(rs); err != nil {
			return nil, fmt.Errorf("failed to wrap run status: %w", err)
		}
		items = append(items, item)
	}

	resp := generated_wes.ListRuns200JSONResponse{
		Runs: &items,
	}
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

	s.mu.Lock()

	runID := s.nextRunID()
	state := generated_wes.INITIALIZING
	workflowEngine := formValue(form.Value, "workflow_engine")
	workflowEngineVersion := formValue(form.Value, "workflow_engine_version")
	workflowRequest := &generated_wes.RunRequest{
		WorkflowType:        workflowType,
		WorkflowTypeVersion: workflowTypeVersion,
		WorkflowUrl:         workflowURL,
	}
	if workflowParams != nil {
		workflowRequest.WorkflowParams = &workflowParams
	}
	if tags != nil {
		workflowRequest.Tags = &tags
	}
	if engineParameters != nil {
		workflowRequest.WorkflowEngineParameters = &engineParameters
	}
	if workflowEngine != "" {
		workflowRequest.WorkflowEngine = &workflowEngine
	}
	if workflowEngineVersion != "" {
		workflowRequest.WorkflowEngineVersion = &workflowEngineVersion
	}

	run := &generated_wes.RunStatus{
		RunId: runID,
		State: &state,
	}

	s.runs[runID] = run
	s.requests[runID] = workflowRequest
	s.mu.Unlock()

	// The run is recorded and the HTTP response returns the new run id
	// immediately. A background goroutine submits the run to its runner and
	// polls the runner's backend for completion, updating the run's state.
	s.dispatch(runID, workflowRequest)

	return generated_wes.RunWorkflow200JSONResponse(generated_wes.RunId{RunId: &runID}), nil
}

// dispatch submits a run to its runner and polls the runner's backend until the
// task reaches a terminal state, updating the run's state in the table. It runs
// in a goroutine so the HTTP response returns the run id immediately.
func (s *WESServer) dispatch(runID string, req *generated_wes.RunRequest) {
	if s.tes == nil {
		// No TES endpoint configured: nothing to dispatch to.
		return
	}
	go s.runDispatch(runID, req)
}

func (s *WESServer) runDispatch(runID string, req *generated_wes.RunRequest) {
	runner := s.selectRunner(req)
	if runner == nil {
		s.setState(runID, generated_wes.SYSTEMERROR)
		return
	}

	// Submit the task to the runner's backend.
	tesTaskID, err := runner.RunTask(*req)
	if err != nil {
		s.setState(runID, generated_wes.SYSTEMERROR)
		return
	}

	// Record the backend task id and track it to completion.
	s.mu.Lock()
	s.tesTaskIDs[runID] = tesTaskID
	s.mu.Unlock()
	s.pollToTerminal(runID, tesTaskID)
}

// selectRunner picks the runner for a run by name (workflow_engine), falling back
// to the sole configured engine. Returns nil when no engine is configured.
func (s *WESServer) selectRunner(req *generated_wes.RunRequest) runner.Runner {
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

// pollToTerminal polls the TES task until it reaches a terminal state, mapping
// each observed status to the run's WES state. Exponential backoff starts at
// poll.Initial and doubles up to poll.Max. Cancellation (ctx) stops the loop.
func (s *WESServer) pollToTerminal(runID, tesTaskID string) {
	ctx := s.pollCtx
	interval := s.poll.Initial

	for {
		pollCtx, cancel := context.WithTimeout(ctx, s.poll.Max)
		status, err := s.tes.GetTask(pollCtx, tesTaskID)
		cancel()

		if err == nil {
			wesState := mapTESStatus(status.Status)
			s.setState(runID, wesState)
			if tesclient.IsTerminal(status.Status) {
				return
			}
		}

		// Either a transient poll error or we have not yet reached a terminal
		// state: back off and retry, unless the loop is cancelled.
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
			if err == nil {
				interval *= 2
				if s.poll.Max > 0 && interval > s.poll.Max {
					interval = s.poll.Max
				}
			}
		}
	}
}

// setState records a run's new state.
func (s *WESServer) setState(runID string, state generated_wes.State) {
	s.mu.Lock()
	if run, ok := s.runs[runID]; ok {
		run.State = &state
	}
	s.mu.Unlock()
}

// mapTESStatus maps a GA4GH TES task status to the equivalent WES run state.
func mapTESStatus(tes string) generated_wes.State {
	switch tes {
	case tesclient.StatusComplete:
		return generated_wes.COMPLETE
	case tesclient.StatusExecutorErr:
		return generated_wes.EXECUTORERROR
	case tesclient.StatusSystemErr:
		return generated_wes.SYSTEMERROR
	case tesclient.StatusCanceled, tesclient.StatusCanceling:
		return generated_wes.CANCELED
	case tesclient.StatusPreempted:
		return generated_wes.PREEMPTED
	case tesclient.StatusPaused:
		return generated_wes.PAUSED
	case tesclient.StatusQueued:
		return generated_wes.QUEUED
	case tesclient.StatusRunning:
		return generated_wes.RUNNING
	default:
		return generated_wes.UNKNOWN
	}
}

func (s *WESServer) GetRunLog(ctx context.Context, req generated_wes.GetRunLogRequestObject) (generated_wes.GetRunLogResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		return generated_wes.GetRunLog404JSONResponse(notFound("run not found")), nil
	}

	tasks := s.tasks[req.RunId]
	taskLogs := make([]generated_wes.RunLog_TaskLogs_Item, 0, len(tasks))
	for _, task := range tasks {
		item := generated_wes.RunLog_TaskLogs_Item{}
		if err := item.FromTaskLog(task); err != nil {
			return nil, fmt.Errorf("failed to wrap task log: %w", err)
		}
		taskLogs = append(taskLogs, item)
	}

	return generated_wes.GetRunLog200JSONResponse(generated_wes.RunLog{
		RunId:    &run.RunId,
		State:    run.State,
		Request:  s.requests[req.RunId],
		TaskLogs: &taskLogs,
	}), nil
}

func (s *WESServer) CancelRun(ctx context.Context, req generated_wes.CancelRunRequestObject) (generated_wes.CancelRunResponseObject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		return generated_wes.CancelRun404JSONResponse(notFound("run not found")), nil
	}

	state := generated_wes.CANCELING
	run.State = &state

	return generated_wes.CancelRun200JSONResponse(generated_wes.RunId{RunId: &run.RunId}), nil
}

func (s *WESServer) GetRunStatus(ctx context.Context, req generated_wes.GetRunStatusRequestObject) (generated_wes.GetRunStatusResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		return generated_wes.GetRunStatus404JSONResponse(notFound("run not found")), nil
	}

	return generated_wes.GetRunStatus200JSONResponse(*run), nil
}

func (s *WESServer) ListTasks(ctx context.Context, req generated_wes.ListTasksRequestObject) (generated_wes.ListTasksResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, ok := s.runs[req.RunId]
	if !ok {
		return generated_wes.ListTasks404JSONResponse(notFound("run not found")), nil
	}

	tasks := s.tasks[req.RunId]
	return generated_wes.ListTasks200JSONResponse(generated_wes.TaskListResponse{TaskLogs: &tasks}), nil
}

func (s *WESServer) GetTask(ctx context.Context, req generated_wes.GetTaskRequestObject) (generated_wes.GetTaskResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, ok := s.runs[req.RunId]
	if !ok {
		return generated_wes.GetTask404JSONResponse(notFound("run not found")), nil
	}

	for _, task := range s.tasks[req.RunId] {
		if task.Id == req.TaskId || task.Name == req.TaskId {
			return generated_wes.GetTask200JSONResponse(task), nil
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

func notFound(message string) generated_wes.ErrorResponse {
	statusCode := int32(404)
	return generated_wes.ErrorResponse{Msg: &message, StatusCode: &statusCode}
}

func runWorkflowBadRequest(message string) generated_wes.RunWorkflow400JSONResponse {
	statusCode := int32(400)
	return generated_wes.RunWorkflow400JSONResponse(generated_wes.ErrorResponse{Msg: &message, StatusCode: &statusCode})
}

func ptrStrings(values []string) *[]string { return &values }
