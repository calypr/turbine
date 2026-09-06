package server

// Package wes implements the workflow execution service (WES) API handlers.

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	generated_wes "github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/runner"
)

// WESServer is the in-memory implementation of the WES server interface.
type WESServer struct {
	mu       sync.RWMutex
	runs     map[string]*generated_wes.RunStatus
	tasks    map[string][]generated_wes.TaskLog
	requests map[string]*generated_wes.RunRequest
	nextID   int

	engines map[string]runner.Runner
}

// NewWESServer creates a new WESServer instance.
func NewWESServer() *WESServer {
	return &WESServer{
		runs:     make(map[string]*generated_wes.RunStatus),
		tasks:    make(map[string][]generated_wes.TaskLog),
		requests: make(map[string]*generated_wes.RunRequest),
		engines:  make(map[string]runner.Runner),
		nextID:   1,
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
	defer s.mu.Unlock()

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

	return generated_wes.RunWorkflow200JSONResponse(generated_wes.RunId{RunId: &runID}), nil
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
