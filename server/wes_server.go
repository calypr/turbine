package server

// Package wes implements the workflow execution service (WES) API handlers.

import (
	"context"
	"fmt"
	"sync"

	generated_wes "github.com/calypr/turbine/apigen/server/wes"
)

// WESServer is the in-memory implementation of the WES server interface.
type WESServer struct {
	mu     sync.RWMutex
	runs   map[string]*generated_wes.RunStatus
	tasks  map[string][]*generated_wes.TaskLog
	nextID int
}

// NewWESServer creates a new WESServer instance.
func NewWESServer() *WESServer {
	return &WESServer{
		runs:   make(map[string]*generated_wes.RunStatus),
		tasks:  make(map[string][]*generated_wes.TaskLog),
		nextID: 1,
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

	items := make([]generated_wes.RunListResponse_Runs_Item, 0, len(s.runs))
	for _, run := range s.runs {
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
	s.mu.Lock()
	defer s.mu.Unlock()

	runID := s.nextRunID()

	run := &generated_wes.RunStatus{
		RunId:               &runID,
		State:               generated_wes.INITIALIZING,
		WorkflowEngine:      req.Body.WorkflowEngine,
		WorkflowUrl:         req.Body.WorkflowUrl,
		WorkflowType:        req.Body.WorkflowType,
		WorkflowTypeVersion: req.Body.WorkflowTypeVersion,
	}

	s.runs[runID] = run

	resp := generated_wes.RunWorkflow200JSONResponse{
		RunId: &generated_wes.RunId{RunId: &runID},
	}
	return resp, nil
}

func (s *WESServer) GetRunLog(ctx context.Context, req generated_wes.GetRunLogRequestObject) (generated_wes.GetRunLogResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		errMsg := "run not found"
		return generated_wes.GetRunLog404JSONResponse{ErrorResponse: generated_wes.ErrorResponse{Msg: &errMsg}}, nil
	}

	log := generated_wes.GetRunLog200JSONResponse{
		RunLog: &generated_wes.RunLog{
			RunId:    run.RunId,
			State:    run.State,
			TaskLogs: run.TaskLogs,
		},
	}
	return log, nil
}

func (s *WESServer) CancelRun(ctx context.Context, req generated_wes.CancelRunRequestObject) (generated_wes.CancelRunResponseObject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		errMsg := "run not found"
		return generated_wes.CancelRun404JSONResponse{ErrorResponse: generated_wes.ErrorResponse{Msg: &errMsg}}, nil
	}

	run.State = generated_wes.CANCELING

	resp := generated_wes.CancelRun200JSONResponse{
		RunId: &generated_wes.RunId{RunId: run.RunId},
	}
	return resp, nil
}

func (s *WESServer) GetRunStatus(ctx context.Context, req generated_wes.GetRunStatusRequestObject) (generated_wes.GetRunStatusResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		errMsg := "run not found"
		return generated_wes.GetRunStatus404JSONResponse{ErrorResponse: generated_wes.ErrorResponse{Msg: &errMsg}}, nil
	}

	resp := generated_wes.GetRunStatus200JSONResponse{
		RunStatus: run,
	}
	return resp, nil
}

func (s *WESServer) ListTasks(ctx context.Context, req generated_wes.ListTasksRequestObject) (generated_wes.ListTasksResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		errMsg := "run not found"
		return generated_wes.ListTasks404JSONResponse{ErrorResponse: generated_wes.ErrorResponse{Msg: &errMsg}}, nil
	}

	tasks := run.TaskLogs
	resp := generated_wes.ListTasks200JSONResponse{
		Tasks: &tasks,
	}
	return resp, nil
}

func (s *WESServer) GetTask(ctx context.Context, req generated_wes.GetTaskRequestObject) (generated_wes.GetTaskResponseObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	run, ok := s.runs[req.RunId]
	if !ok {
		errMsg := "run not found"
		return generated_wes.GetTask404JSONResponse{ErrorResponse: generated_wes.ErrorResponse{Msg: &errMsg}}, nil
	}

	for _, task := range *run.TaskLogs {
		if task.Name != nil && *task.Name == req.TaskId {
			resp := generated_wes.GetTask200JSONResponse{
				TaskLog: task,
			}
			return resp, nil
		}
	}

	errMsg := "task not found"
	return generated_wes.GetTask404JSONResponse{ErrorResponse: generated_wes.ErrorResponse{Msg: &errMsg}}, nil
}

func (s *WESServer) GetServiceInfo(ctx context.Context, req generated_wes.GetServiceInfoRequestObject) (generated_wes.GetServiceInfoResponseObject, error) {
	info := generated_wes.GetServiceInfo200JSONResponse{
		ServiceInfo: &generated_wes.ServiceInfo{
			SdkFormats: &[]generated_wes.WorkflowExecutionSdkFormat{
				generated_wes.CWL,
				generated_wes.WDL,
			},
			SchemaVersion: ptrStr("1.1.0"),
			WorkflowEngineVersions: &[]generated_wes.DefaultWorkflowEngineParameter{
				{
					Name:         ptrStr("cromwell"),
					Type:         ptrStr("string"),
					DefaultValue: ptrStr("latest"),
				},
			},
			WorkflowLimits: &generated_wes.WorkflowLimits{
				MaxConcurrentRuns: ptrInt64(10),
			},
		},
	}
	return info, nil
}

// --- ptr helpers ---

func ptrStr(s string) *string { return &s }
func ptrInt64(i int64) *int64 { return &i }
func ptrBool(b bool) *bool    { return &b }
