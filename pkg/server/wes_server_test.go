package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	client_wes "github.com/calypr/turbine/pkg/client/generated/wes"
	"github.com/calypr/turbine/pkg/client/tes"
	"github.com/calypr/turbine/pkg/client/wes"
	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/runner"
	generated_wes "github.com/calypr/turbine/pkg/server/generated/wes"
	"github.com/calypr/turbine/pkg/storage"
	"github.com/calypr/turbine/pkg/storage/memory"
)

// newTestServer builds a WESServer backed by a fresh in-memory database.
func newTestServer() (*WESServer, storage.Database) {
	db := memory.New()
	if err := db.Connect(); err != nil {
		panic(err)
	}
	return NewWESServer(db), db
}

func TestGeneratedWESRoutesCreateAndReadRun(t *testing.T) {
	t.Parallel()

	server, _ := newTestServer()
	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	for name, value := range map[string]string{
		"workflow_type":         "CWL",
		"workflow_type_version": "v1.2",
		"workflow_url":          "https://example.test/workflow.cwl",
	} {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatalf("write multipart field: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	create := httptest.NewRequest(http.MethodPost, "/ga4gh/wes/v1/runs", body)
	create.Header.Set("Content-Type", writer.FormDataContentType())
	createResponse := httptest.NewRecorder()
	handler.ServeHTTP(createResponse, create)
	if createResponse.Code != http.StatusOK {
		t.Fatalf("create status = %d, want %d: %s", createResponse.Code, http.StatusOK, createResponse.Body.String())
	}

	var runID struct {
		RunID string `json:"run_id"`
	}
	if err := json.NewDecoder(createResponse.Body).Decode(&runID); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if runID.RunID == "" {
		t.Fatal("create response did not include run_id")
	}

	status := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID.RunID+"/status", nil)
	statusResponse := httptest.NewRecorder()
	handler.ServeHTTP(statusResponse, status)
	if statusResponse.Code != http.StatusOK {
		t.Fatalf("status status = %d, want %d: %s", statusResponse.Code, http.StatusOK, statusResponse.Body.String())
	}
}

func TestRunLifecycleCancelLogTasks(t *testing.T) {
	t.Parallel()

	server, _ := newTestServer()
	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	runID := createRun(t, handler)

	// GetRunLog
	logReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID, nil)
	logResp := httptest.NewRecorder()
	handler.ServeHTTP(logResp, logReq)
	if logResp.Code != http.StatusOK {
		t.Fatalf("get log status = %d, want %d: %s", logResp.Code, http.StatusOK, logResp.Body.String())
	}

	// ListTasks
	tasksReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID+"/tasks", nil)
	tasksResp := httptest.NewRecorder()
	handler.ServeHTTP(tasksResp, tasksReq)
	if tasksResp.Code != http.StatusOK {
		t.Fatalf("list tasks status = %d, want %d: %s", tasksResp.Code, http.StatusOK, tasksResp.Body.String())
	}

	// GetTask (unknown task id -> 404)
	taskReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID+"/tasks/nope", nil)
	taskResp := httptest.NewRecorder()
	handler.ServeHTTP(taskResp, taskReq)
	if taskResp.Code != http.StatusNotFound {
		t.Fatalf("get task status = %d, want %d: %s", taskResp.Code, http.StatusNotFound, taskResp.Body.String())
	}

	// Cancel
	cancelReq := httptest.NewRequest(http.MethodPost, "/ga4gh/wes/v1/runs/"+runID+"/cancel", nil)
	cancelResp := httptest.NewRecorder()
	handler.ServeHTTP(cancelResp, cancelReq)
	if cancelResp.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, want %d: %s", cancelResp.Code, http.StatusOK, cancelResp.Body.String())
	}

	// Status should now report CANCELING
	statusReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID+"/status", nil)
	statusResp := httptest.NewRecorder()
	handler.ServeHTTP(statusResp, statusReq)
	if statusResp.Code != http.StatusOK {
		t.Fatalf("status status = %d, want %d: %s", statusResp.Code, http.StatusOK, statusResp.Body.String())
	}
	var state struct {
		State string `json:"state"`
	}
	if err := json.NewDecoder(statusResp.Body).Decode(&state); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if state.State != "CANCELING" {
		t.Fatalf("state = %q, want CANCELING", state.State)
	}

	// Cancel of an unknown run -> 404
	badCancel := httptest.NewRequest(http.MethodPost, "/ga4gh/wes/v1/runs/missing/cancel", nil)
	badCancelResp := httptest.NewRecorder()
	handler.ServeHTTP(badCancelResp, badCancel)
	if badCancelResp.Code != http.StatusNotFound {
		t.Fatalf("cancel unknown status = %d, want %d", badCancelResp.Code, http.StatusNotFound)
	}
}

func TestListRunsReflectsCreatedRuns(t *testing.T) {
	t.Parallel()

	server, _ := newTestServer()
	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	createRun(t, handler)
	createRun(t, handler)

	listReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs", nil)
	listResp := httptest.NewRecorder()
	handler.ServeHTTP(listResp, listReq)
	if listResp.Code != http.StatusOK {
		t.Fatalf("list status = %d, want %d: %s", listResp.Code, http.StatusOK, listResp.Body.String())
	}

	var list struct {
		Runs []struct {
			RunID string `json:"run_id"`
		} `json:"runs"`
	}
	if err := json.NewDecoder(listResp.Body).Decode(&list); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(list.Runs) != 2 {
		t.Fatalf("list returned %d runs, want 2", len(list.Runs))
	}
}

func createRun(t *testing.T, handler http.Handler) string {
	t.Helper()

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	for name, value := range map[string]string{
		"workflow_type":         "CWL",
		"workflow_type_version": "v1.2",
		"workflow_url":          "https://example.test/workflow.cwl",
	} {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatalf("write multipart field: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	create := httptest.NewRequest(http.MethodPost, "/ga4gh/wes/v1/runs", body)
	create.Header.Set("Content-Type", writer.FormDataContentType())
	createResponse := httptest.NewRecorder()
	handler.ServeHTTP(createResponse, create)
	if createResponse.Code != http.StatusOK {
		t.Fatalf("create status = %d, want %d: %s", createResponse.Code, http.StatusOK, createResponse.Body.String())
	}

	var runID struct {
		RunID string `json:"run_id"`
	}
	if err := json.NewDecoder(createResponse.Body).Decode(&runID); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if runID.RunID == "" {
		t.Fatal("create response did not include run_id")
	}
	return runID.RunID
}

func TestClientRoundTripSubmitAndList(t *testing.T) {
	t.Parallel()

	server, _ := newTestServer()
	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	client, err := wes.NewClient(ts.URL)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	buf := &bytes.Buffer{}
	writer := multipart.NewWriter(buf)
	for name, value := range map[string]string{
		"workflow_type":         "CWL",
		"workflow_type_version": "v1.2",
		"workflow_url":          "https://example.test/workflow.cwl",
	} {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatalf("write multipart field: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	createResp, err := client.RunWorkflowWithBody(context.Background(), writer.FormDataContentType(), buf)
	if err != nil {
		t.Fatalf("run workflow: %v", err)
	}
	defer func() { _ = createResp.Body.Close() }()
	if createResp.StatusCode != http.StatusOK {
		t.Fatalf("create status = %d, want %d", createResp.StatusCode, http.StatusOK)
	}
	var created client_wes.RunId
	if err := json.NewDecoder(createResp.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if created.RunId == nil || *created.RunId == "" {
		t.Fatal("create response did not include run_id")
	}

	listResp, err := client.ListRuns(context.Background(), nil)
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	defer func() { _ = listResp.Body.Close() }()
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d, want %d", listResp.StatusCode, http.StatusOK)
	}
	var list client_wes.RunListResponse
	if err := json.NewDecoder(listResp.Body).Decode(&list); err != nil {
		t.Fatalf("decode list response: %v", err)
	}
	if list.Runs == nil || len(*list.Runs) != 1 {
		t.Fatalf("list returned %v runs, want 1", list.Runs)
	}
}

func TestServiceInfoReflectsConfiguredEngines(t *testing.T) {
	t.Parallel()

	cfg := config.Config{
		Tes: config.TesConfig{Endpoint: "http://tes.example"},
		Engines: map[string]config.EngineConfig{
			"nextflow": {Version: "24.10", Nextflow: &config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}},
			"galaxy":   {Galaxy: &config.GalaxyConfig{}}, // no version -> should default to "latest"
		},
	}

	server, _ := newTestServer()
	if err := server.SetupRunners(cfg); err != nil {
		t.Fatal(err)
	}

	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	infoReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/service-info", nil)
	infoResp := httptest.NewRecorder()
	handler.ServeHTTP(infoResp, infoReq)
	if infoResp.Code != http.StatusOK {
		t.Fatalf("service-info status = %d, want %d: %s", infoResp.Code, http.StatusOK, infoResp.Body.String())
	}

	var out client_wes.ServiceInfo
	if err := json.NewDecoder(infoResp.Body).Decode(&out); err != nil {
		t.Fatalf("decode service-info: %v", err)
	}

	if got := engineVersions(out.WorkflowEngineVersions, "nextflow"); !contains(got, "24.10") {
		t.Fatalf("nextflow versions = %v, want to contain 24.10", got)
	}
	if got := engineVersions(out.WorkflowEngineVersions, "galaxy"); !contains(got, "latest") {
		t.Fatalf("galaxy versions = %v, want to contain latest", got)
	}
	if _, ok := out.WorkflowEngineVersions["cromwell"]; ok {
		t.Fatal("service-info still reports cromwell, want only configured engines")
	}
}

// fakeTES returns a GA4GH TES test server that reports the given status for any
// task id.
func fakeTES(status string) *httptest.Server {
	handle := func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"tes-task-1"}`))
			return
		}
		_, _ = w.Write(fmt.Appendf(nil, `{"id":"tes-task-1","state":%q}`, status))
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ga4gh/tes/v1/tasks", handle)
	mux.HandleFunc("/ga4gh/tes/v1/tasks/", handle)
	return httptest.NewServer(mux)
}

// TestDispatchPollsRunnerToComplete exercises the WES->TES bridge end to end:
// a run submitted via HTTP is dispatched to a Nextflow runner, which submits a
// task to a fake TES server, and the background poller transitions the run to
// COMPLETE.
func TestDispatchPollsRunnerToComplete(t *testing.T) {
	tes := fakeTES("COMPLETE")
	defer tes.Close()

	cfg := config.Config{
		Tes: config.TesConfig{Endpoint: tes.URL},
		Engines: map[string]config.EngineConfig{
			"nextflow": {Nextflow: &config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}},
		},
	}

	server, db := newTestServer()
	if err := server.SetupRunners(cfg); err != nil {
		t.Fatal(err)
	}
	// Shrink the poll interval so the test is fast.
	server.SetPoll(PollOptions{Initial: time.Millisecond, Max: 10 * time.Millisecond})
	server.StartWatcher()
	defer server.StopWatcher()

	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	runID := createRun(t, handler)

	// Wait for the background watcher to submit the run and move it to
	// COMPLETE.
	deadline := time.Now().Add(2 * time.Second)
	for {
		rec, err := db.GetRun(runID)
		if err == nil && rec.State == generated_wes.COMPLETE {
			break
		}
		if time.Now().After(deadline) {
			rec, _ := db.GetRun(runID)
			t.Fatalf("run %q did not reach COMPLETE (state=%v, backendID=%q)", runID, rec.State, rec.BackendID)
		}
		time.Sleep(time.Millisecond)
	}

	// The TES task id should have been tracked in the database.
	rec, err := db.GetRun(runID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if rec.BackendID == "" {
		t.Fatalf("run %q has no tracked TES task id", runID)
	}
}

// fakeRunner is a runnerIface for exercising the watcher without a real engine.
type fakeRunner struct {
	backendID  string
	status     generated_wes.State
	runTaskErr error
}

func (f *fakeRunner) Setup() error        { return nil }
func (f *fakeRunner) Version() string     { return "test" }
func (f *fakeRunner) SetVersion(v string) {}
func (f *fakeRunner) RunTask(task generated_wes.RunRequest) (string, error) {
	if f.runTaskErr != nil {
		return "", f.runTaskErr
	}
	return f.backendID, nil
}
func (f *fakeRunner) Status(backendID string) (generated_wes.State, error) {
	return f.status, nil
}
func (f *fakeRunner) Logs(backendID string, runID string) (generated_wes.Log, []generated_wes.TaskLog, error) {
	// Return a minimal log so tests can assert the watcher captured it.
	name := "fake-workflow"
	stdout := "s3://fake/runs/" + runID + "/stdout.log"
	stderr := "s3://fake/runs/" + runID + "/stderr.log"
	exitCode := int32(0)
	log := generated_wes.Log{Name: &name, Stdout: &stdout, Stderr: &stderr, ExitCode: &exitCode}
	tasks := []generated_wes.TaskLog{{Id: "nested-1", Name: "STEP", Stdout: &stdout}}
	return log, tasks, nil
}

// registerFakeEngine adds a fake runner under a given engine name for a watcher
// test.
func registerFakeEngine(server *WESServer, name string, r runner.Runner) {
	server.mu.Lock()
	server.engines[name] = r
	server.mu.Unlock()
}

// TestWatcherSubmitsAndPolls confirms the watcher submits a run to its engine
// and then polls it to a terminal state, recording both in the database.
func TestWatcherSubmitsAndPolls(t *testing.T) {
	t.Parallel()
	server, db := newTestServer()
	registerFakeEngine(server, "eng", &fakeRunner{backendID: "backend-1", status: generated_wes.COMPLETE})

	w := NewWatcher(server)

	engine := "eng"
	runID, err := db.AddRun(generated_wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.2",
		WorkflowUrl:         "https://example.test/w.cwl",
		WorkflowEngine:      &engine,
	}, "eng")
	if err != nil {
		t.Fatalf("add run: %v", err)
	}

	// First tick submits (no backend id) and records the backend id.
	w.tick()
	rec, err := db.GetRun(runID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if rec.BackendID != "backend-1" {
		t.Fatalf("backendID = %q, want backend-1", rec.BackendID)
	}
	if rec.State != generated_wes.INITIALIZING {
		t.Fatalf("state = %v, want INITIALIZING after submit", rec.State)
	}

	// Second tick polls the status and records the terminal state.
	w.tick()
	rec, err = db.GetRun(runID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if rec.State != generated_wes.COMPLETE {
		t.Fatalf("state = %v, want COMPLETE", rec.State)
	}

	// The watcher should have captured the log from the fake runner.
	if rec.RunLog.Stdout == nil {
		t.Errorf("RunLog.Stdout is nil, want the fake log's stdout URL")
	}
	if len(rec.TaskLogs) != 1 || rec.TaskLogs[0].Id != "nested-1" {
		t.Errorf("TaskLogs = %+v, want 1 entry with id nested-1", rec.TaskLogs)
	}
}

// TestGetRunLogServesCapturedLogs drives a run to COMPLETE through the fake
// engine (which returns a known log + one nested task) and confirms the WES
// GetRunLog / ListTasks / GetTask endpoints all serve that log data.
func TestGetRunLogServesCapturedLogs(t *testing.T) {
	t.Parallel()
	server, db := newTestServer()
	registerFakeEngine(server, "eng", &fakeRunner{backendID: "backend-1", status: generated_wes.COMPLETE})
	w := NewWatcher(server)

	engine := "eng"
	runID, err := db.AddRun(generated_wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.2",
		WorkflowUrl:         "https://example.test/w.cwl",
		WorkflowEngine:      &engine,
	}, "eng")
	if err != nil {
		t.Fatalf("add run: %v", err)
	}
	w.tick() // submit -> records backend id
	w.tick() // poll -> COMPLETE + capture logs

	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	// --- GetRunLog: run_log populated, task_logs non-empty ---
	logResp := httptest.NewRecorder()
	logReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID, nil)
	handler.ServeHTTP(logResp, logReq)
	if logResp.Code != http.StatusOK {
		t.Fatalf("GetRunLog status = %d, want 200: %s", logResp.Code, logResp.Body.String())
	}
	var runLog struct {
		RunID  string `json:"run_id"`
		State  string `json:"state"`
		RunLog *struct {
			Name     *string `json:"name"`
			Stdout   *string `json:"stdout"`
			Stderr   *string `json:"stderr"`
			ExitCode *int32  `json:"exit_code"`
		} `json:"run_log"`
		TaskLogs []map[string]any `json:"task_logs"`
	}
	if err := json.NewDecoder(logResp.Body).Decode(&runLog); err != nil {
		t.Fatalf("decode GetRunLog: %v", err)
	}
	if runLog.State != "COMPLETE" {
		t.Errorf("state = %q, want COMPLETE", runLog.State)
	}
	if runLog.RunLog == nil {
		t.Fatalf("run_log is null, want a populated log: %s", logResp.Body.String())
	}
	if runLog.RunLog.Stdout == nil || *runLog.RunLog.Stdout != "s3://fake/runs/"+runID+"/stdout.log" {
		t.Errorf("run_log.stdout = %v, want the fake s3:// URL", runLog.RunLog.Stdout)
	}
	if runLog.RunLog.ExitCode == nil || *runLog.RunLog.ExitCode != 0 {
		t.Errorf("run_log.exit_code = %v, want 0", runLog.RunLog.ExitCode)
	}
	if len(runLog.TaskLogs) != 1 {
		t.Fatalf("task_logs = %v, want 1 entry", runLog.TaskLogs)
	}

	// --- ListTasks: returns the nested task ---
	tasksResp := httptest.NewRecorder()
	tasksReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID+"/tasks", nil)
	handler.ServeHTTP(tasksResp, tasksReq)
	if tasksResp.Code != http.StatusOK {
		t.Fatalf("ListTasks status = %d, want 200: %s", tasksResp.Code, tasksResp.Body.String())
	}
	var tasksOut struct {
		TaskLogs []map[string]any `json:"task_logs"`
	}
	if err := json.NewDecoder(tasksResp.Body).Decode(&tasksOut); err != nil {
		t.Fatalf("decode ListTasks: %v", err)
	}
	if len(tasksOut.TaskLogs) != 1 {
		t.Fatalf("ListTasks = %v, want 1 task", tasksOut.TaskLogs)
	}
	if id, _ := tasksOut.TaskLogs[0]["id"].(string); id != "nested-1" {
		t.Errorf("ListTasks[0].id = %v, want nested-1", tasksOut.TaskLogs[0]["id"])
	}

	// --- GetTask: returns the known task; unknown -> 404 ---
	taskResp := httptest.NewRecorder()
	taskReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID+"/tasks/nested-1", nil)
	handler.ServeHTTP(taskResp, taskReq)
	if taskResp.Code != http.StatusOK {
		t.Fatalf("GetTask status = %d, want 200: %s", taskResp.Code, taskResp.Body.String())
	}
	var taskOut map[string]any
	if err := json.NewDecoder(taskResp.Body).Decode(&taskOut); err != nil {
		t.Fatalf("decode GetTask: %v", err)
	}
	if taskOut["id"] != "nested-1" {
		t.Errorf("GetTask id = %v, want nested-1", taskOut["id"])
	}

	missingResp := httptest.NewRecorder()
	missingReq := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID+"/tasks/nope", nil)
	handler.ServeHTTP(missingResp, missingReq)
	if missingResp.Code != http.StatusNotFound {
		t.Fatalf("GetTask(unknown) status = %d, want 404", missingResp.Code)
	}
}

// TestWatcherFinalizesCanceling confirms a CANCELING run is finalized to
// CANCELED by the watcher, regardless of whether a backend id exists.
func TestWatcherFinalizesCanceling(t *testing.T) {
	t.Parallel()
	server, db := newTestServer()

	engine := "eng"
	runID, err := db.AddRun(generated_wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.2",
		WorkflowUrl:         "https://example.test/w.cwl",
		WorkflowEngine:      &engine,
	}, "eng")
	if err != nil {
		t.Fatalf("add run: %v", err)
	}
	if err := db.UpdateRunState(runID, generated_wes.CANCELING); err != nil {
		t.Fatalf("set canceling: %v", err)
	}

	w := NewWatcher(server)
	w.tick()

	rec, err := db.GetRun(runID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if rec.State != generated_wes.CANCELED {
		t.Fatalf("state = %v, want CANCELED", rec.State)
	}
}

// TestWatcherUnresolvableEngineBecomesSystemError confirms a run that cannot be
// resolved to an engine is finalized to SYSTEMERROR.
func TestWatcherUnresolvableEngineBecomesSystemError(t *testing.T) {
	t.Parallel()
	server, db := newTestServer()

	engine := "no-such-engine"
	runID, err := db.AddRun(generated_wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.2",
		WorkflowUrl:         "https://example.test/w.cwl",
		WorkflowEngine:      &engine,
	}, "no-such-engine")
	if err != nil {
		t.Fatalf("add run: %v", err)
	}

	w := NewWatcher(server)
	w.tick()

	rec, err := db.GetRun(runID)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	if rec.State != generated_wes.SYSTEMERROR {
		t.Fatalf("state = %v, want SYSTEMERROR", rec.State)
	}
}

func TestMapTESStatus(t *testing.T) {
	cases := map[string]generated_wes.State{
		tes.StatusComplete:    generated_wes.COMPLETE,
		tes.StatusExecutorErr: generated_wes.EXECUTORERROR,
		tes.StatusSystemErr:   generated_wes.SYSTEMERROR,
		tes.StatusCanceled:    generated_wes.CANCELED,
		tes.StatusCanceling:   generated_wes.CANCELED,
		tes.StatusPreempted:   generated_wes.PREEMPTED,
		tes.StatusPaused:      generated_wes.PAUSED,
		tes.StatusQueued:      generated_wes.QUEUED,
		tes.StatusRunning:     generated_wes.RUNNING,
		"something-else":      generated_wes.UNKNOWN,
	}
	for tes, want := range cases {
		if got := runner.MapTESStatus(tes); got != want {
			t.Errorf("MapTESStatus(%q) = %v, want %v", tes, got, want)
		}
	}
}

func engineVersions(versions map[string]client_wes.WorkflowEngineVersion, engine string) []string {
	v, ok := versions[engine]
	if !ok || v.WorkflowEngineVersion == nil {
		return nil
	}
	return *v.WorkflowEngineVersion
}

func contains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

type dispatchRecoveryRunner struct {
	fakeRunner
	token       string
	submissions int
}

func (r *dispatchRecoveryRunner) RunTask(req generated_wes.RunRequest) (string, error) {
	r.submissions++
	r.token = (*req.Tags)[runner.DispatchTokenTag]
	return r.backendID, r.runTaskErr
}

func (r *dispatchRecoveryRunner) LookupDispatch(token string) (string, error) {
	if token != "" && token == r.token {
		return r.backendID, nil
	}
	return "", nil
}

type failingBackendIDWrite struct {
	storage.Database
}

func (d failingBackendIDWrite) SetBackendID(string, string) error {
	return fmt.Errorf("database write failed")
}

func TestWatcherRecoversDispatchAfterRestart(t *testing.T) {
	for _, test := range []struct {
		name        string
		submitError error
	}{
		{name: "unrecorded backend ID"},
		{name: "lost TES response", submitError: fmt.Errorf("TES connection dropped")},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, db := newTestServer()
			r := &dispatchRecoveryRunner{fakeRunner: fakeRunner{
				backendID: "tes-task-1", status: generated_wes.COMPLETE, runTaskErr: test.submitError,
			}}
			registerFakeEngine(server, "eng", r)
			id, err := db.AddRun(generated_wes.RunRequest{WorkflowUrl: "wf.nf"}, "eng")
			if err != nil {
				t.Fatal(err)
			}
			server.db = failingBackendIDWrite{db}
			watcher := NewWatcher(server)
			defer watcher.Stop()
			watcher.tick()
			pending, err := db.GetRun(id)
			if err != nil || pending.DispatchToken == "" || pending.BackendID != "" {
				t.Fatalf("expected a persisted claim with no backend ID, got %+v, %v", pending, err)
			}

			server.db = db
			restarted := NewWatcher(server)
			defer restarted.Stop()
			restarted.tick()
			restarted.tick()
			rec, err := db.GetRun(id)
			if err != nil || rec.BackendID != "tes-task-1" || rec.State != generated_wes.COMPLETE || r.submissions != 1 {
				t.Fatalf("expected one recovered submission and a completed run, got %+v, %v, submissions=%d", rec, err, r.submissions)
			}
		})
	}
}

type unavailableRunStore struct {
	storage.Database
}

func (unavailableRunStore) GetRun(string) (storage.RunRecord, error) {
	return storage.RunRecord{}, fmt.Errorf("connection refused")
}

func TestGetRunStatusDistinguishesMissingRunAndUnavailableDatabase(t *testing.T) {
	server, db := newTestServer()
	req := generated_wes.GetRunStatusRequestObject{RunId: "run-1"}
	result, err := server.GetRunStatus(t.Context(), req)
	if _, ok := result.(generated_wes.GetRunStatus404JSONResponse); !ok || err != nil {
		t.Fatalf("unknown run: got %T, %v", result, err)
	}
	server.db = unavailableRunStore{db}
	result, err = server.GetRunStatus(t.Context(), req)
	if _, ok := result.(generated_wes.GetRunStatus500JSONResponse); !ok || err != nil {
		t.Fatalf("unavailable database: got %T, %v", result, err)
	}
}
