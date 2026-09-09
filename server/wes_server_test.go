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

	client_wes "github.com/calypr/turbine/apigen/client/wes"
	generated_wes "github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/internal/tesclient"
	"github.com/calypr/turbine/internal/wesclient"
)

func TestGeneratedWESRoutesCreateAndReadRun(t *testing.T) {
	t.Parallel()

	server := NewWESServer()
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

	server := NewWESServer()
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

	server := NewWESServer()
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

	server := NewWESServer()
	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	client, err := wesclient.NewClient(ts.URL)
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
	defer createResp.Body.Close()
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
	defer listResp.Body.Close()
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

	cfg := config.Config{Engines: map[string]config.EngineConfig{
		"nextflow": {Version: "24.10"},
		"galaxy":   {}, // no version -> should default to "latest"
	}}

	server := NewWESServer()
	server.SetupRunners(cfg)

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
		_, _ = w.Write([]byte(fmt.Sprintf(`{"id":"tes-task-1","status":%q}`, status)))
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
		TesServer: tes.URL,
		Engines: map[string]config.EngineConfig{
			"nextflow": {Nextflow: &config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}},
		},
	}

	server := NewWESServer()
	server.SetupRunners(cfg)
	server.SetTESEndpoint(cfg.TesServer)
	// Shrink the poll interval so the test is fast.
	server.poll = PollOptions{Initial: time.Millisecond, Max: 10 * time.Millisecond}

	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	runID := createRun(t, handler)

	// Wait for the background poller to move the run to COMPLETE.
	deadline := time.Now().Add(2 * time.Second)
	for {
		srv, ok := server.runs[runID]
		if ok && srv.State != nil && *srv.State == generated_wes.COMPLETE {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %q did not reach COMPLETE", runID)
		}
		time.Sleep(time.Millisecond)
	}

	// The TES task id should have been tracked.
	if server.tesTaskIDs[runID] == "" {
		t.Fatalf("run %q has no tracked TES task id", runID)
	}
}

// TestDispatchSkippedWithoutTESEndpoint confirms that runs are recorded (but not
// dispatched) when no TES endpoint is configured, so the status handler stays
// happy.
func TestDispatchSkippedWithoutTESEndpoint(t *testing.T) {
	server := NewWESServer()
	server.SetupRunners(config.Config{Engines: map[string]config.EngineConfig{
		"nextflow": {Nextflow: &config.NextflowConfig{Image: "img:latest"}},
	}})
	// No TES endpoint set; s.tes is nil.

	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)
	runID := createRun(t, handler)

	// The run should exist and remain in INITIALIZING (never polled to a
	// terminal state).
	srv, ok := server.runs[runID]
	if !ok {
		t.Fatalf("run %q not recorded", runID)
	}
	if srv.State == nil || *srv.State != generated_wes.INITIALIZING {
		t.Fatalf("state = %v, want INITIALIZING", srv.State)
	}
}

func TestMapTESStatus(t *testing.T) {
	cases := map[string]generated_wes.State{
		tesclient.StatusComplete:    generated_wes.COMPLETE,
		tesclient.StatusExecutorErr: generated_wes.EXECUTORERROR,
		tesclient.StatusSystemErr:   generated_wes.SYSTEMERROR,
		tesclient.StatusCanceled:    generated_wes.CANCELED,
		tesclient.StatusCanceling:   generated_wes.CANCELED,
		tesclient.StatusPreempted:   generated_wes.PREEMPTED,
		tesclient.StatusPaused:      generated_wes.PAUSED,
		tesclient.StatusQueued:      generated_wes.QUEUED,
		tesclient.StatusRunning:     generated_wes.RUNNING,
		"something-else":            generated_wes.UNKNOWN,
	}
	for tes, want := range cases {
		if got := mapTESStatus(tes); got != want {
			t.Errorf("mapTESStatus(%q) = %v, want %v", tes, got, want)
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
