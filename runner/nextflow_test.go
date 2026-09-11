package runner

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

// captureTask is a fake TES server that records the last submitted task JSON.
func captureTask() (*httptest.Server, *map[string]any) {
	var last map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("/ga4gh/tes/v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var task map[string]any
			_ = json.NewDecoder(r.Body).Decode(&task)
			last = task
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "task-42"})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "task-42", "status": "RUNNING"})
	})
	ts := httptest.NewServer(mux)
	return ts, &last
}

func TestNextflowRunTaskBuildsExpectedTESTask(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	params := map[string]interface{}{"input": "samples.csv"}
	req := wes.RunRequest{
		WorkflowType:          "Nextflow",
		WorkflowTypeVersion:   "24.10",
		WorkflowUrl:           "https://github.com/org/pipeline",
		WorkflowEngineVersion: ptr("v1.0.0"),
		WorkflowParams:        &params,
	}

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, ts.URL)
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	id, err := r.RunTask(req)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if id != "task-42" {
		t.Fatalf("RunTask id = %q, want task-42", id)
	}

	// Inspect the submitted task.
	execs, _ := (*last)["executors"].([]any)
	if len(execs) != 1 {
		t.Fatalf("expected 1 executor, got %d", len(execs))
	}
	exec := execs[0].(map[string]any)
	if exec["image"] != "quay.io/calypr/turbine-nextflow:local" {
		t.Errorf("executor image = %v", exec["image"])
	}
	env, _ := exec["env"].(map[string]any)
	if env["TES_ENDPOINT"] != ts.URL {
		t.Errorf("env TES_ENDPOINT = %v, want %q", env["TES_ENDPOINT"], ts.URL)
	}
	if env["WORKFLOW_URL"] != "https://github.com/org/pipeline" {
		t.Errorf("env WORKFLOW_URL = %v", env["WORKFLOW_URL"])
	}
	if env["WORKFLOW_REVISION"] != "v1.0.0" {
		t.Errorf("env WORKFLOW_REVISION = %v", env["WORKFLOW_REVISION"])
	}
	if _, ok := env["WORKFLOW_PARAMS"]; !ok {
		t.Errorf("env missing WORKFLOW_PARAMS")
	}
	if _, ok := env["NXF_WORK"]; !ok {
		t.Errorf("env missing NXF_WORK")
	}
}

func TestNextflowSetupRequiresImageAndEndpoint(t *testing.T) {
	r := NewNextflowRunner(config.NextflowConfig{}, "")
	if err := r.Setup(); err == nil {
		t.Fatal("expected Setup to fail without image and endpoint")
	}
}

func TestNextflowStatusMapsTESState(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/ga4gh/tes/v1/tasks/task-42", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "task-42", "status": "RUNNING"})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, ts.URL)
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	state, err := r.Status("task-42")
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if state != wes.RUNNING {
		t.Fatalf("Status = %q, want %q", state, wes.RUNNING)
	}
}

func ptr(s string) *string { return &s }
