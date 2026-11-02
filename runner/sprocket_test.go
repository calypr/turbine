package runner

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

// assertSprocketTaskCommon checks the bits of a submitted task that should be
// present regardless of S3 configuration (image + core env).
func assertSprocketTaskCommon(t *testing.T, last *map[string]any, tsURL string, workflowURL string) {
	t.Helper()
	execs, ok := (*last)["executors"].([]any)
	if !ok || len(execs) != 1 {
		t.Fatalf("expected exactly 1 executor, got %v", (*last)["executors"])
	}
	exec, ok := execs[0].(map[string]any)
	if !ok {
		t.Fatalf("executor[0] is not an object: %v", execs[0])
	}
	if img, _ := exec["image"].(string); img != "ghcr.io/stjude-rust-labs/sprocket:local" {
		t.Errorf("executor image = %v", exec["image"])
	}
	env, ok := exec["env"].(map[string]any)
	if !ok {
		t.Fatalf("executor env is not an object: %v", exec["env"])
	}
	if env["TES_ENDPOINT"] != tsURL {
		t.Errorf("env TES_ENDPOINT = %v, want %q", env["TES_ENDPOINT"], tsURL)
	}
	if env["WORKFLOW_URL"] != workflowURL {
		t.Errorf("env WORKFLOW_URL = %v, want %q", env["WORKFLOW_URL"], workflowURL)
	}
	if env["SPROCKET_OUTPUT_DIR"] != SprocketOutPath {
		t.Errorf("env SPROCKET_OUTPUT_DIR = %v, want %q", env["SPROCKET_OUTPUT_DIR"], SprocketOutPath)
	}
	if env["SPROCKET_SCRATCH"] != SprocketScratchPath {
		t.Errorf("env SPROCKET_SCRATCH = %v, want %q", env["SPROCKET_SCRATCH"], SprocketScratchPath)
	}
}

func TestSprocketRunTaskBuildsExpectedTESTask_NoS3(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	params := map[string]interface{}{"input": "samples.csv"}
	req := wes.RunRequest{
		WorkflowType:          "wdl",
		WorkflowTypeVersion:   "1.3",
		WorkflowUrl:           "s3://funnel/pipeline",
		WorkflowEngineVersion: ptr("v0.31.0"),
		WorkflowParams:        &params,
	}

	r := NewSprocketRunner(config.SprocketConfig{Image: "ghcr.io/stjude-rust-labs/sprocket:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if id, _ := r.RunTask(req); id != "task-42" {
		t.Fatalf("RunTask id = %q, want task-42", id)
	}

	// Core env present, but NO SPROCKET_S3_* vars (S3 unconfigured).
	assertSprocketTaskCommon(t, last, ts.URL, SprocketPipelinePath)
	env, _ := (*last)["executors"].([]any)[0].(map[string]any)["env"].(map[string]any)
	if env["WORKFLOW_REVISION"] != "v0.31.0" {
		t.Errorf("env WORKFLOW_REVISION = %v, want v0.31.0", env["WORKFLOW_REVISION"])
	}
	if _, ok := env["WORKFLOW_PARAMS"]; !ok {
		t.Errorf("env should contain WORKFLOW_PARAMS")
	}
	for _, k := range []string{"SPROCKET_S3_ENDPOINT", "SPROCKET_S3_ACCESS_KEY", "SPROCKET_S3_SECRET_KEY", "SPROCKET_S3_REGION", "SPROCKET_WORK_DIR"} {
		if _, ok := env[k]; ok {
			t.Errorf("env should not contain %s when S3 is unconfigured", k)
		}
	}
	// Inputs are declared (s3://) but the Output destination is not (no bucket).
	inputs, _ := (*last)["inputs"].([]any)
	if len(inputs) != 1 {
		t.Fatalf("expected 1 input (s3:// pipeline), got %v", (*last)["inputs"])
	}
	in, _ := inputs[0].(map[string]any)
	if in["url"] != "s3://funnel/pipeline" {
		t.Errorf("input url = %v", in["url"])
	}
	if in["path"] != SprocketPipelinePath {
		t.Errorf("input path = %v, want %q", in["path"], SprocketPipelinePath)
	}
	if in["type"] != "DIRECTORY" {
		t.Errorf("input type = %v, want DIRECTORY", in["type"])
	}
	if _, ok := (*last)["outputs"]; ok {
		t.Errorf("no outputs expected when S3.OutputBucket is empty, got %v", (*last)["outputs"])
	}
	// Volumes should include the scratch path.
	vols, ok := (*last)["volumes"].([]any)
	if !ok {
		t.Fatalf("expected volumes to be an array, got %v", (*last)["volumes"])
	}
	found := false
	for _, v := range vols {
		if s, _ := v.(string); s == SprocketScratchPath {
			found = true
		}
	}
	if !found {
		t.Errorf("volumes = %v, should include %q", vols, SprocketScratchPath)
	}
}

func TestSprocketRunTaskDeclaresSingleFileWorkflowAsFileInput(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	req := wes.RunRequest{
		WorkflowType:        "wdl",
		WorkflowTypeVersion: "1.3",
		WorkflowUrl:         "s3://funnel/pipeline/hello_world.wdl",
	}

	r := NewSprocketRunner(config.SprocketConfig{Image: "ghcr.io/stjude-rust-labs/sprocket:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if _, err := r.RunTask(req); err != nil {
		t.Fatalf("RunTask: %v", err)
	}

	wantPath := SprocketPipelinePath + "/hello_world.wdl"
	assertSprocketTaskCommon(t, last, ts.URL, wantPath)
	inputs, _ := (*last)["inputs"].([]any)
	if len(inputs) != 1 {
		t.Fatalf("expected 1 input, got %v", (*last)["inputs"])
	}
	in, _ := inputs[0].(map[string]any)
	if in["path"] != wantPath {
		t.Fatalf("input path = %v, want %q", in["path"], wantPath)
	}
	if in["type"] != "FILE" {
		t.Fatalf("input type = %v, want FILE", in["type"])
	}

	env, _ := (*last)["executors"].([]any)[0].(map[string]any)["env"].(map[string]any)
	if env["WORKFLOW_URL"] != wantPath {
		t.Fatalf("WORKFLOW_URL = %v, want %q", env["WORKFLOW_URL"], wantPath)
	}
}

func TestSprocketRunTaskDeclaresS3IO(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	// Simulate the watcher setting the run-id tag before dispatch.
	tagged := map[string]string{RunIDTag: "run-42"}
	req := wes.RunRequest{
		WorkflowType:        "wdl",
		WorkflowTypeVersion: "1.3",
		WorkflowUrl:         "s3://funnel/pipeline",
		Tags:                &tagged,
	}

	r := NewSprocketRunner(config.SprocketConfig{Image: "ghcr.io/stjude-rust-labs/sprocket:local"}, config.TesConfig{Endpoint: ts.URL}, s3cfg())
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if id, _ := r.RunTask(req); id != "task-42" {
		t.Fatalf("RunTask id = %q, want task-42", id)
	}

	assertSprocketTaskCommon(t, last, ts.URL, SprocketPipelinePath)
	env, _ := (*last)["executors"].([]any)[0].(map[string]any)["env"].(map[string]any)
	wantS3 := map[string]string{
		"SPROCKET_S3_ENDPOINT":   "http://127.0.0.1:9000",
		"SPROCKET_S3_ACCESS_KEY": "s2user",
		"SPROCKET_S3_SECRET_KEY": "s2pass",
		"SPROCKET_S3_REGION":     "us-east-1",
		// Run-scoped S3 root the entrypoint uses for the TES backend inputs/outputs.
		"SPROCKET_WORK_DIR": "s3://funnel/turbine/work/run-42/",
	}
	for k, v := range wantS3 {
		if env[k] != v {
			t.Errorf("env %s = %v, want %q", k, env[k], v)
		}
	}

	// s3:// output should be declared on the task with the derived destination.
	outputs, ok := (*last)["outputs"].([]any)
	if !ok || len(outputs) != 1 {
		t.Fatalf("expected 1 output, got %v", (*last)["outputs"])
	}
	out, _ := outputs[0].(map[string]any)
	wantDest := "s3://funnel/turbine/runs/run-42/"
	if out["url"] != wantDest {
		t.Errorf("output url = %v, want %q", out["url"], wantDest)
	}
	if out["path"] != SprocketOutPath {
		t.Errorf("output path = %v, want %q", out["path"], SprocketOutPath)
	}
	if out["type"] != "DIRECTORY" {
		t.Errorf("output type = %v, want DIRECTORY", out["type"])
	}
}

func TestSprocketRunTaskNoS3OutputWithoutRunID(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	req := wes.RunRequest{
		WorkflowType:        "wdl",
		WorkflowTypeVersion: "1.3",
		WorkflowUrl:         "s3://funnel/pipeline",
	}

	r := NewSprocketRunner(config.SprocketConfig{Image: "ghcr.io/stjude-rust-labs/sprocket:local"}, config.TesConfig{Endpoint: ts.URL}, s3cfg())
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	_, _ = r.RunTask(req)

	// No run id was set -> no output destination can be derived -> no outputs.
	if _, ok := (*last)["outputs"]; ok {
		t.Errorf("no outputs expected when run id is missing, got %v", (*last)["outputs"])
	}
}

func TestSprocketOutputDirHelper(t *testing.T) {
	r := NewSprocketRunner(config.SprocketConfig{}, config.TesConfig{}, s3cfg())
	if got := r.OutputDirFor("run-7"); got != "s3://funnel/turbine/runs/run-7/" {
		t.Errorf("OutputDirFor = %q, want s3://funnel/turbine/runs/run-7/", got)
	}
	if got := r.OutputDirFor(""); got != "" {
		t.Errorf("OutputDirFor(\"\") = %q, want empty", got)
	}

	// No bucket -> no destination even with an id.
	r2 := NewSprocketRunner(config.SprocketConfig{}, config.TesConfig{}, config.S3Config{OutputPrefix: "turbine"})
	if got := r2.OutputDirFor("run-7"); got != "" {
		t.Errorf("OutputDirFor without bucket = %q, want empty", got)
	}
}

func TestSprocketSetupRequiresImageAndEndpoint(t *testing.T) {
	r := NewSprocketRunner(config.SprocketConfig{}, config.TesConfig{}, config.S3Config{})
	if err := r.Setup(); err == nil {
		t.Fatal("expected Setup to fail without image and endpoint")
	}
}

func TestSprocketStatusMapsTESState(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/ga4gh/tes/v1/tasks/task-42", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "task-42", "state": "RUNNING"})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := NewSprocketRunner(config.SprocketConfig{Image: "ghcr.io/stjude-rust-labs/sprocket:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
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
