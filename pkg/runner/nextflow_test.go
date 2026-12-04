package runner

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/server/generated/wes"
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
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "task-42", "state": "RUNNING"})
	})
	ts := httptest.NewServer(mux)
	return ts, &last
}

// s3cfg returns a S3Config with the S3 output destination configured.
func s3cfg() config.S3Config {
	return config.S3Config{
		AccessKey:    "s2user",
		SecretKey:    "s2pass",
		Region:       "us-east-1",
		Endpoint:     "http://127.0.0.1:9000",
		OutputBucket: "funnel",
		OutputPrefix: "turbine",
	}
}

// assertTaskIOCommon checks the bits of a submitted task that should be present
// regardless of S3 configuration (image + env).
func assertTaskIOCommon(t *testing.T, last *map[string]any, tsURL string, workflowURL string, wantRunID string) {
	t.Helper()
	execs, ok := (*last)["executors"].([]any)
	if !ok || len(execs) != 1 {
		t.Fatalf("expected exactly 1 executor, got %v", (*last)["executors"])
	}
	exec, ok := execs[0].(map[string]any)
	if !ok {
		t.Fatalf("executor[0] is not an object: %v", execs[0])
	}
	if img, _ := exec["image"].(string); img != "quay.io/calypr/turbine-nextflow:local" {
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
	if env["NXF_LOCAL_SCRATCH"] != ContainerScratchPath {
		t.Errorf("env NXF_LOCAL_SCRATCH = %v, want %q", env["NXF_LOCAL_SCRATCH"], ContainerScratchPath)
	}
	if env["NXF_OUT"] != ContainerOutPath {
		t.Errorf("env NXF_OUT = %v, want %q", env["NXF_OUT"], ContainerOutPath)
	}
	// TURBINE_RUN_ID is only present when the task carries a RunIDTag, and it
	// feeds the entrypoint's __TES_TAGS__ substitution so nested tasks are tagged.
	gotRunID, hasRunID := env["TURBINE_RUN_ID"].(string)
	if wantRunID == "" {
		if hasRunID {
			t.Errorf("env TURBINE_RUN_ID = %q, want absent (no RunIDTag)", gotRunID)
		}
	} else if !hasRunID || gotRunID != wantRunID {
		t.Errorf("env TURBINE_RUN_ID = %v, want %q", env["TURBINE_RUN_ID"], wantRunID)
	}
}

func TestNextflowRunTaskBuildsExpectedTESTask_NoS3(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	params := map[string]interface{}{"input": "samples.csv"}
	req := wes.RunRequest{
		WorkflowType:          "Nextflow",
		WorkflowTypeVersion:   "24.10",
		WorkflowUrl:           "s3://funnel/pipeline",
		WorkflowEngineVersion: ptr("v1.0.0"),
		WorkflowParams:        &params,
	}

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if id, _ := r.RunTask(req); id != "task-42" {
		t.Fatalf("RunTask id = %q, want task-42", id)
	}

	// The env should still carry NXF/WORKFLOW_* (the runner contract), but NO
	// NXF_S3_* vars (S3 unconfigured). NXF_WORK falls back to the local path
	// since no S3 output destination is configured.
	assertTaskIOCommon(t, last, ts.URL, ContainerPipelinePath, "")
	env, _ := (*last)["executors"].([]any)[0].(map[string]any)["env"].(map[string]any)
	if env["NXF_WORK"] != ContainerWorkPath {
		t.Errorf("env NXF_WORK = %v, want %q", env["NXF_WORK"], ContainerWorkPath)
	}
	if env["WORKFLOW_REVISION"] != "v1.0.0" {
		t.Errorf("env WORKFLOW_REVISION = %v, want v1.0.0", env["WORKFLOW_REVISION"])
	}
	if _, ok := env["WORKFLOW_PARAMS"]; !ok {
		t.Errorf("env should contain WORKFLOW_PARAMS")
	}
	for _, k := range []string{"NXF_S3_ENDPOINT", "NXF_S3_ACCESS_KEY", "NXF_S3_SECRET_KEY", "NXF_S3_REGION"} {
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
	if in["path"] != ContainerPipelinePath {
		t.Errorf("input path = %v, want %q", in["path"], ContainerPipelinePath)
	}
	if in["type"] != "DIRECTORY" {
		t.Errorf("input type = %v, want DIRECTORY", in["type"])
	}
	if _, ok := (*last)["outputs"]; ok {
		t.Errorf("no outputs expected when S3.OutputBucket is empty, got %v", (*last)["outputs"])
	}
}

func TestNextflowRunTaskDeclaresSingleFileWorkflowAsFileInput(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	req := wes.RunRequest{
		WorkflowType:        "nextflow",
		WorkflowTypeVersion: "1.0",
		WorkflowUrl:         "s3://funnel/pipeline/main.nf",
	}

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if _, err := r.RunTask(req); err != nil {
		t.Fatalf("RunTask: %v", err)
	}

	wantPath := ContainerPipelinePath + "/main.nf"
	assertTaskIOCommon(t, last, ts.URL, wantPath, "")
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

func TestNextflowRunTaskDeclaresS3IO(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	// Simulate the watcher setting the run-id tag before dispatch.
	tagged := map[string]string{RunIDTag: "run-42"}
	req := wes.RunRequest{
		WorkflowType:        "nextflow",
		WorkflowTypeVersion: "1.0",
		WorkflowUrl:         "s3://funnel/pipeline",
		Tags:                &tagged,
	}

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, config.TesConfig{Endpoint: ts.URL}, s3cfg())
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if id, _ := r.RunTask(req); id != "task-42" {
		t.Fatalf("RunTask id = %q, want task-42", id)
	}

	assertTaskIOCommon(t, last, ts.URL, ContainerPipelinePath, "run-42")
	env, _ := (*last)["executors"].([]any)[0].(map[string]any)["env"].(map[string]any)
	// A run id + S3 output destination means NXF_WORK is an s3:// URL under a
	// "work/" prefix distinct from the published output's "runs/" prefix.
	wantWorkDir := "s3://funnel/turbine/work/run-42/"
	if env["NXF_WORK"] != wantWorkDir {
		t.Errorf("env NXF_WORK = %v, want %q", env["NXF_WORK"], wantWorkDir)
	}
	wantNXFS3 := map[string]string{
		"NXF_S3_ENDPOINT":   "http://127.0.0.1:9000",
		"NXF_S3_ACCESS_KEY": "s2user",
		"NXF_S3_SECRET_KEY": "s2pass",
		"NXF_S3_REGION":     "us-east-1",
	}
	for k, v := range wantNXFS3 {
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
	if out["path"] != ContainerOutPath {
		t.Errorf("output path = %v, want %q", out["path"], ContainerOutPath)
	}
	if out["type"] != "DIRECTORY" {
		t.Errorf("output type = %v, want DIRECTORY", out["type"])
	}

	// Volumes should include /turbine/scratch (Nextflow's own launch state
	// needs a rw mount) but NOT /turbine/work, since NXF_WORK is s3:// here.
	vols, ok := (*last)["volumes"].([]any)
	if !ok {
		t.Fatalf("expected volumes to be an array, got %v", (*last)["volumes"])
	}
	found := false
	for _, v := range vols {
		if s, _ := v.(string); s == ContainerScratchPath {
			found = true
		}
		if s, _ := v.(string); s == ContainerWorkPath {
			t.Errorf("volumes = %v, should not include %q when NXF_WORK is s3://", vols, ContainerWorkPath)
		}
	}
	if !found {
		t.Errorf("volumes = %v, should include %q", vols, ContainerScratchPath)
	}
}

// TestNextflowPrefersRunnerS3Endpoint pins the container-view S3 endpoint
// contract: when RunnerEndpoint is set, the runner container must reach S3 via
// it (the host-loopback Endpoint is unreachable from inside the container),
// matching the Sprocket runner's behavior.
func TestNextflowPrefersRunnerS3Endpoint(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	cfg := s3cfg()
	cfg.RunnerEndpoint = "http://host.docker.internal:9000"

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, config.TesConfig{Endpoint: ts.URL}, cfg)
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	req := wes.RunRequest{
		WorkflowType:        "nextflow",
		WorkflowTypeVersion: "1.0",
		WorkflowUrl:         "s3://funnel/pipeline",
	}
	if id, _ := r.RunTask(req); id == "" {
		t.Fatal("RunTask returned empty id")
	}

	env, _ := (*last)["executors"].([]any)[0].(map[string]any)["env"].(map[string]any)
	if env["NXF_S3_ENDPOINT"] != "http://host.docker.internal:9000" {
		t.Errorf("NXF_S3_ENDPOINT = %v, want the RunnerEndpoint http://host.docker.internal:9000", env["NXF_S3_ENDPOINT"])
	}
}

// TestNextflowPrefersRunnerTesEndpoint pins the container-view TES endpoint
// contract: when RunnerEndpoint is set, the executor must submit nested TES
// tasks to it (the host-loopback Endpoint is unreachable from inside the
// container), matching the Sprocket runner's behavior.
func TestNextflowPrefersRunnerTesEndpoint(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	cfg := config.TesConfig{Endpoint: ts.URL, RunnerEndpoint: "http://host.docker.internal:8000"}
	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, cfg, s3cfg())
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	req := wes.RunRequest{
		WorkflowType:        "nextflow",
		WorkflowTypeVersion: "1.0",
		WorkflowUrl:         "s3://funnel/pipeline",
	}
	if id, _ := r.RunTask(req); id == "" {
		t.Fatal("RunTask returned empty id")
	}

	env, _ := (*last)["executors"].([]any)[0].(map[string]any)["env"].(map[string]any)
	if env["TES_ENDPOINT"] != "http://host.docker.internal:8000" {
		t.Errorf("TES_ENDPOINT = %v, want the RunnerEndpoint http://host.docker.internal:8000", env["TES_ENDPOINT"])
	}
}

func TestNextflowRunTaskNoS3OutputWithoutRunID(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	req := wes.RunRequest{
		WorkflowType:        "nextflow",
		WorkflowTypeVersion: "1.0",
		WorkflowUrl:         "s3://funnel/pipeline",
	}

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, config.TesConfig{Endpoint: ts.URL}, s3cfg())
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	_, _ = r.RunTask(req)

	// No run id was set -> no output destination can be derived -> no outputs.
	if _, ok := (*last)["outputs"]; ok {
		t.Errorf("no outputs expected when run id is missing, got %v", (*last)["outputs"])
	}
}

func TestNextflowOutputDirHelper(t *testing.T) {
	r := NewNextflowRunner(config.NextflowConfig{}, config.TesConfig{}, s3cfg())
	if got := r.OutputDirFor("run-7"); got != "s3://funnel/turbine/runs/run-7/" {
		t.Errorf("OutputDirFor = %q, want s3://funnel/turbine/runs/run-7/", got)
	}
	if got := r.OutputDirFor(""); got != "" {
		t.Errorf("OutputDirFor(\"\") = %q, want empty", got)
	}

	// No bucket -> no destination even with an id.
	r2 := NewNextflowRunner(config.NextflowConfig{}, config.TesConfig{}, config.S3Config{OutputPrefix: "turbine"})
	if got := r2.OutputDirFor("run-7"); got != "" {
		t.Errorf("OutputDirFor without bucket = %q, want empty", got)
	}
}

func TestNextflowSetupRequiresImageAndEndpoint(t *testing.T) {
	r := NewNextflowRunner(config.NextflowConfig{}, config.TesConfig{}, config.S3Config{})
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
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "task-42", "state": "RUNNING"})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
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

// fakeTESWithLogs is a TES server that returns a manager task with a populated
// log set and a ListTasks endpoint that returns one nested task. Used to pin
// the Logs() behavior of the Nextflow runner.
func fakeTESWithLogs(taskStatus string, managerID string, runID string) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/ga4gh/tes/v1/tasks/"+managerID, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    managerID,
			"name":  "nextflow-manager",
			"state": taskStatus,
			"tags":  map[string]string{RunIDTag: runID},
			"logs": []map[string]any{
				{
					"start_time":  "2026-01-01T00:00:00Z",
					"end_time":    "2026-01-01T00:01:00Z",
					"system_logs": []string{"host: worker-001"},
					"logs": []map[string]any{
						{
							"start_time": "2026-01-01T00:00:01Z",
							"end_time":   "2026-01-01T00:00:59Z",
							"stdout":     "s3://funnel/runs/run-1/stdout.log",
							"stderr":     "s3://funnel/runs/run-1/stderr.log",
							"exit_code":  0,
						},
					},
				},
			},
		})
	})
	mux.HandleFunc("/ga4gh/tes/v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		// ListTasks: return the manager and one nested task, both tagged with
		// the run id.
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tasks": []map[string]any{
				{
					"id":    managerID,
					"name":  "nextflow-manager",
					"state": taskStatus,
					"tags":  map[string]string{RunIDTag: runID},
				},
				{
					"id":    "nested-1",
					"name":  "CHECKSUM",
					"state": taskStatus,
					"tags":  map[string]string{RunIDTag: runID},
					"logs": []map[string]any{
						{
							"logs": []map[string]any{
								{
									"start_time": "2026-01-01T00:00:02Z",
									"end_time":   "2026-01-01T00:00:05Z",
									"stdout":     "s3://funnel/runs/run-1/steps/CHECKSUM/stdout.log",
									"stderr":     "s3://funnel/runs/run-1/steps/CHECKSUM/stderr.log",
									"exit_code":  0,
								},
							},
						},
					},
				},
			},
			"next_page_token": "",
		})
	})
	return httptest.NewServer(mux)
}

func TestNextflowLogsReturnsManagerLogAndNestedTasks(t *testing.T) {
	ts := fakeTESWithLogs("COMPLETE", "task-42", "run-1")
	defer ts.Close()

	r := NewNextflowRunner(config.NextflowConfig{Image: "quay.io/calypr/turbine-nextflow:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	log, tasks, err := r.Logs("task-42", "run-1")
	if err != nil {
		t.Fatalf("Logs: %v", err)
	}

	// Manager log assertions.
	if log.Name == nil || *log.Name != "nextflow-manager" {
		t.Errorf("log.Name = %v, want nextflow-manager", log.Name)
	}
	if log.Stdout == nil || *log.Stdout != "s3://funnel/runs/run-1/stdout.log" {
		t.Errorf("log.Stdout = %v, want the s3:// URL", log.Stdout)
	}
	if log.Stderr == nil || *log.Stderr != "s3://funnel/runs/run-1/stderr.log" {
		t.Errorf("log.Stderr = %v, want the s3:// URL", log.Stderr)
	}
	if log.ExitCode == nil || *log.ExitCode != 0 {
		t.Errorf("log.ExitCode = %v, want 0", log.ExitCode)
	}
	if log.StartTime == nil || *log.StartTime != "2026-01-01T00:00:00Z" {
		t.Errorf("log.StartTime = %v, want the fixture value", log.StartTime)
	}
	if log.EndTime == nil || *log.EndTime != "2026-01-01T00:01:00Z" {
		t.Errorf("log.EndTime = %v, want the fixture value", log.EndTime)
	}
	if log.SystemLogs == nil || len(*log.SystemLogs) != 1 {
		t.Errorf("log.SystemLogs = %v, want 1 entry", log.SystemLogs)
	}

	// Nested tasks: the manager (task-42) is excluded, nested-1 is included.
	if len(tasks) != 1 {
		t.Fatalf("len(tasks) = %d, want 1", len(tasks))
	}
	nested := tasks[0]
	if nested.Id != "nested-1" {
		t.Errorf("tasks[0].Id = %q, want nested-1", nested.Id)
	}
	if nested.Name != "CHECKSUM" {
		t.Errorf("tasks[0].Name = %q, want CHECKSUM", nested.Name)
	}
	if nested.Stdout == nil || *nested.Stdout != "s3://funnel/runs/run-1/steps/CHECKSUM/stdout.log" {
		t.Errorf("tasks[0].Stdout = %v, want the s3:// URL", nested.Stdout)
	}
}

func ptr(s string) *string { return &s }
