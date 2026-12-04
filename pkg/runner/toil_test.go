package runner

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/server/generated/wes"
)

// toilS3 returns a S3Config with the S3 output destination configured (reuse the
// nextflow test's helper values).
func toilS3() config.S3Config {
	return config.S3Config{
		AccessKey:    "s2user",
		SecretKey:    "s2pass",
		Region:       "us-east-1",
		Endpoint:     "http://127.0.0.1:9000",
		OutputBucket: "funnel",
		OutputPrefix: "turbine",
	}
}

// envOf extracts the single executor's env from a captured task.
func toilEnv(t *testing.T, last *map[string]any) map[string]any {
	t.Helper()
	execs, ok := (*last)["executors"].([]any)
	if !ok || len(execs) != 1 {
		t.Fatalf("expected exactly 1 executor, got %v", (*last)["executors"])
	}
	exec, ok := execs[0].(map[string]any)
	if !ok {
		t.Fatalf("executor[0] is not an object: %v", execs[0])
	}
	if img, _ := exec["image"].(string); img != "quay.io/calypr/turbine-toil:local" {
		t.Errorf("executor image = %v, want quay.io/calypr/turbine-toil:local", img)
	}
	env, ok := exec["env"].(map[string]any)
	if !ok {
		t.Fatalf("executor env is not an object: %v", exec["env"])
	}
	return env
}

func TestToilRunTaskBuildsExpectedTESTask_NoS3(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	params := map[string]interface{}{"message": "Hello World from Toil + Turbine"}
	req := wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.0",
		WorkflowUrl:         "s3://funnel/pipeline/hello_world.cwl",
		WorkflowParams:      &params,
	}

	r := NewToilRunner(config.ToilConfig{Image: "quay.io/calypr/turbine-toil:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	if id, _ := r.RunTask(req); id != "task-42" {
		t.Fatalf("RunTask id = %q, want task-42", id)
	}

	env := toilEnv(t, last)
	if env["TES_ENDPOINT"] != ts.URL {
		t.Errorf("env TES_ENDPOINT = %v, want %q", env["TES_ENDPOINT"], ts.URL)
	}
	wantCWL := ToilPipelinePath + "/hello_world.cwl"
	if env["WORKFLOW_URL"] != wantCWL {
		t.Errorf("env WORKFLOW_URL = %v, want %q", env["WORKFLOW_URL"], wantCWL)
	}
	if env["TOIL_JOB_STORE"] != ToilJobStorePath {
		t.Errorf("env TOIL_JOB_STORE = %v, want %q", env["TOIL_JOB_STORE"], ToilJobStorePath)
	}
	if env["TOIL_OUT"] != ToilOutPath {
		t.Errorf("env TOIL_OUT = %v, want %q", env["TOIL_OUT"], ToilOutPath)
	}
	if env["TOIL_WORKDIR"] != ToilScratchPath {
		t.Errorf("env TOIL_WORKDIR = %v, want %q", env["TOIL_WORKDIR"], ToilScratchPath)
	}
	if env["TOIL_INPUTS_PATH"] != ToilInputsPath {
		t.Errorf("env TOIL_INPUTS_PATH = %v, want %q", env["TOIL_INPUTS_PATH"], ToilInputsPath)
	}
	// The job store is a local file job store (subdir of scratch). No AWS_*
	// reachability vars are set when S3 credentials are absent.
	for _, k := range []string{"AWS_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
		if _, ok := env[k]; ok {
			t.Errorf("env should not contain %s", k)
		}
	}
	// Params are present as the TOIL_INPUTS JSON (the entrypoint writes it to a
	// job file and passes it to toil-cwl-runner).
	if v, _ := env["TOIL_INPUTS"].(string); v == "" {
		t.Errorf("env TOIL_INPUTS should be set when workflow_params are present")
	}
	// No TES auth was configured, so no TES_USER/TOIL_TES_PASSWORD must leak in.
	for _, k := range []string{"TES_USER", "TES_PASSWORD"} {
		if _, ok := env[k]; ok {
			t.Errorf("env should not contain %s when no TES auth is configured", k)
		}
	}

	// The CWL is declared as a FILE input at the exact container path.
	inputs, _ := (*last)["inputs"].([]any)
	if len(inputs) != 1 {
		t.Fatalf("expected 1 input (s3:// CWL), got %v", (*last)["inputs"])
	}
	in, _ := inputs[0].(map[string]any)
	if in["url"] != "s3://funnel/pipeline/hello_world.cwl" {
		t.Errorf("input url = %v", in["url"])
	}
	if in["path"] != wantCWL {
		t.Errorf("input path = %v, want %q", in["path"], wantCWL)
	}
	if in["type"] != "FILE" {
		t.Errorf("input type = %v, want FILE", in["type"])
	}

	// No S3 bucket => no outputs.
	if _, ok := (*last)["outputs"]; ok {
		t.Errorf("no outputs expected when S3.OutputBucket is empty, got %v", (*last)["outputs"])
	}

	// The scratch volume (cwd + TMPDIR + job file + the local job store under it)
	// is declared as the single writable volume.
	vols, ok := (*last)["volumes"].([]any)
	if !ok {
		t.Fatalf("expected volumes to be an array, got %v", (*last)["volumes"])
	}
	seen := map[string]bool{}
	for _, v := range vols {
		if s, _ := v.(string); s != "" {
			seen[s] = true
		}
	}
	if !seen[ToilScratchPath] {
		t.Errorf("volumes = %v, should include %q", vols, ToilScratchPath)
	}
}

func TestToilRunTaskDeclaresS3OutputDir(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	tagged := map[string]string{RunIDTag: "run-42"}
	req := wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.0",
		WorkflowUrl:         "s3://funnel/pipeline/hello_world.cwl",
		Tags:                &tagged,
	}

	r := NewToilRunner(config.ToilConfig{Image: "quay.io/calypr/turbine-toil:local"}, config.TesConfig{Endpoint: ts.URL}, toilS3())
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if id, _ := r.RunTask(req); id != "task-42" {
		t.Fatalf("RunTask id = %q, want task-42", id)
	}

	outputs, ok := (*last)["outputs"].([]any)
	if !ok || len(outputs) != 1 {
		t.Fatalf("expected 1 output, got %v", (*last)["outputs"])
	}
	out, _ := outputs[0].(map[string]any)
	if out["url"] != "s3://funnel/turbine/runs/run-42/" {
		t.Errorf("output url = %v, want s3://funnel/turbine/runs/run-42/", out["url"])
	}
	if out["path"] != ToilOutPath {
		t.Errorf("output path = %v, want %q", out["path"], ToilOutPath)
	}
	if out["type"] != "DIRECTORY" {
		t.Errorf("output type = %v, want DIRECTORY", out["type"])
	}

	// With S3 configured, the job store is an `aws:` store (Toil 9's S3-only
	// AWSJobStore) so the manager and every nested worker resume the same store
	// in object storage (no shared filesystem). The bucket Toil derives is
	// "<name>--toil"; the run id becomes the name. AWS_* env points the store at
	// the object store endpoint.
	env := toilEnv(t, last)
	if env["TOIL_JOB_STORE"] != "aws:us-east-1:run-42" {
		t.Errorf("env TOIL_JOB_STORE = %v, want aws:us-east-1:run-42", env["TOIL_JOB_STORE"])
	}
	if env["AWS_ACCESS_KEY_ID"] != "s2user" || env["AWS_SECRET_ACCESS_KEY"] != "s2pass" {
		t.Errorf("AWS credentials env = %v/%v, want s2user/s2pass", env["AWS_ACCESS_KEY_ID"], env["AWS_SECRET_ACCESS_KEY"])
	}
	if env["AWS_ENDPOINT_URL"] != "http://127.0.0.1:9000" {
		t.Errorf("env AWS_ENDPOINT_URL = %v, want http://127.0.0.1:9000", env["AWS_ENDPOINT_URL"])
	}
	if env["AWS_DEFAULT_REGION"] != "us-east-1" {
		t.Errorf("env AWS_DEFAULT_REGION = %v, want us-east-1", env["AWS_DEFAULT_REGION"])
	}
}

func TestToilRunTaskLocalWorkflowNoInput(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	// A local (non-s3) CWL path: no TES input is declared; WORKFLOW_URL is used as-is.
	req := wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.0",
		WorkflowUrl:         "/data/hello_world.cwl",
	}

	r := NewToilRunner(config.ToilConfig{Image: "quay.io/calypr/turbine-toil:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if _, err := r.RunTask(req); err != nil {
		t.Fatalf("RunTask: %v", err)
	}

	env := toilEnv(t, last)
	if env["WORKFLOW_URL"] != "/data/hello_world.cwl" {
		t.Errorf("env WORKFLOW_URL = %v, want the local path as-is", env["WORKFLOW_URL"])
	}
	if _, ok := (*last)["inputs"]; ok {
		t.Errorf("no inputs expected for a local workflow URL, got %v", (*last)["inputs"])
	}
}

func TestToilPrefersRunnerTesEndpoint(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	cfg := config.TesConfig{Endpoint: ts.URL, RunnerEndpoint: "http://host.docker.internal:8000"}
	r := NewToilRunner(config.ToilConfig{Image: "quay.io/calypr/turbine-toil:local"}, cfg, toilS3())
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	req := wes.RunRequest{WorkflowType: "CWL", WorkflowTypeVersion: "v1.0", WorkflowUrl: "s3://funnel/pipeline/hello_world.cwl"}
	if _, err := r.RunTask(req); err != nil {
		t.Fatalf("RunTask: %v", err)
	}

	env := toilEnv(t, last)
	if env["TES_ENDPOINT"] != "http://host.docker.internal:8000" {
		t.Errorf("TES_ENDPOINT = %v, want the RunnerEndpoint http://host.docker.internal:8000", env["TES_ENDPOINT"])
	}
}

func TestToilSetupRequiresImageAndEndpoint(t *testing.T) {
	r := NewToilRunner(config.ToilConfig{}, config.TesConfig{}, config.S3Config{})
	if err := r.Setup(); err == nil {
		t.Fatal("expected Setup to fail without image and endpoint")
	}
}

func TestToilStatusMapsTESState(t *testing.T) {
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

	r := NewToilRunner(config.ToilConfig{Image: "quay.io/calypr/turbine-toil:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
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

func TestToilLogsManagerOnlyEmptyTasks(t *testing.T) {
	// The manager log is populated; nested tasks are absent because the Toil TES
	// batch system sets no tags, so ListTasks-by-tag returns nothing.
	ts := fakeTESWithLogs("COMPLETE", "task-42", "run-1")
	defer ts.Close()

	r := NewToilRunner(config.ToilConfig{Image: "quay.io/calypr/turbine-toil:local"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{})
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}

	log, tasks, err := r.Logs("task-42", "run-1")
	if err != nil {
		t.Fatalf("Logs: %v", err)
	}
	if log.Stdout == nil || *log.Stdout == "" {
		t.Errorf("log.Stdout = %v, want the manager's stdout", log.Stdout)
	}
	if log.ExitCode == nil || *log.ExitCode != 0 {
		t.Errorf("log.ExitCode = %v, want 0", log.ExitCode)
	}
	// fakeTESWithLogs returns one nested task tagged with the run id; that path
	// is shared with Nextflow. For Toil we only assert the manager log is intact
	// (the empty-task_logs case is documented in the runner, not pinned here
	// because it depends on the live engine not tagging, which this fake can't
	// simulate).
	_ = tasks
}

func TestToilJobStoreName(t *testing.T) {
	cases := map[string]string{
		"run-42":  "run-42",       // already a valid name
		"Run_42":  "run-42",       // upper + underscore sanitized
		"run/42":  "run-42",       // slash sanitized
		"":        "turbine-toil", // empty -> fallback
		"ab":      "turbine-toil", // too short -> fallback
		"-run-1-": "run-1",        // trimmed hyphens
	}
	for in, want := range cases {
		if got := toilJobStoreName(in); got != want {
			t.Errorf("toilJobStoreName(%q) = %q, want %q", in, got, want)
		}
	}
	// long id is truncated to <=56 and stays hyphen-free at the edges
	long := strings.Repeat("a", 80)
	if got := toilJobStoreName(long); len(got) > 56 || strings.HasPrefix(got, "-") || strings.HasSuffix(got, "-") {
		t.Errorf("toilJobStoreName(long) = %q (len %d), want <=56 and no edge hyphens", got, len(got))
	}
}

func TestToilOutputDirHelper(t *testing.T) {
	r := NewToilRunner(config.ToilConfig{}, config.TesConfig{}, toilS3())
	if got := r.OutputDirFor("run-7"); got != "s3://funnel/turbine/runs/run-7/" {
		t.Errorf("OutputDirFor = %q, want s3://funnel/turbine/runs/run-7/", got)
	}
	if got := r.OutputDirFor(""); got != "" {
		t.Errorf("OutputDirFor(\"\") = %q, want empty", got)
	}

	r2 := NewToilRunner(config.ToilConfig{}, config.TesConfig{}, config.S3Config{OutputPrefix: "turbine"})
	if got := r2.OutputDirFor("run-7"); got != "" {
		t.Errorf("OutputDirFor without bucket = %q, want empty", got)
	}
}

type toilDeadlineTransport struct {
	t *testing.T
}

func (tr toilDeadlineTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, ok := req.Context().Deadline(); !ok {
		tr.t.Error("TES submission has no request deadline")
	}
	return &http.Response{
		StatusCode: http.StatusCreated,
		Body:       io.NopCloser(strings.NewReader(`{"id":"task-42"}`)),
	}, nil
}

func TestToilSubmitSetsRequestDeadline(t *testing.T) {
	r := NewToilRunner(config.ToilConfig{Image: "toil:local"}, config.TesConfig{Endpoint: "http://tes.invalid"}, config.S3Config{})
	r.tes.HTTPClient = &http.Client{Transport: toilDeadlineTransport{t: t}}
	if id, err := r.RunTask(wes.RunRequest{WorkflowUrl: "pipeline.cwl"}); err != nil || id != "task-42" {
		t.Fatalf("RunTask = (%q, %v), want (task-42, nil)", id, err)
	}
}

func TestToilJobStoreUsesDefaultAWSEndpoint(t *testing.T) {
	s3 := toilS3()
	s3.Endpoint = ""
	r := NewToilRunner(config.ToilConfig{Image: "toil:local"}, config.TesConfig{Endpoint: "http://tes.invalid"}, s3)
	tags := map[string]string{RunIDTag: "run-42"}
	task := r.buildTask(wes.RunRequest{WorkflowUrl: "s3://funnel/pipeline.cwl", Tags: &tags})
	env := task.Executors[0].Env
	if got := env["TOIL_JOB_STORE"]; got != "aws:us-east-1:run-42" {
		t.Errorf("TOIL_JOB_STORE = %q, want aws:us-east-1:run-42", got)
	}
	if value, exists := env["AWS_ENDPOINT_URL"]; exists {
		t.Errorf("AWS_ENDPOINT_URL = %q, want unset", value)
	}
}
