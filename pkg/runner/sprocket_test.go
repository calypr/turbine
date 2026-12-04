package runner

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/server/generated/wes"
)

// s3stub is a minimal in-memory S3 endpoint (HeadBucket/CreateBucket/PutObject)
// sufficient to exercise the runner's aws-sdk-go-v2 uploads. It records
// uploaded object bodies keyed by "bucket/key".
type s3stub struct {
	mu      sync.Mutex
	buckets map[string]bool
	objects map[string][]byte
}

func newS3Stub() *s3stub {
	return &s3stub{buckets: map[string]bool{}, objects: map[string][]byte{}}
}

func (s *s3stub) serve() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		parts := strings.SplitN(strings.Trim(r.URL.Path, "/"), "/", 2)
		if len(parts) == 0 || parts[0] == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		bucket := parts[0]
		key := ""
		if len(parts) == 2 {
			key = parts[1]
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		switch key {
		case "":
			if r.Method == http.MethodHead {
				if s.buckets[bucket] {
					w.WriteHeader(http.StatusOK)
					return
				}
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.Method == http.MethodPut {
				s.buckets[bucket] = true
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		default:
			if r.Method == http.MethodPut {
				body, _ := io.ReadAll(r.Body)
				s.objects[bucket+"/"+key] = body
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	return mux
}

// startS3Stub starts the fake S3 server and returns an S3Config (host view of
// Endpoint pointing at it) with the shared OutputBucket/OutputPrefix used
// across the runner tests, plus the stub for assertions.
func startS3Stub(t *testing.T) (config.S3Config, *s3stub) {
	t.Helper()
	stub := newS3Stub()
	ts := httptest.NewServer(stub.serve())
	t.Cleanup(ts.Close)
	cfg := config.S3Config{
		AccessKey:    "s2user",
		SecretKey:    "s2pass",
		Region:       "us-east-1",
		Endpoint:     ts.URL,
		OutputBucket: "funnel",
		OutputPrefix: "turbine",
	}
	return cfg, stub
}

// taggedReq returns a RunRequest with the given run id carried via Tags (as the
// watcher does before dispatch) plus the given params (nil => no params).
func taggedReq(workflowURL, runID string, params map[string]interface{}) wes.RunRequest {
	req := wes.RunRequest{
		WorkflowType:        "wdl",
		WorkflowTypeVersion: "1.3",
		WorkflowUrl:         workflowURL,
	}
	if runID != "" {
		req.Tags = &map[string]string{RunIDTag: runID}
	}
	if params != nil {
		req.WorkflowParams = &params
	}
	return req
}

func getEnv(t *testing.T, last *map[string]any) map[string]any {
	t.Helper()
	execs, ok := (*last)["executors"].([]any)
	if !ok || len(execs) != 1 {
		t.Fatalf("expected exactly 1 executor, got %v", (*last)["executors"])
	}
	exec, ok := execs[0].(map[string]any)
	if !ok {
		t.Fatalf("executor[0] is not an object: %v", execs[0])
	}
	env, ok := exec["env"].(map[string]any)
	if !ok {
		t.Fatalf("executor env is not an object: %v", exec["env"])
	}
	return env
}

func getInputByPath(t *testing.T, last *map[string]any, containerPath string) map[string]any {
	t.Helper()
	inputs, ok := (*last)["inputs"].([]any)
	if !ok {
		t.Fatalf("inputs missing: %v", (*last)["inputs"])
	}
	for _, raw := range inputs {
		in, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if in["path"] == containerPath {
			return in
		}
	}
	t.Fatalf("no input with path %q; inputs=%v", containerPath, inputs)
	return nil
}

func TestSprocketRunTaskUploadsConfigAndDeclaresInputs(t *testing.T) {
	cfg, stub := startS3Stub(t)
	ts, last := captureTask()
	defer ts.Close()

	req := taggedReq("s3://funnel/pipeline/hello_world.wdl", "run-42", nil)
	r := NewSprocketRunner(config.SprocketConfig{Image: "ghcr.io/stjude-rust-labs/sprocket:local"}, config.TesConfig{Endpoint: ts.URL}, cfg)
	if err := r.Setup(); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if id, err := r.RunTask(req); err != nil || id != "task-42" {
		t.Fatalf("RunTask id=%q err=%v", id, err)
	}

	// The rendered config was uploaded (with the S3 auth block — the secrets
	// live HERE, not in the env).
	s3cfgPath := "funnel/turbine/work/run-42/sprocket.toml"
	toml, ok := stub.objects[s3cfgPath]
	if !ok {
		t.Fatalf("expected config uploaded to %s; objects=%v", s3cfgPath, stub.objects)
	}
	tstr := string(toml)
	for _, want := range []string{
		`backend = "default"`,
		`type = "tes"`,
		`url = "` + ts.URL + `"`,
		`inputs = "s3://funnel/turbine/work/run-42/"`,
		`access_key_id = "s2user"`,
		`secret_access_key = "s2pass"`,
	} {
		if !strings.Contains(tstr, want) {
			t.Errorf("uploaded config missing %q\ngot:\n%s", want, tstr)
		}
	}

	// No params => no inputs.json uploaded.
	if _, ok := stub.objects["funnel/turbine/work/run-42/inputs.json"]; ok {
		t.Error("inputs.json should not be uploaded when params are absent")
	}

	// Task declares: workflow FILE + config FILE (and no inputs FILE).
	workflowIn := getInputByPath(t, last, SprocketPipelinePath+"/hello_world.wdl")
	if workflowIn["url"] != "s3://funnel/pipeline/hello_world.wdl" || workflowIn["type"] != "FILE" {
		t.Errorf("workflow input = %v", workflowIn)
	}
	cfgIn := getInputByPath(t, last, SprocketConfigPath)
	if cfgIn["url"] != "s3://funnel/turbine/work/run-42/sprocket.toml" || cfgIn["type"] != "FILE" {
		t.Errorf("config input = %v", cfgIn)
	}
	if inputs := (*last)["inputs"].([]any); len(inputs) != 2 {
		t.Errorf("expected 2 inputs (workflow+config), got %d: %v", len(inputs), inputs)
	}

	// Env: non-secret values present, secrets/params/work-dir absent.
	env := getEnv(t, last)
	if env["TES_ENDPOINT"] != ts.URL {
		t.Errorf("TES_ENDPOINT = %v", env["TES_ENDPOINT"])
	}
	if env["WORKFLOW_URL"] != SprocketPipelinePath+"/hello_world.wdl" {
		t.Errorf("WORKFLOW_URL = %v", env["WORKFLOW_URL"])
	}
	if env["SPROCKET_CONFIG_PATH"] != SprocketConfigPath {
		t.Errorf("SPROCKET_CONFIG_PATH = %v, want %q", env["SPROCKET_CONFIG_PATH"], SprocketConfigPath)
	}
	if env["SPROCKET_S3_ENDPOINT"] != cfg.Endpoint {
		t.Errorf("SPROCKET_S3_ENDPOINT = %v, want %q", env["SPROCKET_S3_ENDPOINT"], cfg.Endpoint)
	}
	if env["SPROCKET_S3_REGION"] != "us-east-1" {
		t.Errorf("SPROCKET_S3_REGION = %v", env["SPROCKET_S3_REGION"])
	}
	for _, k := range []string{"SPROCKET_S3_ACCESS_KEY", "SPROCKET_S3_SECRET_KEY", "SPROCKET_WORK_DIR", "WORKFLOW_PARAMS", "SPROCKET_INPUTS_PATH"} {
		if _, present := env[k]; present {
			t.Errorf("env should NOT contain %q (got %v)", k, env[k])
		}
	}

	// Output declared at the run's output dir.
	outputs, ok := (*last)["outputs"].([]any)
	if !ok || len(outputs) != 1 {
		t.Fatalf("expected 1 output, got %v", (*last)["outputs"])
	}
	out := outputs[0].(map[string]any)
	if out["url"] != "s3://funnel/turbine/runs/run-42/" || out["path"] != SprocketOutPath {
		t.Errorf("output = %v", out)
	}
}

func TestSprocketRunTaskUploadsParamsWhenPresent(t *testing.T) {
	cfg, stub := startS3Stub(t)
	ts, last := captureTask()
	defer ts.Close()

	params := map[string]interface{}{"name": "world", "count": 3}
	req := taggedReq("s3://funnel/pipeline/hello_world.wdl", "run-7", params)
	r := NewSprocketRunner(config.SprocketConfig{Image: "ghcr.io/stjude-rust-labs/sprocket:local"}, config.TesConfig{Endpoint: ts.URL}, cfg)
	if _, err := r.RunTask(req); err != nil {
		t.Fatalf("RunTask: %v", err)
	}

	// params uploaded as a JSON object.
	p, ok := stub.objects["funnel/turbine/work/run-7/inputs.json"]
	if !ok {
		t.Fatalf("expected inputs.json uploaded; objects=%v", stub.objects)
	}
	var decoded map[string]interface{}
	if err := json.Unmarshal(p, &decoded); err != nil {
		t.Fatalf("inputs.json not valid JSON: %v (%q)", err, p)
	}
	if decoded["name"] != "world" || decoded["count"] != float64(3) {
		t.Errorf("inputs.json decoded = %v", decoded)
	}

	// config + params both declared as inputs (3 total: workflow+config+params).
	getInputByPath(t, last, SprocketConfigPath)
	in := getInputByPath(t, last, SprocketInputsPath)
	if in["url"] != "s3://funnel/turbine/work/run-7/inputs.json" || in["type"] != "FILE" {
		t.Errorf("params input = %v", in)
	}
	if inputs := (*last)["inputs"].([]any); len(inputs) != 3 {
		t.Errorf("expected 3 inputs, got %d: %v", len(inputs), inputs)
	}

	// env carries the params path, still no secrets.
	env := getEnv(t, last)
	if env["SPROCKET_INPUTS_PATH"] != SprocketInputsPath {
		t.Errorf("SPROCKET_INPUTS_PATH = %v", env["SPROCKET_INPUTS_PATH"])
	}
	if _, present := env["WORKFLOW_PARAMS"]; present {
		t.Errorf("env should NOT contain WORKFLOW_PARAMS")
	}
	if _, present := env["SPROCKET_S3_SECRET_KEY"]; present {
		t.Errorf("env should NOT contain SPROCKET_S3_SECRET_KEY")
	}
}

func TestSprocketRunTaskRequiresS3AndRunID(t *testing.T) {
	ts, last := captureTask()
	defer ts.Close()

	// No output bucket => no upload destination => RunTask must fail (and no
	// TES task should be created).
	r := NewSprocketRunner(config.SprocketConfig{Image: "img"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{
		AccessKey: "k", SecretKey: "s", Endpoint: "http://s3", OutputPrefix: "turbine",
	})
	req := taggedReq("s3://funnel/pipeline/hello_world.wdl", "run-1", nil)
	if _, err := r.RunTask(req); err == nil {
		t.Fatal("expected RunTask to error when S3 output bucket is unset")
	}
	if *last != nil {
		t.Errorf("no TES task should have been submitted, got %v", *last)
	}

	// Bucket set but no run id => still no destination => error.
	r2 := NewSprocketRunner(config.SprocketConfig{Image: "img"}, config.TesConfig{Endpoint: ts.URL}, config.S3Config{
		AccessKey: "k", SecretKey: "s", Endpoint: "http://s3", OutputBucket: "funnel",
	})
	req2 := taggedReq("s3://funnel/pipeline/hello_world.wdl", "", nil) // no run id
	if _, err := r2.RunTask(req2); err == nil {
		t.Fatal("expected RunTask to error when run id is missing")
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
