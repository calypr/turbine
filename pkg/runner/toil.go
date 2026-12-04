package runner

// The Toil runner executes CWL 1.0/1.2 workflows via `toil-cwl-runner` with the
// `tes` batch system. It dispatches a single top-level TES task to the
// configured Funnel/TES server whose executor is the Toil runner image. Inside
// that container, `toil-cwl-runner --batchSystem tes` is invoked against the
// *same* Funnel server, so each CWL step is itself dispatched back through TES
// as its own nested task. This mirrors runner/nextflow.go and runner/sprocket.go
// (a Go Runner that buildTask's a top-level TES task; Status via GetTask +
// MapTESStatus; Logs via the shared tesLogsHelper).
//
// Three facts shape this design (both verified against the upstream
// `toil-batch-system-tes` plugin source):
//
//  1. The plugin builds each nested task with `tes.Task(name=..., executors=...,
//     inputs=..., resources=...)` and sets NO tags. So Turbine cannot enumerate
//     the run's per-step tasks by the `turbine.run_id` tag, and `task_logs` is
//     therefore empty by design (only the top-level `run_log` populates) — the
//     same situation as Sprocket/Crankshaft.
//
//  2. The plugin builds each nested worker's TES task env from Toil's own
//     curated `self.environment` (TOIL_*, OMP_NUM_THREADS, ...) — NOT from the
//     manager's full `os.environ` — and runs each worker from `applianceSelf()`
//     (the image named by TOIL_APPLIANCE_SELF). So the runner image sets
//     TOIL_APPLIANCE_SELF to its own name (so Funnel can run the workers from a
//     local image), and its `sitecustomize.py` forwards the manager's `AWS_*`
//     vars into every worker's env (see that file for why).
//
//  3. Each nested worker calls `Toil.resumeJobStore(<locator>)`, so the job
//     store MUST be visible to every worker container. A local `file:` store is
//     only visible if the TES server mounts it into workers (Funnel advertises
//     no matching `file://` storage, so it does not) — that would require a
//     shared filesystem, which Turbine deliberately avoids. Instead the job
//     store lives in object storage: an `aws:` store (Toil 9's S3-only
//     AWSJobStore, reachable via AWS_ENDPOINT_URL at the S2/MinIO endpoint).
//     The manager and every worker resume the same S3 store.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/calypr/turbine/pkg/client/tes"
	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/server/generated/wes"
)

// Container paths for the Toil runner (manager task) I/O, all rooted at
// /turbine (shared convention with the Nextflow/Sprocket runners — they are
// generic Turbine conventions, not Toil-specific):
//
//   - /turbine/pipeline[/<name>]  FILE input (Funnel materializes the s3:// CWL
//     here, ro) — a CWL is a single object, always a FILE input.
//   - /turbine/outputs            DIRECTORY output (Toil's --outdir; Funnel
//     uploads to S3 when a destination is configured, rw).
//   - /turbine/scratch            writable manager scratch and job input file.
const (
	// ToilPipelinePath is the dir Funnel materializes the s3:// CWL under.
	ToilPipelinePath = "/turbine/pipeline"
	// ToilOutPath is where Toil's --outdir lands the workflow's outputs.
	ToilOutPath = "/turbine/outputs"
	// ToilScratchPath holds temporary files and the rendered CWL job file.
	ToilScratchPath = "/turbine/scratch"
	// ToilInputsPath is where the entrypoint writes TOIL_INPUTS (the CWL job
	// file) before invoking toil-cwl-runner.
	ToilInputsPath = ToilScratchPath + "/inputs.yaml"
)

// ToilRunner is an engine runner. It dispatches a CWL workflow by submitting a
// single top-level TES task to a Funnel server: the task's executor is the Toil
// runner image, which runs `toil-cwl-runner --batchSystem tes` against the same
// Funnel server.
type ToilRunner struct {
	// VersionString is the advertised Toil version.
	VersionString string
	// Image is the runner image (e.g. quay.io/calypr/turbine-toil:local).
	Image string
	// TesEndpoint is the Funnel/TES URL the task's executor talks to.
	TesEndpoint string
	// TesRunnerEndpoint is the TES server address from the runner's perspective.
	TesRunnerEndpoint string
	// S3 configures the shared Toil job store and optional output destination.
	S3 config.S3Config
	// tes submits tasks to the TES server.
	tes *tes.Client
}

// NewToilRunner builds a ToilRunner from its config, the global TES endpoint,
// and the shared S3 config.
func NewToilRunner(conf config.ToilConfig, tesConfig config.TesConfig, s3 config.S3Config) *ToilRunner {
	return &ToilRunner{
		VersionString:     "latest",
		Image:             conf.Image,
		TesEndpoint:       tesConfig.Endpoint,
		TesRunnerEndpoint: tesConfig.RunnerEndpoint,
		S3:                s3,
		tes:               tes.NewClient(tesConfig.Endpoint),
	}
}

func (r *ToilRunner) Version() string {
	return r.VersionString
}

// SetVersion overrides the advertised Toil version.
func (r *ToilRunner) SetVersion(v string) {
	if v != "" {
		r.VersionString = v
	}
}

// Setup validates the image, TES endpoint, and shared job-store credentials.
func (r *ToilRunner) Setup() error {
	if r.Image == "" {
		return fmt.Errorf("toil runner: missing workflow image")
	}
	if r.TesEndpoint == "" {
		return fmt.Errorf("toil runner: missing TES endpoint")
	}
	if r.S3.AccessKey == "" || r.S3.SecretKey == "" {
		return fmt.Errorf("toil runner: the shared S3 job store requires s3.access_key and s3.secret_key")
	}
	return nil
}

// RunTask builds a single top-level TES task from a WES run request and submits
// it to the TES server, returning the new task id.
func (r *ToilRunner) RunTask(task wes.RunRequest) (string, error) {
	if err := r.Setup(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return r.tes.CreateTask(ctx, r.buildTask(task))
}

// LookupDispatch recovers the manager ID when a TES submission may have succeeded.
func (r *ToilRunner) LookupDispatch(token string) (string, error) {
	return lookupTESDispatch(r.tes, token)
}

// Status reports the WES state of the TES task identified by backendID by
// querying the runner's TES server and mapping its status to a WES state.
func (r *ToilRunner) Status(backendID string) (wes.State, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	status, err := r.tes.GetTask(ctx, backendID)
	if err != nil {
		return wes.UNKNOWN, err
	}
	return MapTESStatus(status.Status), nil
}

// Logs returns the run's top-level log (the manager task) and its per-task logs.
// Per-task logs are EMPTY by design: the Toil TES batch system does not tag
// nested tasks with turbine.run_id (see the package doc comment), so the
// shared helper's ListTasks-by-tag returns nothing. Only run_log is populated.
func (r *ToilRunner) Logs(managerID string, runID string) (wes.Log, []wes.TaskLog, error) {
	h := &tesLogsHelper{tes: r.tes}
	return h.Logs(managerID, runID)
}

// buildTask assembles the TES manager task, staging S3 inputs and optionally
// publishing the output directory through TES.
func (r *ToilRunner) buildTask(task wes.RunRequest) tes.Task {
	workflow := task.WorkflowUrl
	var inputs []tes.Input
	if isS3URL(workflow) {
		// Funnel stages the CWL object. Toil uses its fragment to select the
		// entrypoint inside the staged file.
		objectURL, fragment, hasFragment := strings.Cut(workflow, "#")
		workflow = ToilPipelinePath + "/" + path.Base(objectURL)
		inputs = []tes.Input{{URL: objectURL, Path: workflow, Type: "FILE"}}
		if hasFragment {
			workflow += "#" + fragment
		}
	}

	env := map[string]string{
		// The runner talks to TES from inside its container, so prefer the
		// container-view address (RunnerEndpoint, e.g. host.docker.internal).
		"TES_ENDPOINT":     r.TesEndpoint,
		"WORKFLOW_URL":     workflow,
		"TOIL_OUT":         ToilOutPath,
		"TOIL_WORKDIR":     ToilScratchPath,
		"TOIL_INPUTS_PATH": ToilInputsPath,
	}
	if r.TesRunnerEndpoint != "" {
		env["TES_ENDPOINT"] = r.TesRunnerEndpoint
	}

	region := r.S3.Region
	if region == "" {
		region = "us-east-1"
	}
	endpoint := r.S3.RunnerEndpoint
	if endpoint == "" {
		endpoint = r.S3.Endpoint
	}
	env["TOIL_JOB_STORE"] = "aws:" + region + ":" + toilJobStoreName(tagsFromPtr(task.Tags)[DispatchTokenTag])
	env["AWS_ACCESS_KEY_ID"] = r.S3.AccessKey
	env["AWS_SECRET_ACCESS_KEY"] = r.S3.SecretKey
	env["AWS_DEFAULT_REGION"] = region
	if endpoint != "" {
		env["AWS_ENDPOINT_URL"] = endpoint
	}

	// The entrypoint writes the WES workflow parameters as a CWL job file.
	if task.WorkflowParams != nil {
		if b, err := json.Marshal(*task.WorkflowParams); err == nil {
			env["TOIL_INPUTS"] = string(b)
		}
	}

	volumes := []string{ToilScratchPath}
	var outputs []tes.Output
	if dest := r.S3.RunOutputDir(runIDFromTask(task)); dest != "" {
		outputs = []tes.Output{{URL: dest, Path: ToilOutPath, Type: "DIRECTORY"}}
	} else {
		volumes = append(volumes, ToilOutPath)
	}

	ignoreErr := false
	return tes.Task{
		Executors: []tes.Executor{
			{Image: r.Image, Command: []string{"/usr/local/bin/turbine-toil-entrypoint"}, Env: env, IgnoreError: &ignoreErr},
		},
		Inputs:  inputs,
		Outputs: outputs,
		Volumes: volumes,
		Tags:    tagsFromPtr(task.Tags),
	}
}

// OutputDirFor returns the s3:// URL the run with the given id will have its
// published workflow outputs copied to ("" when the output destination is not
// configured). It is the single source of truth for the output location,
// shared between the dispatch side and the WES GetRunLog handler.
func (r *ToilRunner) OutputDirFor(runID string) string {
	return r.S3.RunOutputDir(runID)
}

// toilJobStoreName uses the persisted dispatch token to keep the name stable
// across recovery and unique across Turbine instances. Toil appends "--toil"
// to form the S3 bucket name. Use 48 hex characters to leave room for both
// the prefix and suffix within the 63-character limit.
func toilJobStoreName(token string) string {
	if token == "" {
		// Standalone Runner callers do not have a persisted dispatch claim.
		token = rand.Text()
	}
	digest := sha256.Sum256([]byte(token))
	return fmt.Sprintf("turbine-%x", digest[:24])
}
