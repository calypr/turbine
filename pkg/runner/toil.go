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
// Two facts shape this design (both verified against the upstream
// `toil-batch-system-tes` plugin source):
//
//  1. The plugin builds each nested task with `tes.Task(name=..., executors=...,
//     inputs=..., resources=...)` and sets NO tags. So Turbine cannot enumerate
//     the run's per-step tasks by the `turbine.run_id` tag, and `task_logs` is
//     therefore empty by design (only the top-level `run_log` populates) — the
//     same situation as Sprocket/Crankshaft.
//
//  2. The plugin copies the manager's environment onto every nested worker
//     (`environment = self.environment.copy()`), and runs each worker from
//     `applianceSelf()` (the image named by TOIL_APPLIANCE_SELF). So the
//     runner image sets TOIL_APPLIANCE_SELF to its own name (so Funnel can run
//     the workers from a local image), and the manager's job-store path — set in
//     the env below — is visible to every worker.

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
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
//   - /turbine/scratch            the runner's rw working space: the manager's
//     cwd + TMPDIR, the rendered CWL job file (TOIL_INPUTS_PATH), and the Toil
//     job store (TOIL_JOB_STORE). The job store is the manager's own
//     bookkeeping (workers do not read it — see buildTask); a subdirectory of
//     this single rw volume, so no separate volume is declared for it.
const (
	// ToilPipelinePath is the dir Funnel materializes the s3:// CWL under.
	ToilPipelinePath = "/turbine/pipeline"
	// ToilOutPath is where Toil's --outdir lands the workflow's outputs.
	ToilOutPath = "/turbine/outputs"
	// ToilScratchPath is the runner's cwd + TMPDIR, the rendered CWL job file
	// (TOIL_INPUTS_PATH), and the local Toil job store (TOIL_JOB_STORE).
	ToilScratchPath = "/turbine/scratch"
	// ToilInputsPath is where the entrypoint writes TOIL_INPUTS (the CWL job
	// file) before invoking toil-cwl-runner.
	ToilInputsPath = ToilScratchPath + "/inputs.yaml"
	// ToilJobStorePath is the manager's local Toil job store — a subdirectory of
	// ToilScratchPath (which is the declared rw volume).
	ToilJobStorePath = ToilScratchPath + "/jobstore"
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
	// S3 carries the credentials/endpoint the runner uses to resolve s3://
	// workflow URLs and to declare the run's output destination. Zero value
	// (empty AccessKey) means no S3 — the runner still works against local
	// workflow URLs, just without an S3 output destination.
	S3 config.S3Config
	// tes submits tasks to the TES server.
	tes *tes.Client
}

// NewToilRunner builds a ToilRunner from its config, the global TES endpoint,
// and the shared S3 config.
func NewToilRunner(conf config.ToilConfig, tes config.TesConfig, s3 config.S3Config) *ToilRunner {
	return &ToilRunner{
		VersionString:     "latest",
		Image:             conf.Image,
		TesEndpoint:       tes.Endpoint,
		TesRunnerEndpoint: tes.RunnerEndpoint,
		S3:                s3,
		tes:               tes.NewClient(tes.Endpoint),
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

// Setup validates that the runner has an image and a TES endpoint. It does not
// contact the server.
func (r *ToilRunner) Setup() error {
	if r.Image == "" {
		return fmt.Errorf("toil runner: missing workflow image")
	}
	if r.TesEndpoint == "" {
		return fmt.Errorf("toil runner: missing TES endpoint")
	}
	return nil
}

// RunTask builds a single top-level TES task from a WES run request and submits
// it to the TES server, returning the new task id.
func (r *ToilRunner) RunTask(task wes.RunRequest) (string, error) {
	return r.tes.CreateTask(context.Background(), r.buildTask(task))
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

// buildTask assembles the top-level TES task whose single executor is the Toil
// manager. It mirrors the env contract in runner_images/toil/entrypoint.sh and
// declares the s3:// CWL as a FILE input, the run's --outdir as a DIRECTORY
// output (when an S3 destination is configured), and the job store + scratch as
// writable volumes.
//
// Layout (container-side, all under /turbine):
//   - /turbine/pipeline/<name>  FILE input (the s3:// CWL)
//   - /turbine/outputs          DIRECTORY output (Toil --outdir → S3)
//   - /turbine/jobstore         rw volume (the shared Toil job store)
//   - /turbine/scratch          rw volume (cwd, TMPDIR, rendered CWL job file)
func (r *ToilRunner) buildTask(task wes.RunRequest) tes.Task {
	// A CWL is a single object, so always declare it as a FILE input placed at
	// the exact container path (Funnel downloads it straight to Path, no
	// listing). Non-S3 workflow URLs are used as-is (local paths work too).
	workflowPath := task.WorkflowUrl
	if isS3URL(task.WorkflowUrl) {
		workflowPath = ToilPipelinePath + "/" + path.Base(task.WorkflowUrl)
	}

	env := map[string]string{
		// The runner talks to TES from inside its container, so prefer the
		// container-view address (RunnerEndpoint, e.g. host.docker.internal).
		"TES_ENDPOINT": r.TesEndpoint,
		// The local path of the CWL (Funnel materializes the s3:// CWL here).
		"WORKFLOW_URL":     workflowPath,
		"TOIL_OUT":         ToilOutPath,
		"TOIL_WORKDIR":     ToilScratchPath,
		"TOIL_INPUTS_PATH": ToilInputsPath,
	}
	if r.TesRunnerEndpoint != "" {
		env["TES_ENDPOINT"] = r.TesRunnerEndpoint
	}

	// Job store: a local file job store (the manager's own bookkeeping). This is
	// the Toil 7 default and is sufficient for the TES plugin because each
	// worker's job is inlined into its TES command via pack_job (a base64
	// pickled dict) — workers do not read the manager's job store to recover
	// their work, so the store does not need to be shared across containers.
	// The alternative, an S3 job store (aws:<region>:<prefix>), does not work
	// against a bare S3 backend like S2/MinIO: Toil 7's AWSJobStore binds an AWS
	// SDB domain (self.db = boto3_session.client("sdb", ...)) which S2 does not
	// implement (Method Not Allowed). So we keep the local store always; this
	// matches tes_examples/toil/run-tes.sh, which runs against Funnel with a
	// local --jobStore and relies on the same per-task inlining.
	env["TOIL_JOB_STORE"] = ToilJobStorePath

	// CWL job inputs (the WES workflow_params) as a JSON string. The entrypoint
	// writes it to TOIL_INPUTS_PATH and passes it as toil-cwl-runner's job file.
	// toil-cwl-runner accepts JSON or YAML job files; for a CommandLineTool the
	// job file is a plain object keyed by input name (matching the proven
	// tes_examples/toil/example-job.yaml), so the WES params object passes
	// through verbatim.
	if task.WorkflowParams != nil {
		if b, err := json.Marshal(*task.WorkflowParams); err == nil {
			env["TOIL_INPUTS"] = string(b)
		}
	}

	// Task-level TES I/O declarations (task-level, per GA4GH TES v1.2).
	var inputs []tes.Input
	var outputs []tes.Output

	if isS3URL(task.WorkflowUrl) {
		inputs = append(inputs, tes.Input{
			URL:  task.WorkflowUrl,
			Path: workflowPath,
			Type: "FILE",
		})
	}

	if dest := r.S3.RunOutputDir(runIDFromTask(task)); dest != "" {
		outputs = append(outputs, tes.Output{
			URL:  dest,
			Path: ToilOutPath,
			Type: "DIRECTORY",
		})
	}

	// /turbine/scratch is neither an input nor an output, so under Funnel's
	// --read-only container it would be read-only unless declared as a writable
	// volume. It holds the manager's cwd + TMPDIR, the rendered CWL job file,
	// and the local Toil job store (ToilJobStorePath, a subdirectory of it) —
	// all of which Toil needs to write, so the single rw scratch volume covers
	// the whole working set.
	volumes := []string{ToilScratchPath}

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
